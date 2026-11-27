package array

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

// ErrNoSpace 模拟盘容量不足。
var ErrNoSpace = errors.New("模拟磁盘空间不足")

// ErrRebalanceActive 已有重排在进行中。
var ErrRebalanceActive = errors.New("重排已在进行中")

// errInjectedCrash 测试钩子注入的模拟断电错误(不暴露给外部包)。
var errInjectedCrash = &sentinelErr{msg: "injected crash at backed phase"}

type sentinelErr struct{ msg string }

func (e *sentinelErr) Error() string { return e.msg }

// Meta 持久化在 root/meta.json,描述当前已生效布局。
// 重排期间本文件仍描述旧布局;新布局只存在于 journal 的 transit 记录里,
// 直到全部条带 commit、GC 完成后才原子切换 —— 这是断电一致性的边界之一。
type Meta struct {
	VolumeSize   int64  `json:"volume_size"`
	DiskCapBytes int64  `json:"disk_cap_bytes"`
	Layout       Layout `json:"layout"`
	DeadDisks    []int  `json:"dead_disks"`
}

// Store 一个条带化阵列实例,所有盘均为 root 下的本地文件目录。
type Store struct {
	root string
	meta Meta

	mu sync.Mutex

	dead map[int]bool

	// 容量统计(Open 时扫描重建,之后增量维护)
	diskUsed   map[int]int64
	slotSize   map[string]int64 // key: "diskID:slot" -> 帧字节数
	backupUsed int64

	// 重排状态
	journal      *Journal
	oldLayout    Layout // 重排中的旧布局(= meta.Layout)
	newLayout    Layout
	cursor       int64 // 已完整 commit 的新条带数
	totalStripes int64
	moves        map[int64]int // 逻辑块号 -> 本次重排被搬运次数
	stopCh       chan struct{}
	workerDone   chan struct{}
	resumeCh     chan struct{} // 重排因故障暂停后,revive/scrub 触发续跑
	rbStart      int64         // unix 秒(Open 恢复时为恢复时刻)
	resumed      bool
	recoveredPh  string
	bytesMoved   int64
	rbSpeedBps   float64 // 平滑后的重排速度(字节/秒)

	// 前台延迟采样
	lat *latencyStats

	// 前台条带写意图日志(防 RMW 撕裂),nil 表示未打开
	wil *writeIntentLog

	// 测试钩子:前台条带写 begin(留底)之后、逐帧写入之前回调;
	// 返回错误会中止本次写,用于精确模拟撕裂条带的断电点。
	testHookAfterWriteBegin func(l Layout, stripe int64) error

	// 测试钩子:每个条带 AppendBacked 之后、写新帧之前回调;
	// 返回非 nil error 会中止本次搬运(用于精确控制断电点)。生产路径恒为 nil。
	testHookAfterBacked func(stripe int64) error
}

const minDisks = 2

// Create 在 root 下创建一个新阵列。diskIDs 为参与的模拟盘编号。
func Create(root string, diskIDs []int, chunkSize, volumeSize, diskCap int64) (*Store, error) {
	if len(diskIDs) < minDisks {
		return nil, fmt.Errorf("至少需要 %d 块盘", minDisks)
	}
	if chunkSize <= 0 || volumeSize <= 0 || diskCap <= 0 {
		return nil, fmt.Errorf("chunkSize/volumeSize/diskCap 必须为正数")
	}
	ids := append([]int(nil), diskIDs...)
	sort.Ints(ids)
	if err := os.MkdirAll(filepath.Join(root, "backup"), 0o755); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(root, "writeback"), 0o755); err != nil {
		return nil, err
	}
	for _, id := range ids {
		if err := os.MkdirAll(filepath.Join(root, fmt.Sprintf("disk-%d", id), "chunks"), 0o755); err != nil {
			return nil, err
		}
	}
	m := Meta{
		VolumeSize:   volumeSize,
		DiskCapBytes: diskCap,
		Layout:       Layout{Gen: 1, N: len(ids), ChunkSize: chunkSize, Disks: ids},
	}
	st := &Store{
		root:     root,
		meta:     m,
		dead:     map[int]bool{},
		diskUsed: map[int]int64{},
		slotSize: map[string]int64{},
		moves:    map[int64]int{},
		lat:      newLatencyStats(),
	}
	if err := st.saveMeta(); err != nil {
		return nil, err
	}
	wil, err := openWriteIntentLog(root)
	if err != nil {
		return nil, err
	}
	st.wil = wil
	return st, nil
}

// Open 打开阵列;若上次重排中断电,journal 存在则自动恢复并续跑。
func Open(root string) (*Store, error) {
	s := &Store{
		root:     root,
		dead:     map[int]bool{},
		diskUsed: map[int]int64{},
		slotSize: map[string]int64{},
		moves:    map[int64]int{},
		lat:      newLatencyStats(),
	}
	if err := s.loadMeta(); err != nil {
		return nil, err
	}
	for _, id := range s.meta.DeadDisks {
		s.dead[id] = true
	}
	if err := s.scanUsage(); err != nil {
		return nil, err
	}
	if err := s.cleanTempFrames(); err != nil {
		return nil, err
	}

	// 先打开写意图日志并回滚撕裂的前台条带写(此时 journal 尚未载入,
	// 用当前 meta 布局即可;重排中的旧代留底在 journal 载入后由其 GC 兜底)
	if err := s.recoverWriteIntents(); err != nil {
		return nil, fmt.Errorf("回滚条带写意图失败: %w", err)
	}
	wil, err := openWriteIntentLog(root)
	if err != nil {
		return nil, err
	}
	s.wil = wil

	j, err := openJournal(root)
	if err != nil {
		return nil, fmt.Errorf("回放重排日志失败: %w", err)
	}
	if j != nil {
		if j.Old.Gen != s.meta.Layout.Gen {
			return nil, fmt.Errorf("journal 旧代数 %d 与 meta 代数 %d 不一致,无法恢复",
				j.Old.Gen, s.meta.Layout.Gen)
		}
		s.journal = j
		s.oldLayout = j.Old
		s.newLayout = j.New
		s.cursor = j.Committed
		s.totalStripes = j.New.NumStripes(j.Volume)
		s.resumed = true
		s.recoveredPh = j.RecoveredPhase
		s.rbStart = nowUnix()
		s.bytesMoved = j.Committed * s.stripeFrameBytes()
		s.rebuildMoveCountsFromJournal()
		s.stopCh = make(chan struct{})
		s.workerDone = make(chan struct{})
		go s.rebalanceLoop()
	}
	return s, nil
}

func (s *Store) Root() string { return s.root }

func (s *Store) VolumeSize() int64 { return s.meta.VolumeSize }

func (s *Store) ActiveLayout() Layout {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.meta.Layout
}

// DiskIDs 当前阵列已知的全部盘(含已移出但目录仍保留的盘由 listDiskDirs 另行处理)。
func (s *Store) DiskIDs() []int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]int(nil), s.meta.Layout.Disks...)
}

func metaPath(root string) string { return filepath.Join(root, "meta.json") }

func (s *Store) saveMetaLocked() error { return s.saveMeta() }

func (s *Store) saveMeta() error {
	return writeJSONAtomic(metaPath(s.root), s.meta)
}

func (s *Store) loadMeta() error {
	var m Meta
	if err := readJSON(metaPath(s.root), &m); err != nil {
		return err
	}
	s.meta = m
	return nil
}

// scanUsage 扫描所有盘块与备份,重建容量统计(重启后的事实来源)。
func (s *Store) scanUsage() error {
	for _, id := range s.meta.Layout.Disks {
		dir := filepath.Join(s.root, fmt.Sprintf("disk-%d", id), "chunks")
		ents, err := os.ReadDir(dir)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return err
		}
		var used int64
		for _, e := range ents {
			if e.IsDir() {
				continue
			}
			info, err := e.Info()
			if err != nil {
				return err
			}
			used += info.Size()
			s.slotSize[fmt.Sprintf("%d:%s", id, e.Name())] = info.Size()
		}
		s.diskUsed[id] = used
	}
	bd := backupDir(s.root)
	ents, err := os.ReadDir(bd)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	for _, e := range ents {
		if e.IsDir() {
			continue
		}
		info, err := e.Info()
		if err != nil {
			return err
		}
		s.backupUsed += info.Size()
	}
	// writeback 留底并入备份占用统计
	wbEnts, err := os.ReadDir(writebackDir(s.root))
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	for _, e := range wbEnts {
		if e.IsDir() {
			continue
		}
		info, err := e.Info()
		if err != nil {
			return err
		}
		s.backupUsed += info.Size()
	}
	return nil
}

// cleanTempFrames 清理断电时残留的临时帧文件(rename 未完成 => 新帧未生效)。
func (s *Store) cleanTempFrames() error {
	dirs := []string{backupDir(s.root), writebackDir(s.root)}
	for _, id := range s.meta.Layout.Disks {
		dirs = append(dirs, filepath.Join(s.root, fmt.Sprintf("disk-%d", id), "chunks"))
	}
	for _, d := range dirs {
		ents, err := os.ReadDir(d)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return err
		}
		for _, e := range ents {
			if len(e.Name()) >= 10 && e.Name()[:10] == ".tmp-frame" {
				if err := os.Remove(filepath.Join(d, e.Name())); err != nil && !os.IsNotExist(err) {
					return err
				}
			}
		}
	}
	return nil
}

// Close 优雅停止后台重排并关闭;被 kill -9 时不执行本函数,重启后由 journal 恢复。
func (s *Store) Close() error {
	s.mu.Lock()
	if s.journal != nil {
		select {
		case <-s.stopCh:
		default:
			close(s.stopCh)
		}
		done := s.workerDone
		s.mu.Unlock()
		if done != nil {
			<-done
		}
		s.mu.Lock()
	}
	j := s.journal
	wil := s.wil
	s.journal = nil
	s.mu.Unlock()
	err1 := j.Close()
	err2 := wil.close()
	if err1 != nil {
		return err1
	}
	return err2
}

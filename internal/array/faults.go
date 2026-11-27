package array

import (
	"fmt"
	"math/rand"
	"os"
)

// ScrubReport 巡检结果。
type ScrubReport struct {
	StripesChecked int      `json:"stripes_checked"`
	FramesRepaired int      `json:"frames_repaired"`
	Errors         []string `json:"errors"`
}

// KillDisk 模拟一块盘整体故障:
//   - 该盘标记为 dead,之后读视为缺失、写直接跳过(降级模式);
//   - 盘上块文件移入同目录 quarantine(模拟物理盘下线/换盘),
//     revive 时由巡检用校验逐块重建。
//
// 单校验阵列同时只允许一块盘故障。
func (s *Store) KillDisk(diskID int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.knownDisk(diskID) {
		return fmt.Errorf("未知磁盘 disk-%d", diskID)
	}
	if s.dead[diskID] {
		return fmt.Errorf("disk-%d 已处于故障状态", diskID)
	}
	for id := range s.dead {
		if id != diskID {
			return fmt.Errorf("disk-%d 仍在故障中,单校验阵列不允许同时坏两块盘", id)
		}
	}

	// 物理模拟:把 chunks 目录改名隔离,容量统计清零
	chunkDir := filepathJoin(s.root, fmt.Sprintf("disk-%d", diskID), "chunks")
	qDir := filepathJoin(s.root, fmt.Sprintf("disk-%d", diskID), "quarantine")
	// 同盘二次故障时,上一次的 quarantine 已在此前 revive 中由巡检重建取代,可安全清除
	if _, err := os.Stat(qDir); err == nil {
		if err := os.RemoveAll(qDir); err != nil {
			return fmt.Errorf("清理 disk-%d 旧 quarantine 失败: %w", diskID, err)
		}
	}
	if _, err := os.Stat(chunkDir); err == nil {
		if err := os.Rename(chunkDir, qDir); err != nil {
			return fmt.Errorf("隔离 disk-%d 失败: %w", diskID, err)
		}
		if err := syncDir(filepathDir(chunkDir)); err != nil {
			return err
		}
	}
	if err := os.MkdirAll(chunkDir, 0o755); err != nil {
		return err
	}
	// 记账清零
	for key, sz := range s.slotSize {
		if matchDiskKey(key, diskID) {
			s.diskUsed[diskID] -= sz
			delete(s.slotSize, key)
		}
	}
	s.diskUsed[diskID] = 0

	s.dead[diskID] = true
	s.meta.DeadDisks = append(s.meta.DeadDisks, diskID)
	sortInts(s.meta.DeadDisks)
	return s.saveMetaLocked()
}

// matchDiskKey 判断 slotSize 的 key "diskID:slot-xxx" 是否属于指定盘。
func matchDiskKey(key string, diskID int) bool {
	prefix := fmt.Sprintf("%d:slot-", diskID)
	return len(key) > len(prefix) && key[:len(prefix)] == prefix
}

// ReviveDisk 恢复一块盘:清除故障标记并立即巡检,把该盘缺失/损坏的帧
// 用校验逐块重建补齐;若重排因故障暂停,巡检后自动续跑。
func (s *Store) ReviveDisk(diskID int) (*ScrubReport, error) {
	s.mu.Lock()
	if !s.dead[diskID] {
		s.mu.Unlock()
		return nil, fmt.Errorf("disk-%d 并未故障", diskID)
	}
	delete(s.dead, diskID)
	var dead []int
	for id := range s.dead {
		dead = append(dead, id)
	}
	sortInts(dead)
	s.meta.DeadDisks = dead
	if err := s.saveMetaLocked(); err != nil {
		s.mu.Unlock()
		return nil, err
	}
	rep, err := s.scrubLocked()
	s.signalResume()
	s.mu.Unlock()
	return rep, err
}

// InjectCorruption 在一块存活盘上随机挑选一个槽位,破坏其帧内容
// (模拟位腐烂/半写)。巡检时该帧 CRC 失败,会由校验重建修复。
func (s *Store) InjectCorruption(rng *rand.Rand) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var candidates []string
	for id := range s.diskUsed {
		if s.dead[id] {
			continue
		}
		dir := filepathJoin(s.root, fmt.Sprintf("disk-%d", id), "chunks")
		ents, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, e := range ents {
			if e.Name()[:1] != "." {
				candidates = append(candidates, filepathJoin(dir, e.Name()))
			}
		}
	}
	if len(candidates) == 0 {
		return "", fmt.Errorf("没有可注入损坏的帧")
	}
	path := candidates[rng.Intn(len(candidates))]
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	// 在载荷区翻转若干字节,帧头保持可解析但载荷 CRC 必然不符
	if len(raw) <= headerLen+trailerLen+4 {
		return "", fmt.Errorf("帧过小,无法注入")
	}
	for i := 0; i < 1+int(rng.Intn(8)); i++ {
		pos := headerLen + rng.Intn(len(raw)-headerLen-trailerLen)
		raw[pos] ^= byte(1 + rng.Intn(255))
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		return "", err
	}
	return path, nil
}

func (s *Store) knownDisk(id int) bool {
	for _, d := range s.meta.Layout.Disks {
		if d == id {
			return true
		}
	}
	if s.journal != nil {
		for _, d := range s.newLayout.Disks {
			if d == id {
				return true
			}
		}
	}
	return false
}

// Scrub 全阵列巡检:逐条带校验异或,缺失/损坏的帧立即重建修复。
// 重排期间新旧两套布局各自巡检其负责的条带区间。
func (s *Store) Scrub() (*ScrubReport, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.scrubLocked()
}

func (s *Store) scrubLocked() (*ScrubReport, error) {
	rep := &ScrubReport{}
	addErr := func(format string, a ...any) {
		rep.Errors = append(rep.Errors, fmt.Sprintf(format, a...))
	}

	if s.journal == nil {
		// 稳态:只巡检当前布局
		l := s.meta.Layout
		n := l.NumStripes(s.meta.VolumeSize)
		for st := int64(0); st < n; st++ {
			if err := s.scrubStripe(l, st, rep); err != nil {
				addErr("stripe=%d: %v", st, err)
			}
			rep.StripesChecked++
		}
		return rep, nil
	}

	// 重排中:新布局负责已 commit 的条带;旧布局的全部条带都仍须可读
	// (原位或备份),逐条带校验,修复时按槽位占用路由,绝不覆盖新一代帧。
	newTotal := s.newLayout.NumStripes(s.meta.VolumeSize)
	for st := int64(0); st < s.cursor && st < newTotal; st++ {
		if err := s.scrubStripe(s.newLayout, st, rep); err != nil {
			addErr("new stripe=%d: %v", st, err)
		}
		rep.StripesChecked++
	}
	oldTotal := s.oldLayout.NumStripes(s.meta.VolumeSize)
	for st := int64(0); st < oldTotal; st++ {
		if err := s.scrubStripe(s.oldLayout, st, rep); err != nil {
			addErr("old stripe=%d: %v", st, err)
		}
		rep.StripesChecked++
	}
	return rep, nil
}

// homeOccupiedByOtherGen 物理槽位是否被另一代布局的完好帧占用。
// 损坏帧/缺失帧不算占用(可安全原地修复)。
func (s *Store) homeOccupiedByOtherGen(l Layout, stripe int64, slot int) bool {
	diskID := l.Disks[slot]
	if s.dead[diskID] {
		return false
	}
	h, _, err := readFrame(slotPath(s.root, diskID, int(stripe)))
	if err != nil {
		return false // 缺失或损坏:不构成占用
	}
	return h.gen != int64(l.Gen)
}

// scrubStripe 校验一个条带:读齐 N 块(触发备份/重建),验证异或,
// 并把任何缺失/损坏/故障盘上的帧重建写回原位。
func (s *Store) scrubStripe(l Layout, stripe int64, rep *ScrubReport) error {
	ps := l.ParitySlot(stripe)
	payloads := make([][]byte, l.N)
	var firstErr error
	for slot := 0; slot < l.N; slot++ {
		role := RoleData
		if slot == ps {
			role = RoleParity
		}
		p, err := s.readLayoutChunk(l, stripe, slot, role)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		payloads[slot] = p
	}
	if firstErr != nil {
		return firstErr // 两块及以上不可用
	}

	// 验证:数据块异或应等于校验块
	x := make([]byte, l.ChunkSize)
	for slot := 0; slot < l.N; slot++ {
		if slot == ps {
			continue
		}
		xorBytes(x, payloads[slot])
	}
	if string(x) != string(payloads[ps]) {
		return fmt.Errorf("stripe=%d 校验不符", stripe)
	}

	// 修复:原帧缺失/损坏/在故障盘上的,用读到的正确载荷重建写回。
	// 重排期间若物理槽位已被新一代帧占用,旧代修复块转写 backup,绝不覆盖新帧。
	for slot := 0; slot < l.N; slot++ {
		role := RoleData
		if slot == ps {
			role = RoleParity
		}
		diskID := l.Disks[slot]
		path := slotPath(s.root, diskID, int(stripe))
		needRepair := s.dead[diskID]
		if !needRepair {
			h, _, err := readFrame(path)
			if err != nil || !homeFrameValid(h, l, stripe, role) {
				needRepair = true
			}
		}
		if !needRepair {
			continue
		}
		if s.journal != nil && s.homeOccupiedByOtherGen(l, stripe, slot) {
			// 旧代块的槽位已让给新帧:修复结果写入备份区
			if _, err := s.writeLayoutChunk(l, stripe, slot, role, payloads[slot]); err != nil {
				return fmt.Errorf("stripe=%d slot=%d 备份修复失败: %w", stripe, slot, err)
			}
			rep.FramesRepaired++
			continue
		}
		if _, err := s.writeHomeFrame(l, stripe, slot, role, payloads[slot]); err != nil {
			return fmt.Errorf("stripe=%d slot=%d 修复写回失败: %w", stripe, slot, err)
		}
		rep.FramesRepaired++
	}
	return nil
}

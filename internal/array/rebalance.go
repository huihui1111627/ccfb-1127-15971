package array

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"os"
)

// Rebalance 发起一次在线重排。targetDisks 为重排后参与的盘集合(可增可减),
// newChunkSize 为新条带块大小(与当前相同即只改盘数)。两者可同时变化。
// 重排在后台 goroutine 中进行,前台读写不中断。
func (s *Store) Rebalance(targetDisks []int, newChunkSize int64) error {
	if newChunkSize <= 0 {
		return fmt.Errorf("新 chunkSize 必须为正数,收到 %d", newChunkSize)
	}
	if len(targetDisks) < minDisks {
		return fmt.Errorf("重排后至少保留 %d 块盘", minDisks)
	}
	for _, id := range targetDisks {
		if s.dead[id] {
			return fmt.Errorf("disk-%d 当前故障,请先 revive 再重排", id)
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.journal != nil {
		return ErrRebalanceActive
	}
	old := s.meta.Layout
	new := Layout{
		Gen:       old.Gen + 1,
		N:         len(targetDisks),
		ChunkSize: newChunkSize,
		Disks:     append([]int(nil), targetDisks...),
	}
	sortInts(new.Disks)

	// 新盘目录先建好;被减的盘目录保留,GC 时只清理属于旧代的帧
	for _, id := range new.Disks {
		dir := slotPath(s.root, id, 0)
		if err := os.MkdirAll(filepathDir(dir), 0o755); err != nil {
			return err
		}
	}
	if err := s.preflightCapacity(&old, &new); err != nil {
		return err
	}

	j, err := createJournal(s.root, old, new, s.meta.VolumeSize)
	if err != nil {
		return err
	}
	s.journal = j
	s.oldLayout = old
	s.newLayout = new
	s.cursor = 0
	s.totalStripes = new.NumStripes(s.meta.VolumeSize)
	s.moves = map[int64]int{}
	s.bytesMoved = 0
	s.rbSpeedBps = 0
	s.stopCh = make(chan struct{})
	s.workerDone = make(chan struct{})
	s.rbStart = nowUnix()
	s.resumed = false
	s.recoveredPh = ""
	go s.rebalanceLoop()
	return nil
}

// preflightCapacity 粗粒度容量预检:每盘新旧两代帧共存期间的占用上界。
func (s *Store) preflightCapacity(old, new *Layout) error {
	// 新布局每盘承担的帧数(上界,含卷尾)
	newSlotsPerDisk := (new.NumStripes(s.meta.VolumeSize) + int64(new.N) - 1) / int64(new.N)
	newFrame := frameSize(new.ChunkSize)
	for _, id := range new.Disks {
		projected := s.diskUsed[id] + newSlotsPerDisk*newFrame
		if projected > s.meta.DiskCapBytes {
			return fmt.Errorf("%w: disk-%d 重排期间预计占用 %d > 容量 %d(当前已用 %d)",
				ErrNoSpace, id, projected, s.meta.DiskCapBytes, s.diskUsed[id])
		}
	}
	return nil
}

func (s *Store) rebalanceLoop() {
	defer close(s.workerDone)
	for {
		select {
		case <-s.stopCh:
			return
		default:
		}
		s.mu.Lock()
		if s.cursor >= s.totalStripes {
			s.finishRebalanceLocked()
			s.mu.Unlock()
			return
		}
		stripe := s.cursor
		err := s.migrateStripeLocked(stripe)
		s.mu.Unlock()
		if err != nil {
			// 测试钩子注入的崩溃:worker 立即退出,模拟进程被 kill;
			// journal 已落盘的部分保留,重开后从最后一个 commit 续跑
			if isInjectedCrash(err) {
				return
			}
			// 磁盘故障等错误:重排暂停,等 revive 后由 resume 驱动;不推进游标
			fmt.Fprintf(os.Stderr, "[rebalance] stripe=%d 搬运暂停: %v\n", stripe, err)
			if s.sleepUntilResumeOrStop() {
				return
			}
			continue
		}
	}
}

// sleepUntilResumeOrStop 阻塞等待 revive 信号或停止;返回 true 表示应退出 worker。
// 调用时不持锁。
func (s *Store) sleepUntilResumeOrStop() bool {
	s.mu.Lock()
	ch := make(chan struct{}, 1)
	s.resumeCh = ch
	stop := s.stopCh
	s.mu.Unlock()
	for {
		select {
		case <-stop:
			return true
		case <-ch:
			return false
		}
	}
}

// signalResume 唤醒暂停的重排 worker。
func (s *Store) signalResume() {
	if s.resumeCh != nil {
		select {
		case s.resumeCh <- struct{}{}:
		default:
		}
	}
}

// migrateStripeLocked 搬运新布局的一个条带。协议(全程持锁,每步落盘):
//
//	begin  -> 对所有"槽位上确实存在旧代帧"的目标先备份(覆盖前留底) -> backed
//	        -> 读出旧布局数据并算新校验,逐块原子写新帧 -> commit -> 游标推进
//
// 任一步断电:无 commit 的条带重启后整体重做;备份幂等、帧写原子,重做安全。
func (s *Store) migrateStripeLocked(stripe int64) error {
	t0 := nowFloat()
	old, new := s.oldLayout, s.newLayout
	if err := s.journal.AppendBegin(stripe); err != nil {
		return err
	}

	// ---- backed:覆盖前留底 ----
	// 新条带占用 new.N 个物理槽位(数据+校验)。凡槽位上当前装着旧代帧的,
	// 无论数据块还是校验块,覆盖前都先在 backup 区留一份完整副本。
	var refs []backupRef
	for slot := 0; slot < new.N; slot++ {
		diskID := new.Disks[slot]
		if s.dead[diskID] {
			continue // 坏盘上的帧本来就读不到,无所谓覆盖
		}
		// 物理槽位编号 == 条带号(每块盘上每带占同号槽位)
		path := slotPath(s.root, diskID, int(stripe))
		h, _, err := readFrame(path)
		if err == ErrChunkMissing {
			continue
		}
		if err == ErrChunkCorrupt {
			// 半写/损坏帧:不能直接备份,但其中的旧代数据必须在覆盖前留完整副本。
			// 按旧布局用校验重建后再写入备份区。
			if ref, ok, berr := s.backupCorruptSlot(old, new, int(stripe), diskID); berr != nil {
				return berr
			} else if ok {
				refs = append(refs, ref)
			}
			continue
		}
		if err != nil {
			return err
		}
		if h.gen != int64(old.Gen) {
			continue // 槽位已被本代新帧占用(重入场景),其旧帧早已备份
		}
		// h.stripe 应等于当前 stripe;用帧头记录的角色定位旧布局槽位
		oldSlot := -1
		for i, id := range old.Disks {
			if id == diskID {
				oldSlot = i
				break
			}
		}
		if oldSlot < 0 {
			continue // 该盘不属于旧布局(新增盘),不存在旧代数据
		}
		ref, _, err := s.backupFrame(old, h.stripe, oldSlot, h.role)
		if err != nil {
			return err
		}
		refs = append(refs, ref)
	}
	if err := s.journal.AppendBacked(stripe, refs); err != nil {
		return err
	}
	// 测试钩子:精确模拟"backed 已落盘、新帧尚未写"的断电点
	if s.testHookAfterBacked != nil {
		if err := s.testHookAfterBacked(stripe); err != nil {
			return err
		}
	}

	// ---- 读旧数据,组成新条带 ----
	chunks := make([][]byte, new.N)
	ps := new.ParitySlot(stripe)
	dataPerStripe := new.ChunkSize * int64(new.N-1)
	logicalStart := stripe * dataPerStripe
	numOldChunks := old.NumChunks(s.meta.VolumeSize)

	dataSlot := 0
	for slot := 0; slot < new.N; slot++ {
		if slot == ps {
			continue
		}
		buf := make([]byte, new.ChunkSize)
		chunkIdx := stripe*int64(new.N-1) + int64(dataSlot)
		if chunkIdx < new.NumChunks(s.meta.VolumeSize) {
			// 按字节从旧布局读,自动处理新旧 chunkSize 不同的重切分
			absOff := logicalStart + int64(dataSlot)*new.ChunkSize
			cStart := absOff / old.ChunkSize
			cEnd := (absOff + new.ChunkSize - 1) / old.ChunkSize
			for c := cStart; c <= cEnd; c++ {
				if c >= numOldChunks {
					break // 卷尾之外保持零
				}
				loc := old.Locate(c)
				payload, err := s.readChunkOrZero(old, loc.Stripe, loc.Slot, RoleData)
				if err != nil {
					return fmt.Errorf("读取旧布局块 c=%d 失败: %w", c, err)
				}
				dstLo := c*old.ChunkSize - absOff
				srcLo := int64(0)
				if dstLo < 0 {
					srcLo = -dstLo
					dstLo = 0
				}
				cnt := old.ChunkSize - srcLo
				if dstLo+cnt > new.ChunkSize {
					cnt = new.ChunkSize - dstLo
				}
				copy(buf[dstLo:dstLo+cnt], payload[srcLo:srcLo+cnt])
			}
		}
		chunks[slot] = buf
		dataSlot++
	}

	// 校验随新条带重算
	parity := make([]byte, new.ChunkSize)
	for slot := 0; slot < new.N; slot++ {
		if slot == ps {
			continue
		}
		xorBytes(parity, chunks[slot])
	}
	chunks[ps] = parity

	// ---- 逐块原子写新帧 ----
	for slot := 0; slot < new.N; slot++ {
		role := RoleData
		if slot == ps {
			role = RoleParity
		}
		if _, err := s.writeHomeFrame(new, stripe, slot, role, chunks[slot]); err != nil {
			return err
		}
	}

	// ---- commit:整带完整后才推进游标 ----
	if err := s.journal.AppendCommit(stripe); err != nil {
		return err
	}
	s.cursor = stripe + 1
	frameBytes := s.stripeFrameBytes()
	s.bytesMoved += frameBytes
	// EWMA 平滑重排速度,供网页显示速度与 ETA
	dt := nowFloat() - t0
	if dt > 0 {
		inst := float64(frameBytes) / dt
		if s.rbSpeedBps == 0 {
			s.rbSpeedBps = inst
		} else {
			s.rbSpeedBps = 0.4*inst + 0.6*s.rbSpeedBps
		}
	}
	// 每个逻辑块在一次重排里只可能在这里 +1,而条带严格顺序搬运 -> 任意位置至多一次
	for k := int64(0); k < int64(new.N-1); k++ {
		s.moves[stripe*int64(new.N-1)+k] = 1
	}
	return nil
}

// finishRebalanceLocked 全部条带 commit 后的收尾:
// 删旧代原帧 -> 删备份 -> 原子切换 meta -> 删 journal。
// 断电落在任何一步,重启后 cursor==total 会再次进入本函数,操作全部幂等。
func (s *Store) finishRebalanceLocked() {
	old, new := s.oldLayout, s.newLayout

	// 1) 清理旧代物理槽位帧(新代槽位帧 gen 不匹配,不会被误删)
	for _, diskID := range old.Disks {
		dir := filepathJoin(s.root, fmt.Sprintf("disk-%d", diskID), "chunks")
		ents, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, e := range ents {
			if e.IsDir() || e.Name()[:1] == "." {
				continue
			}
			path := filepathJoin(dir, e.Name())
			h, _, err := readFrame(path)
			if err != nil {
				continue // 临时/异常文件留给 cleanTempFrames
			}
			if h.gen == int64(old.Gen) {
				if err := s.removeSlotFrame(diskID, int(h.stripe)); err != nil {
					fmt.Fprintf(os.Stderr, "[rebalance] GC 旧帧失败 disk=%d stripe=%d: %v\n", diskID, h.stripe, err)
				}
			}
		}
	}

	// 2) 清理备份
	bd := backupDir(s.root)
	if ents, err := os.ReadDir(bd); err == nil {
		for _, e := range ents {
			if e.IsDir() || e.Name()[:1] == "." {
				continue
			}
			var ref backupRef
			if parseBackupName(e.Name(), &ref) {
				_ = s.removeBackup(ref)
			} else {
				info, _ := e.Info()
				_ = osRemove(filepathJoin(bd, e.Name()))
				if info != nil {
					s.backupUsed -= info.Size()
				}
			}
		}
		_ = syncDir(bd)
	}

	// 3) 切换 meta(原子 JSON),被减的盘从布局中摘除
	s.meta.Layout = new
	s.meta.DeadDisks = filterInts(s.meta.DeadDisks, new.Disks)
	if err := s.saveMeta(); err != nil {
		fmt.Fprintf(os.Stderr, "[rebalance] meta 切换失败: %v\n", err)
		return
	}

	// 4) 删 journal
	j := s.journal
	s.journal = nil
	s.oldLayout = Layout{}
	s.newLayout = Layout{}
	s.cursor = 0
	s.totalStripes = 0
	s.resumeCh = nil
	if err := j.remove(); err != nil {
		fmt.Fprintf(os.Stderr, "[rebalance] journal 删除失败: %v\n", err)
	}
}

func (s *Store) stripeFrameBytes() int64 {
	return frameSize(s.newLayout.ChunkSize) * int64(s.newLayout.N)
}

// isInjectedCrash 判断错误是否为测试钩子注入的模拟断电。
func isInjectedCrash(err error) bool {
	var se *sentinelErr
	return errors.As(err, &se)
}

// rebuildMoveCountsFromJournal 重启回放 commit 记录,重建移动计数。
func (s *Store) rebuildMoveCountsFromJournal() {
	s.moves = map[int64]int{}
	f, err := os.Open(journalPath(s.root))
	if err != nil {
		return
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 16<<20)
	for sc.Scan() {
		var r journalRecord
		if json.Unmarshal(sc.Bytes(), &r) != nil {
			continue
		}
		if r.Type != "commit" {
			continue
		}
		for k := int64(0); k < int64(s.newLayout.N-1); k++ {
			s.moves[r.Stripe*int64(s.newLayout.N-1)+k] = 1
		}
	}
}

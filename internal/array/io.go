package array

import (
	"fmt"
)

// pickLayout 逻辑字节偏移 off 当前应由哪一代布局提供服务。
// 重排中:落在新布局第 s 个条带范围内,且 s < 已提交游标 -> 新布局,否则旧布局。
func (s *Store) pickLayout(off int64) Layout {
	if s.journal == nil {
		return s.meta.Layout
	}
	dataPer := s.newLayout.ChunkSize * int64(s.newLayout.N-1)
	st := off / dataPer
	if st < s.cursor {
		return s.newLayout
	}
	return s.oldLayout
}

// ReadAt 前台读。重排期间自动按字节区域选择新旧布局,
// 块缺失/损坏时经备份与异或重建对上层透明。
func (s *Store) ReadAt(p []byte, off int64) (int, error) {
	t0 := nowFloat()
	s.mu.Lock()
	defer func() {
		s.mu.Unlock()
		s.lat.observe(true, nowFloat()-t0)
	}()

	if off < 0 || off >= s.meta.VolumeSize {
		return 0, fmt.Errorf("读偏移 %d 超出卷容量 %d", off, s.meta.VolumeSize)
	}
	n := len(p)
	if max := int(s.meta.VolumeSize - off); n > max {
		n = max
	}
	for pos := 0; pos < n; {
		bOff := off + int64(pos)
		l := s.pickLayout(bOff)
		// 同一区域内连续读取,跨布局边界时外层下一轮重新选择
		regionEnd := n
		if s.journal != nil {
			dataPer := s.newLayout.ChunkSize * int64(s.newLayout.N-1)
			boundary := (bOff/dataPer + 1) * dataPer
			if b := int(boundary - bOff); b < regionEnd-pos {
				regionEnd = pos + b
			}
		}
		got, err := s.readFromLayout(l, p[pos:regionEnd], bOff)
		pos += got
		if err != nil {
			return pos, err
		}
	}
	return n, nil
}

func (s *Store) readFromLayout(l Layout, p []byte, off int64) (int, error) {
	end := off + int64(len(p))
	first := off / l.ChunkSize
	last := (end - 1) / l.ChunkSize
	numChunks := l.NumChunks(s.meta.VolumeSize)
	pos := 0
	for c := first; c <= last; c++ {
		cStart := c * l.ChunkSize
		lo := off + int64(pos) - cStart
		hi := end - cStart
		if hi > l.ChunkSize {
			hi = l.ChunkSize
		}
		if c >= numChunks {
			// 卷尾之外:零填充
			pos += int(hi - lo)
			continue
		}
		loc := l.Locate(c)
		payload, err := s.readLayoutChunk(l, loc.Stripe, loc.Slot, RoleData)
		if err != nil {
			return pos, err
		}
		pos += copy(p[pos:pos+int(hi-lo)], payload[lo:hi])
	}
	return pos, nil
}

// WriteAt 前台写。按条带做 read-modify-write:读齐数据块、合并、重算校验后
// 数据块与校验块一起原子落盘;坏盘跳过,恢复后由 Scrub 补回。
func (s *Store) WriteAt(p []byte, off int64) (int, error) {
	t0 := nowFloat()
	s.mu.Lock()
	defer func() {
		s.mu.Unlock()
		s.lat.observe(false, nowFloat()-t0)
	}()

	if off < 0 {
		return 0, fmt.Errorf("写偏移为负: %d", off)
	}
	if off+int64(len(p)) > s.meta.VolumeSize {
		return 0, fmt.Errorf("写范围 [%d,%d) 超出卷容量 %d", off, off+int64(len(p)), s.meta.VolumeSize)
	}
	n := len(p)
	for pos := 0; pos < n; {
		bOff := off + int64(pos)
		l := s.pickLayout(bOff)
		regionEnd := n
		if s.journal != nil {
			dataPer := s.newLayout.ChunkSize * int64(s.newLayout.N-1)
			boundary := (bOff/dataPer + 1) * dataPer
			if b := int(boundary - bOff); b < regionEnd-pos {
				regionEnd = pos + b
			}
		}
		got, err := s.writeRegion(l, p[pos:regionEnd], bOff)
		pos += got
		if err != nil {
			return pos, err
		}
	}
	return n, nil
}

// writeRegion 处理确定落在同一代布局内的一段写。
func (s *Store) writeRegion(l Layout, p []byte, off int64) (int, error) {
	dataPer := l.ChunkSize * int64(l.N-1)
	firstStripe := off / dataPer
	lastStripe := (off + int64(len(p)) - 1) / dataPer
	pos := 0
	for st := firstStripe; st <= lastStripe; st++ {
		stStart := st * dataPer
		// 本次写与该条带的交集(字节坐标)
		lo := off + int64(pos) - stStart
		remaining := int64(len(p) - pos)
		hi := lo + remaining
		if hi > dataPer {
			hi = dataPer
		}
		if err := s.writeOneStripe(l, st, p[pos:pos+int(hi-lo)], stStart+lo); err != nil {
			return pos, err
		}
		pos += int(hi - lo)
	}
	return pos, nil
}

// writeOneStripe 对一个条带做完整 RMW:读全部数据块 -> 合并 -> 算校验 -> 全部落盘。
func (s *Store) writeOneStripe(l Layout, stripe int64, data []byte, rangeStart int64) error {
	chunks := make([][]byte, l.N) // 按槽位存放,含校验槽
	ps := l.ParitySlot(stripe)
	dataSlot := 0
	for slot := 0; slot < l.N; slot++ {
		if slot == ps {
			continue
		}
		chunkIdx := stripe*int64(l.N-1) + int64(dataSlot)
		payload, err := s.readChunkOrZero(l, stripe, slot, RoleData)
		if err != nil {
			return fmt.Errorf("读 stripe=%d 数据块 slot=%d 失败: %w", stripe, slot, err)
		}
		if chunkIdx >= l.NumChunks(s.meta.VolumeSize) {
			payload = make([]byte, l.ChunkSize) // 卷尾不存在的逻辑块按零处理
		}
		chunks[slot] = payload
		dataSlot++
	}

	// 合并写入
	for i, b := range data {
		absOff := rangeStart + int64(i)
		inChunk := absOff % l.ChunkSize
		chunkIdx := absOff / l.ChunkSize
		k := chunkIdx - stripe*int64(l.N-1) // 条带内第几个数据块
		slot := int(k)
		if slot >= ps {
			slot++
		}
		chunks[slot][inChunk] = b
	}

	// 校验 = 所有数据块异或
	parity := make([]byte, l.ChunkSize)
	for slot := 0; slot < l.N; slot++ {
		if slot == ps {
			continue
		}
		xorBytes(parity, chunks[slot])
	}
	chunks[ps] = parity

	// 条带级原子写:begin(留底) -> 逐帧原子写 -> end。
	// 中途断电重启后,有 begin 无 end 的条带由 recoverWriteIntents 用留底回滚。
	if err := s.beginWriteIntent(l, stripe); err != nil {
		return fmt.Errorf("写意图 begin stripe=%d 失败: %w", stripe, err)
	}
	// 测试钩子:begin 留底已落盘、新帧尚未写,精确模拟撕裂断电点
	if s.testHookAfterWriteBegin != nil {
		if err := s.testHookAfterWriteBegin(l, stripe); err != nil {
			return err
		}
	}
	for slot := 0; slot < l.N; slot++ {
		role := RoleData
		if slot == ps {
			role = RoleParity
		}
		if _, err := s.writeLayoutChunk(l, stripe, slot, role, chunks[slot]); err != nil {
			return fmt.Errorf("写 stripe=%d slot=%d 失败: %w", stripe, slot, err)
		}
	}
	if err := s.endWriteIntent(l, stripe); err != nil {
		return fmt.Errorf("写意图 end stripe=%d 失败: %w", stripe, err)
	}
	return nil
}

// beginWriteIntent 记录写意图并把将被覆盖的完好原帧复制到 writeback 留底。
func (s *Store) beginWriteIntent(l Layout, stripe int64) error {
	if s.wil == nil {
		return nil
	}
	ps := l.ParitySlot(stripe)
	var slots []int
	var refs []backupRef
	for slot := 0; slot < l.N; slot++ {
		slots = append(slots, slot)
		role := RoleData
		if slot == ps {
			role = RoleParity
		}
		diskID := l.Disks[slot]
		if s.dead[diskID] {
			continue // 坏盘跳过,无原帧可留底
		}
		// 仅当槽位上确有本代完好原帧时才留底(空槽位/已被他代占用/损坏帧不留)
		home := slotPath(s.root, diskID, int(stripe))
		h, payload, err := readFrame(home)
		if err != nil || !homeFrameValid(h, l, stripe, role) {
			continue
		}
		ref := backupRef{Gen: int64(l.Gen), Stripe: stripe, Role: role, Disk: diskID, Slot: slot}
		bp := writebackPath(s.root, ref.Gen, ref.Stripe, ref.Role, ref.Disk, ref.Slot)
		size, err := writeFrameAtomic(bp, h, payload)
		if err != nil {
			return err
		}
		s.backupUsed += size
		refs = append(refs, ref)
	}
	return s.wil.append(writeIntent{
		Type: "begin", Gen: int64(l.Gen), Stripe: stripe, Slots: slots, Refs: refs,
	})
}

// endWriteIntent 标记条带写完整完成。
func (s *Store) endWriteIntent(l Layout, stripe int64) error {
	if s.wil == nil {
		return nil
	}
	if err := s.wil.append(writeIntent{
		Type: "end", Gen: int64(l.Gen), Stripe: stripe,
	}); err != nil {
		return err
	}
	// 正常完成后清理本次留底
	ps := l.ParitySlot(stripe)
	for slot := 0; slot < l.N; slot++ {
		role := RoleData
		if slot == ps {
			role = RoleParity
		}
		diskID := l.Disks[slot]
		bp := writebackPath(s.root, int64(l.Gen), stripe, role, diskID, slot)
		if info, err := osStat(bp); err == nil {
			if err := osRemove(bp); err == nil {
				s.backupUsed -= info.Size()
				if s.backupUsed < 0 {
					s.backupUsed = 0
				}
			}
		}
	}
	return syncDir(writebackDir(s.root))
}

// writeLayoutChunk 写某代布局的块。原位仍属于本代 -> 原位原子替换;
// 原位已被新一代覆盖(或半写损坏)-> 转写 backup 区,保证旧布局始终可读。
func (s *Store) writeLayoutChunk(l Layout, stripe int64, slot int, role byte, payload []byte) (bool, error) {
	diskID := l.Disks[slot]
	if s.dead[diskID] {
		return true, nil
	}
	path := slotPath(s.root, diskID, int(stripe))
	useBackup := false
	if h, _, err := readFrame(path); err == nil {
		if !homeFrameValid(h, l, stripe, role) {
			useBackup = true
		}
	} else if err == ErrChunkCorrupt {
		useBackup = true
	}

	if !useBackup {
		return s.writeHomeFrame(l, stripe, slot, role, payload)
	}

	// 转写备份(覆盖旧留底:前台写代表更新的数据,原子替换保证完整)
	bp := backupPath(backupDir(s.root), int64(l.Gen), stripe, role, diskID, slot)
	var oldSize int64
	if info, err := osStat(bp); err == nil {
		oldSize = info.Size()
	}
	size, err := writeFrameAtomic(bp, frameHeader{
		gen:        int64(l.Gen),
		stripe:     stripe,
		role:       role,
		payloadLen: l.ChunkSize,
	}, payload)
	if err != nil {
		return false, err
	}
	s.backupUsed += size - oldSize
	return false, nil
}

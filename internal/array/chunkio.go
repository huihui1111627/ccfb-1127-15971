package array

import (
	"fmt"
	"path/filepath"
)

// frameSize 一个槽位帧的定长字节数。
func frameSize(chunkSize int64) int64 { return int64(headerLen) + chunkSize + int64(trailerLen) }

// homeFrameValid 槽位上的帧是否就是布局 l 该条带该角色的块。
func homeFrameValid(h frameHeader, l Layout, stripe int64, role byte) bool {
	return h.gen == int64(l.Gen) && h.stripe == stripe && h.role == role
}

// readLayoutChunk 读取一块;缺失/损坏/被覆盖时经备份或单校验重建。
//
// 解析顺序:
//  1. 物理槽位原帧,帧头 gen/条带/角色匹配则直接用;
//  2. 原帧缺失/被新一代覆盖/CRC 损坏 -> 找 backup 区里的同代完整副本
//     (重排覆盖前一定先备份,见 rebalance.go 的 backed 阶段);
//  3. 备份也没有 -> 用同条带其余 N-1 块异或重建(单校验允许任意一块缺失)。
//
// 两块及以上同时不可用才返回错误。
func (s *Store) readLayoutChunk(l Layout, stripe int64, slot int, role byte) ([]byte, error) {
	return s.readChunk(l, stripe, slot, role, false)
}

// readChunkOrZero 同 readLayoutChunk,但槽位从未写过时返回全零块而非报错
// (空卷首次写、卷尾逻辑块使用)。
func (s *Store) readChunkOrZero(l Layout, stripe int64, slot int, role byte) ([]byte, error) {
	return s.readChunk(l, stripe, slot, role, true)
}

func (s *Store) readChunk(l Layout, stripe int64, slot int, role byte, zeroOnMiss bool) ([]byte, error) {
	diskID := l.Disks[slot]

	// 第一级:物理槽位原帧
	if !s.dead[diskID] {
		path := slotPath(s.root, diskID, int(stripe))
		h, _, err := readFrame(path)
		switch {
		case err == nil && homeFrameValid(h, l, stripe, role):
			return readFramePayload(path)
		case err == nil:
			// 帧完好但属于另一代(槽位已被覆盖)→ 落备份/重建路径
		case err == ErrChunkCorrupt:
			// 半写/损坏 → 备份/重建
		case err == ErrChunkMissing:
			// 空槽位,继续
		default:
			return nil, err
		}
	}

	// 第二级:备份区
	if p, ok := s.readBackup(l, stripe, slot, role); ok {
		return p, nil
	}

	// 第三级:单校验异或重建(非递归,避免多块缺失时的相互递归)
	return s.reconstructChunk(l, stripe, slot, role, zeroOnMiss)
}

// readBackup 直接从备份区读一块,不触发重建。
func (s *Store) readBackup(l Layout, stripe int64, slot int, role byte) ([]byte, bool) {
	diskID := l.Disks[slot]
	bp := backupPath(backupDir(s.root), int64(l.Gen), stripe, role, diskID, slot)
	if h, payload, err := readFrame(bp); err == nil && homeFrameValid(h, l, stripe, role) {
		return payload, true
	}
	return nil, false
}

// readFramePayload 重新读一次完整载荷(readFrame 已校验,这里仅保持调用点简洁)。
func readFramePayload(path string) ([]byte, error) {
	_, payload, err := readFrame(path)
	return payload, err
}

// directChunk 非递归读单块:只查原位与备份,不做异或重建。
// 第二返回值表示是否成功取得。
func (s *Store) directChunk(l Layout, stripe int64, slot int, role byte) ([]byte, bool) {
	diskID := l.Disks[slot]
	if !s.dead[diskID] {
		path := slotPath(s.root, diskID, int(stripe))
		if h, payload, err := readFrame(path); err == nil && homeFrameValid(h, l, stripe, role) {
			return payload, true
		}
	}
	if p, ok := s.readBackup(l, stripe, slot, role); ok {
		return p, true
	}
	return nil, false
}

// reconstructChunk 用同条带其余 N-1 个块异或重建目标块(非递归)。
// 单校验阵列只允许一块缺失:收集其余块时若再有缺失即返回明确错误。
// zeroOnMiss 且整带为空(新卷/卷尾)时返回零块。
func (s *Store) reconstructChunk(l Layout, stripe int64, missingSlot int, role byte, zeroOnMiss bool) ([]byte, error) {
	if zeroOnMiss && s.stripeIsEmpty(l, stripe) {
		return make([]byte, l.ChunkSize), nil
	}
	out := make([]byte, l.ChunkSize)
	ps := l.ParitySlot(stripe)
	gathered := 0
	var unavailable []int
	for slot := 0; slot < l.N; slot++ {
		if slot == missingSlot {
			continue
		}
		r := RoleData
		if slot == ps {
			r = RoleParity
		}
		p, ok := s.directChunk(l, stripe, slot, r)
		if !ok {
			unavailable = append(unavailable, slot)
			continue
		}
		xorBytes(out, p)
		gathered++
	}
	if len(unavailable) > 0 {
		return nil, fmt.Errorf("stripe=%d 除 slot=%d 外还有不可用块 %v,单校验无法重建",
			stripe, missingSlot, unavailable)
	}
	if gathered != l.N-1 {
		return nil, fmt.Errorf("stripe=%d 可用块不足,无法重建", stripe)
	}
	return out, nil
}

// stripeIsEmpty 判断一个条带在物理槽位与备份区是否完全没有本代帧。
func (s *Store) stripeIsEmpty(l Layout, stripe int64) bool {
	ps := l.ParitySlot(stripe)
	for slot := 0; slot < l.N; slot++ {
		diskID := l.Disks[slot]
		if s.dead[diskID] {
			continue // 坏盘不参与"空"判断,交给重建/上层
		}
		role := RoleData
		if slot == ps {
			role = RoleParity
		}
		path := slotPath(s.root, diskID, int(stripe))
		if h, _, err := readFrame(path); err == nil && homeFrameValid(h, l, stripe, role) {
			return false
		}
		bp := backupPath(backupDir(s.root), int64(l.Gen), stripe, role, diskID, slot)
		if h, _, err := readFrame(bp); err == nil && homeFrameValid(h, l, stripe, role) {
			return false
		}
	}
	return true
}

// writeHomeFrame 写物理槽位原帧(临时文件+fsync+rename 原子替换),带容量检查与记账。
// 盘已坏则跳过(降级写),由后续 Scrub/盘恢复补回。
func (s *Store) writeHomeFrame(l Layout, stripe int64, slot int, role byte, payload []byte) (skipped bool, err error) {
	diskID := l.Disks[slot]
	if s.dead[diskID] {
		return true, nil
	}
	if int64(len(payload)) != l.ChunkSize {
		return false, fmt.Errorf("载荷长度 %d 与 chunkSize %d 不符", len(payload), l.ChunkSize)
	}
	size := frameSize(l.ChunkSize)
	key := fmt.Sprintf("%d:slot-%012d", diskID, stripe)
	old := s.slotSize[key]
	if s.diskUsed[diskID]-old+size > s.meta.DiskCapBytes {
		return false, fmt.Errorf("%w: disk-%d 需要 %d 字节,已用 %d,容量 %d",
			ErrNoSpace, diskID, size, s.diskUsed[diskID], s.meta.DiskCapBytes)
	}
	path := slotPath(s.root, diskID, int(stripe))
	if _, err := writeFrameAtomic(path, frameHeader{
		gen:        int64(l.Gen),
		stripe:     stripe,
		role:       role,
		payloadLen: l.ChunkSize,
	}, payload); err != nil {
		return false, err
	}
	s.diskUsed[diskID] += size - old
	s.slotSize[key] = size
	return false, nil
}

// backupFrame 把一个原帧完整复制到 backup 区(重排覆盖前的留底)。
// 已存在同路径备份则复用(断电重入时保持幂等,绝不覆盖已有留底)。
func (s *Store) backupFrame(l Layout, stripe int64, slot int, role byte) (backupRef, bool, error) {
	diskID := l.Disks[slot]
	ref := backupRef{Gen: int64(l.Gen), Stripe: stripe, Role: role, Disk: diskID, Slot: slot}
	bp := backupPath(backupDir(s.root), ref.Gen, ref.Stripe, ref.Role, ref.Disk, ref.Slot)
	if h, _, err := readFrame(bp); err == nil && homeFrameValid(h, l, stripe, role) {
		return ref, true, nil // 已有完整留底,幂等返回
	}
	h, payload, err := readFrame(slotPath(s.root, diskID, int(stripe)))
	if err != nil {
		return ref, false, err
	}
	if !homeFrameValid(h, l, stripe, role) {
		return ref, false, fmt.Errorf("槽位 disk-%d/slot-%d 上的帧不属于 gen=%d stripe=%d",
			diskID, slot, l.Gen, stripe)
	}
	size, err := writeFrameAtomic(bp, h, payload)
	if err != nil {
		return ref, false, err
	}
	s.backupUsed += size
	return ref, false, nil
}

// backupCorruptSlot 物理槽位帧损坏(半写/坏数据)时,先按旧布局用校验把该块重建出来,
// 再把完整重建结果写入 backup 区,确保覆盖前旧数据仍有完整留底。
// stripe 为物理槽位编号(= 旧条带号),diskID 为所在盘。
func (s *Store) backupCorruptSlot(old, new Layout, stripe, diskID int) (backupRef, bool, error) {
	ref := backupRef{Gen: int64(old.Gen), Stripe: int64(stripe), Disk: diskID, Slot: stripe}
	// 该盘在旧布局中的条带内槽位序号
	oldSlot := -1
	for i, id := range old.Disks {
		if id == diskID {
			oldSlot = i
			break
		}
	}
	if oldSlot < 0 {
		return ref, false, nil // 新盘,旧布局里没有它的数据,无需留底
	}
	role := RoleData
	if old.ParitySlot(int64(stripe)) == oldSlot {
		role = RoleParity
	}
	ref.Role = role
	// 已有完整备份则幂等复用
	bp := backupPath(backupDir(s.root), ref.Gen, ref.Stripe, role, diskID, stripe)
	if h, _, err := readFrame(bp); err == nil && homeFrameValid(h, old, int64(stripe), role) {
		return ref, true, nil
	}
	payload, err := s.readLayoutChunk(old, int64(stripe), oldSlot, role)
	if err != nil {
		return ref, false, fmt.Errorf("损坏槽位 disk-%d/stripe-%d 重建失败: %w", diskID, stripe, err)
	}
	size, err := writeFrameAtomic(bp, frameHeader{
		gen:        int64(old.Gen),
		stripe:     int64(stripe),
		role:       role,
		payloadLen: old.ChunkSize,
	}, payload)
	if err != nil {
		return ref, false, err
	}
	s.backupUsed += size
	return ref, true, nil
}

// removeBackup 删除一个备份并更新记账。
func (s *Store) removeBackup(ref backupRef) error {
	bp := backupPath(backupDir(s.root), ref.Gen, ref.Stripe, ref.Role, ref.Disk, ref.Slot)
	info, err := osStat(bp)
	if err != nil {
		if isNotExist(err) {
			return nil
		}
		return err
	}
	if err := osRemove(bp); err != nil && !isNotExist(err) {
		return err
	}
	s.backupUsed -= info.Size()
	if s.backupUsed < 0 {
		s.backupUsed = 0
	}
	return syncDir(backupDir(s.root))
}

// removeSlotFrame GC 旧代原帧。stripe 即物理槽位编号。
func (s *Store) removeSlotFrame(diskID, stripe int) error {
	key := fmt.Sprintf("%d:slot-%012d", diskID, stripe)
	path := slotPath(s.root, diskID, stripe)
	info, err := osStat(path)
	if err != nil {
		if isNotExist(err) {
			return nil
		}
		return err
	}
	if err := osRemove(path); err != nil && !isNotExist(err) {
		return err
	}
	if old, ok := s.slotSize[key]; ok {
		s.diskUsed[diskID] -= old
		if s.diskUsed[diskID] < 0 {
			s.diskUsed[diskID] = 0
		}
		delete(s.slotSize, key)
	} else {
		s.diskUsed[diskID] -= info.Size()
	}
	return syncDir(filepath.Dir(path))
}

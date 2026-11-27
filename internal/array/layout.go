// Package array 实现一个用本地文件模拟多块磁盘的条带化单校验存储(RAID-5 风格),
// 支持在线扩盘/缩盘/修改条带块大小,重排期间数据不丢、可断电恢复。
package array

import "fmt"

// Layout 描述一代布局:N 块盘、每块 chunkSize 字节、单校验、校验块轮换落盘。
//
// 编址方式:
//
//	stripe s 内有 N 个槽位,其中 1 个校验槽、N-1 个数据槽
//	校验槽位置 paritySlot(s) = (s * (N-1)) % N   (left-symmetric 轮换,校验均匀分布)
//	数据槽按槽位顺序依次承载逻辑块索引 s*(N-1)+0 .. s*(N-1)+N-2
type Layout struct {
	Gen       int   `json:"gen"`        // 布局代数(每次重排 +1)
	N         int   `json:"n"`          // 盘数(含校验)
	ChunkSize int64 `json:"chunk_size"` // 每块条带块字节数
	Disks     []int `json:"disks"`      // 参与本代布局的磁盘 ID,顺序即槽位中的盘顺序
}

func (l Layout) DataDisks() int { return l.N - 1 }

// ParitySlot 第 s 个条带的校验落在哪个槽位。
// 每推进一个条带校验槽移动 N-1 位(模 N),保证长期均匀轮换到每块盘。
func (l Layout) ParitySlot(s int64) int {
	return int((s * int64(l.N-1)) % int64(l.N))
}

// ChunkLoc 一个逻辑块(编号 chunkIdx,每块 ChunkSize 字节)在本代布局中的物理位置。
type ChunkLoc struct {
	Stripe int64 // 条带号
	Slot   int   // 该条带内的槽位(0..N-1)
	DiskID int   // 物理盘 ID
	Role   byte  // 'D' 数据 / 'P' 校验
}

// Locate 逻辑块 -> 物理位置。
func (l Layout) Locate(chunkIdx int64) ChunkLoc {
	s := chunkIdx / int64(l.N-1)
	k := chunkIdx % int64(l.N-1) // 条带内第 k 个数据块
	ps := l.ParitySlot(s)
	slot := int(k)
	if slot >= ps { // 校验槽占了一个位置,数据槽顺延
		slot++
	}
	return ChunkLoc{
		Stripe: s,
		Slot:   slot,
		DiskID: l.Disks[slot],
		Role:   'D',
	}
}

// ParityLoc 第 s 个条带校验块的物理位置。
func (l Layout) ParityLoc(s int64) ChunkLoc {
	slot := l.ParitySlot(s)
	return ChunkLoc{Stripe: s, Slot: slot, DiskID: l.Disks[slot], Role: 'P'}
}

// NumStripes 给定卷逻辑容量需要多少个条带。
func (l Layout) NumStripes(volumeSize int64) int64 {
	return (volumeSize + l.ChunkSize*int64(l.N-1) - 1) / (l.ChunkSize * int64(l.N-1))
}

// NumChunks 逻辑块总数。
func (l Layout) NumChunks(volumeSize int64) int64 {
	return (volumeSize + l.ChunkSize - 1) / l.ChunkSize
}

// OffsetOf 逻辑字节偏移 -> (逻辑块号, 块内偏移)。
func OffsetOf(off, chunkSize int64) (chunkIdx, inChunk int64) {
	return off / chunkSize, off % chunkSize
}

func (l Layout) String() string {
	return fmt.Sprintf("gen=%d n=%d chunk=%d disks=%v", l.Gen, l.N, l.ChunkSize, l.Disks)
}

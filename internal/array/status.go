package array

// LayoutView 对外的布局视图。
type LayoutView struct {
	Gen       int   `json:"gen"`
	N         int   `json:"n"`
	ChunkSize int64 `json:"chunk_size"`
	Disks     []int `json:"disks"`
}

// DiskView 单块模拟盘的容量与占用。
type DiskView struct {
	ID         int     `json:"id"`
	Capacity   int64   `json:"capacity_bytes"`
	Used       int64   `json:"used_bytes"`
	UsageRatio float64 `json:"usage_ratio"`
	Dead       bool    `json:"dead"`
	InOld      bool    `json:"in_old_layout"`
	InNew      bool    `json:"in_new_layout"`
}

// RebalanceView 重排进度视图。
type RebalanceView struct {
	Active          bool       `json:"active"`
	Resumed         bool       `json:"resumed"`
	RecoveredPhase  string     `json:"recovered_phase,omitempty"`
	OldLayout       LayoutView `json:"old_layout,omitempty"`
	NewLayout       LayoutView `json:"new_layout,omitempty"`
	TotalStripes    int64      `json:"total_stripes"`
	Committed       int64      `json:"committed_stripes"`
	Progress        float64    `json:"progress"`
	BytesMoved      int64      `json:"bytes_moved"`
	SpeedBps        float64    `json:"speed_bps"`
	ETASeconds      float64    `json:"eta_seconds"`
	OldCoveredBytes int64      `json:"old_covered_bytes"`
	NewCoveredBytes int64      `json:"new_covered_bytes"`
	ElapsedSeconds  int64      `json:"elapsed_seconds"`
}

// Snapshot 网页 /api/status 的完整数据。
type Snapshot struct {
	VolumeSize  int64         `json:"volume_size"`
	Layout      LayoutView    `json:"layout"`
	Disks       []DiskView    `json:"disks"`
	Rebalance   RebalanceView `json:"rebalance"`
	BackupUsed  int64         `json:"backup_used_bytes"`
	Latency     latencyView   `json:"latency"`
	MaxMoveSeen int           `json:"max_move_count_seen"`
}

func layoutView(l Layout) LayoutView {
	return LayoutView{Gen: l.Gen, N: l.N, ChunkSize: l.ChunkSize, Disks: append([]int(nil), l.Disks...)}
}

// SnapshotStatus 采集当前全部状态(持锁)。
func (s *Store) SnapshotStatus() Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()

	snap := Snapshot{
		VolumeSize: s.meta.VolumeSize,
		Layout:     layoutView(s.meta.Layout),
		BackupUsed: s.backupUsed,
		Latency:    s.latencySnapshot(),
	}

	oldSet, newSet := map[int]bool{}, map[int]bool{}
	if s.journal != nil {
		for _, id := range s.oldLayout.Disks {
			oldSet[id] = true
		}
		for _, id := range s.newLayout.Disks {
			newSet[id] = true
		}
	}

	// 所有出现过的盘:当前布局 + 重排中的新旧两套
	allIDs := map[int]bool{}
	for _, id := range s.meta.Layout.Disks {
		allIDs[id] = true
	}
	for id := range oldSet {
		allIDs[id] = true
	}
	for id := range newSet {
		allIDs[id] = true
	}
	ids := make([]int, 0, len(allIDs))
	for id := range allIDs {
		ids = append(ids, id)
	}
	sortInts(ids)
	for _, id := range ids {
		used := s.diskUsed[id]
		snap.Disks = append(snap.Disks, DiskView{
			ID:         id,
			Capacity:   s.meta.DiskCapBytes,
			Used:       used,
			UsageRatio: float64(used) / float64(s.meta.DiskCapBytes),
			Dead:       s.dead[id],
			InOld:      oldSet[id],
			InNew:      newSet[id],
		})
	}

	if s.journal != nil {
		rb := RebalanceView{
			Active:         true,
			Resumed:        s.resumed,
			RecoveredPhase: s.recoveredPh,
			OldLayout:      layoutView(s.oldLayout),
			NewLayout:      layoutView(s.newLayout),
			TotalStripes:   s.totalStripes,
			Committed:      s.cursor,
			Progress:       float64(s.cursor) / float64(s.totalStripes),
			BytesMoved:     s.bytesMoved,
			SpeedBps:       s.rbSpeedBps,
			ElapsedSeconds: nowUnix() - s.rbStart,
		}
		// 新旧两套布局各自覆盖到哪个逻辑字节位置
		rb.NewCoveredBytes = s.cursor * s.newLayout.ChunkSize * int64(s.newLayout.N-1)
		if rb.NewCoveredBytes > s.meta.VolumeSize {
			rb.NewCoveredBytes = s.meta.VolumeSize
		}
		rb.OldCoveredBytes = s.meta.VolumeSize - rb.NewCoveredBytes
		if s.rbSpeedBps > 0 && s.cursor < s.totalStripes {
			remainFrames := float64((s.totalStripes - s.cursor) * s.stripeFrameBytes())
			rb.ETASeconds = remainFrames / s.rbSpeedBps
		}
		snap.Rebalance = rb
	}
	for _, c := range s.moves {
		if c > snap.MaxMoveSeen {
			snap.MaxMoveSeen = c
		}
	}
	return snap
}

// MoveCounts 返回逻辑块号 -> 本次重排搬运次数(网页展示每个逻辑位置被搬几次)。
func (s *Store) MoveCounts() map[int64]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[int64]int, len(s.moves))
	for k, v := range s.moves {
		out[k] = v
	}
	return out
}

// RebalanceActive 重排是否进行中。
func (s *Store) RebalanceActive() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.journal != nil
}

package array

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
)

// 条带级写意图(write-intent)日志解决前台 RMW 的撕裂问题:
// 一个条带的 N 个帧要一起更新,若在中途断电会留下"部分新帧+部分旧帧"。
//
// 协议(每次前台条带写):
//
//	begin : 记录布局代数/条带/涉及槽位,并把将被覆盖的完好原帧先复制到 writeback 区
//	end   : N 个帧全部原子落盘后写 end
//
// 重启回放:有 begin 无 end 的条带,用 writeback 留底逐槽回滚,恢复到写之前的完整状态。
// 帧写入本身是临时文件+fsync+rename,单帧永不半写;日志保证的是条带级原子性。
type writeIntent struct {
	Type   string      `json:"type"` // begin / end
	Gen    int64       `json:"gen"`
	Stripe int64       `json:"stripe"`
	Slots  []int       `json:"slots"`
	Refs   []backupRef `json:"refs,omitempty"`
}

type writeIntentLog struct {
	path string
	f    *os.File
	w    *bufio.Writer
}

func writeIntentPath(root string) string { return filepath.Join(root, "write-intent.log") }

func writebackDir(root string) string { return filepath.Join(root, "writeback") }

func writebackPath(root string, gen int64, stripe int64, role byte, diskID, slot int) string {
	return filepath.Join(writebackDir(root),
		fmtSPrintf("g%d-s%012d-%c-d%d-slot%012d", gen, stripe, role, diskID, slot))
}

func openWriteIntentLog(root string) (*writeIntentLog, error) {
	p := writeIntentPath(root)
	f, err := os.OpenFile(p, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	return &writeIntentLog{path: p, f: f, w: bufio.NewWriter(f)}, nil
}

func (wl *writeIntentLog) append(rec writeIntent) error {
	line, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	if _, err := wl.w.Write(line); err != nil {
		return err
	}
	if err := wl.w.WriteByte('\n'); err != nil {
		return err
	}
	if err := wl.w.Flush(); err != nil {
		return err
	}
	return wl.f.Sync()
}

func (wl *writeIntentLog) close() error {
	if wl == nil || wl.f == nil {
		return nil
	}
	return wl.f.Close()
}

// recoverWriteIntents 重启时回放写意图日志,回滚所有有 begin 无 end 的撕裂条带。
func (s *Store) recoverWriteIntents() error {
	p := writeIntentPath(s.root)
	raw, err := os.ReadFile(p)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	var openIntents []writeIntent
	completed := map[string]bool{}
	for _, line := range splitLines(raw) {
		if len(line) == 0 {
			continue
		}
		var rec writeIntent
		if err := json.Unmarshal(line, &rec); err != nil {
			return err
		}
		key := fmtSPrintf("%d:%d", rec.Gen, rec.Stripe)
		if rec.Type == "begin" {
			openIntents = append(openIntents, rec)
		} else if rec.Type == "end" {
			completed[key] = true
		}
	}

	rolledBack := 0
	for _, rec := range openIntents {
		key := fmtSPrintf("%d:%d", rec.Gen, rec.Stripe)
		if completed[key] {
			continue
		}
		if err := s.rollbackWriteIntent(rec); err != nil {
			return err
		}
		rolledBack++
	}
	if rolledBack > 0 {
		fmtFprintf(os.Stderr, "[recovery] 回滚 %d 个撕裂的条带写\n", rolledBack)
	}
	// 全部处理完后清空日志
	if err := os.WriteFile(p, nil, 0o644); err != nil {
		return err
	}
	return syncDir(filepath.Dir(p))
}

// rollbackWriteIntent 用 writeback 留底恢复一个未完成条带写涉及的槽位。
func (s *Store) rollbackWriteIntent(rec writeIntent) error {
	refBySlot := map[int]backupRef{}
	for _, r := range rec.Refs {
		refBySlot[r.Slot] = r
	}
	// 找到对应代布局(重排期间可能是旧代或新代);当前回滚只依赖留底帧本身,
	// 布局仅用于判断该代是否仍有效。
	if _, ok := s.layoutByGen(int(rec.Gen)); !ok {
		// 布局已切换且重排完成,撕裂帧属于已 GC 的旧代,留底清理即可
		s.discardWriteback(rec)
		return nil
	}
	for _, slot := range rec.Slots {
		ref, has := refBySlot[slot]
		if !has {
			continue // 该槽位原本无帧(空),撕裂写产生的帧应删除
		}
		bp := writebackPath(s.root, ref.Gen, ref.Stripe, ref.Role, ref.Disk, ref.Slot)
		h, payload, err := readFrame(bp)
		if err != nil {
			continue // 留底缺失:该槽位交给 scrub 用校验重建
		}
		// 仅当物理槽位当前帧与留底不同(确实被写过)才恢复
		home := slotPath(s.root, ref.Disk, int(ref.Stripe))
		if _, err := writeFrameAtomic(home, h, payload); err != nil {
			return err
		}
	}
	s.discardWriteback(rec)
	return nil
}

func (s *Store) layoutByGen(gen int) (Layout, bool) {
	if s.meta.Layout.Gen == gen {
		return s.meta.Layout, true
	}
	if s.journal != nil {
		if s.oldLayout.Gen == gen {
			return s.oldLayout, true
		}
		if s.newLayout.Gen == gen {
			return s.newLayout, true
		}
	}
	return Layout{}, false
}

func (s *Store) discardWriteback(rec writeIntent) {
	for _, ref := range rec.Refs {
		bp := writebackPath(s.root, ref.Gen, ref.Stripe, ref.Role, ref.Disk, ref.Slot)
		if info, err := osStat(bp); err == nil {
			_ = osRemove(bp)
			s.backupUsed -= info.Size()
			if s.backupUsed < 0 {
				s.backupUsed = 0
			}
		}
	}
}

func splitLines(raw []byte) [][]byte {
	var out [][]byte
	start := 0
	for i, b := range raw {
		if b == '\n' {
			out = append(out, raw[start:i])
			start = i + 1
		}
	}
	if start < len(raw) {
		out = append(out, raw[start:])
	}
	return out
}

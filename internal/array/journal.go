package array

import (
	"bufio"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
)

// 重排日志(journal)记录一次重排的全过程,每条记录 fsync 落盘:
//
//	transit : 重排开始,记录新旧两代完整布局(重启后据此恢复重排上下文)
//	begin   : 开始搬运某个新条带
//	backed  : 该条带所有将被覆盖的旧块,已在 backup 区留好完整副本
//	commit  : 该条带的新块全部完整落盘
//
// 规则:游标只在 commit 后推进。重启后没有 commit 的条带一律视为未完成,
// 从旧布局(原位或备份)重新读取、重新搬运,保证任何位置在一次重排中只搬一次。
type journalRecord struct {
	Type   string      `json:"type"`
	Stripe int64       `json:"stripe"`
	Old    *Layout     `json:"old,omitempty"`
	New    *Layout     `json:"new,omitempty"`
	Volume int64       `json:"volume,omitempty"`
	Refs   []backupRef `json:"refs,omitempty"`
}

// backupRef 备份区中一个旧块副本的定位信息。
type backupRef struct {
	Gen    int64 `json:"gen"`
	Stripe int64 `json:"stripe"`
	Role   byte  `json:"role"`
	Disk   int   `json:"disk"`
	Slot   int   `json:"slot"`
}

type Journal struct {
	f         *os.File
	w         *bufio.Writer
	path      string
	Old       Layout
	New       Layout
	Volume    int64
	Committed int64 // 已 commit 的连续条带数(= 重开后恢复游标)
	// 重启恢复用:记录最后一个未完成条带所处阶段(仅用于状态展示)
	RecoveredPhase string
}

func journalPath(root string) string { return filepath.Join(root, "rebuild.log") }

// createJournal 重排开始时创建日志;若已存在残留日志直接报错(不应发生,由上层保证)。
func createJournal(root string, old, new Layout, volume int64) (*Journal, error) {
	p := journalPath(root)
	f, err := os.OpenFile(p, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	j := &Journal{f: f, w: bufio.NewWriter(f), path: p, Old: old, New: new, Volume: volume}
	if err := j.append(journalRecord{Type: "transit", Old: &old, New: &new, Volume: volume}); err != nil {
		f.Close()
		return nil, err
	}
	return j, nil
}

// openJournal 重启后回放日志,得到恢复游标与未完成条带的阶段。
// 断电时最后一个条带可能只写了 begin/backed 而没有 commit;这些不完整的尾部
// 记录会被截断(对应条带将整体重做),截断前的阶段通过 RecoveredPhase 报告。
func openJournal(root string) (*Journal, error) {
	p := journalPath(root)
	raw, err := os.ReadFile(p)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}

	j := &Journal{path: p, Committed: 0}
	var expectStripe int64
	phase := ""
	validLen := 0 // 最后一个 commit 之后的有效字节边界
	off := 0
	for len(raw) > 0 {
		nl := indexByte(raw, '\n')
		var line []byte
		if nl < 0 {
			line, raw = raw, nil
		} else {
			line, raw = raw[:nl], raw[nl+1:]
		}
		if len(line) == 0 {
			off++
			continue
		}
		var r journalRecord
		if err := json.Unmarshal(line, &r); err != nil {
			return nil, err
		}
		switch r.Type {
		case "transit":
			j.Old, j.New, j.Volume = *r.Old, *r.New, r.Volume
		case "begin":
			if r.Stripe != expectStripe {
				return nil, errJournalOrder("begin", r.Stripe, expectStripe)
			}
			phase = "begin"
		case "backed":
			if r.Stripe != expectStripe || phase != "begin" {
				return nil, errJournalOrder("backed", r.Stripe, expectStripe)
			}
			phase = "backed"
		case "commit":
			if r.Stripe != expectStripe || (phase != "backed" && phase != "begin") {
				return nil, errJournalOrder("commit", r.Stripe, expectStripe)
			}
			expectStripe++
			j.Committed++
			phase = ""
			if nl >= 0 {
				validLen = off + len(line) + 1
			} else {
				validLen = off + len(line)
			}
		default:
			return nil, errJournalOrder(r.Type, r.Stripe, expectStripe)
		}
		off += len(line)
		if nl >= 0 {
			off++
		}
	}
	j.RecoveredPhase = phase // 非空表示有条带在 phase 阶段中断电

	// 截断未完成条带的尾部记录,保证后续 append 的顺序合法性
	if int64(validLen) < fileSize(p) {
		if err := os.Truncate(p, int64(validLen)); err != nil {
			return nil, err
		}
		if err := syncDir(filepath.Dir(p)); err != nil {
			return nil, err
		}
	}

	// 以追加方式重新打开,继续写后续记录。
	af, err := os.OpenFile(p, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	j.f = af
	j.w = bufio.NewWriter(af)
	return j, nil
}

func indexByte(b []byte, c byte) int {
	for i, x := range b {
		if x == c {
			return i
		}
	}
	return -1
}

func fileSize(p string) int64 {
	info, err := os.Stat(p)
	if err != nil {
		return 0
	}
	return info.Size()
}

type journalOrderError struct {
	op     string
	got    int64
	expect int64
}

func (e *journalOrderError) Error() string {
	return "journal 记录顺序错乱: " + e.op
}

func errJournalOrder(op string, got, expect int64) error {
	return &journalOrderError{op: op, got: got, expect: expect}
}

func (j *Journal) append(r journalRecord) error {
	line, err := json.Marshal(r)
	if err != nil {
		return err
	}
	if _, err := j.w.Write(line); err != nil {
		return err
	}
	if err := j.w.WriteByte('\n'); err != nil {
		return err
	}
	if err := j.w.Flush(); err != nil {
		return err
	}
	return j.f.Sync() // 每条记录都落盘,断电边界清晰
}

func (j *Journal) AppendBegin(stripe int64) error {
	return j.append(journalRecord{Type: "begin", Stripe: stripe})
}

func (j *Journal) AppendBacked(stripe int64, refs []backupRef) error {
	return j.append(journalRecord{Type: "backed", Stripe: stripe, Refs: refs})
}

func (j *Journal) AppendCommit(stripe int64) error {
	return j.append(journalRecord{Type: "commit", Stripe: stripe})
}

// Close 关闭日志文件。
func (j *Journal) Close() error {
	if j == nil || j.f == nil {
		return nil
	}
	return j.f.Close()
}

// remove 重排正常结束后删除日志。
func (j *Journal) remove() error {
	if err := j.Close(); err != nil {
		return err
	}
	if err := os.Remove(j.path); err != nil && !os.IsNotExist(err) {
		return err
	}
	return syncDir(filepath.Dir(j.path))
}

// 兜底:防止 io 包未使用告警(预留流式回放扩展)。
var _ = io.EOF

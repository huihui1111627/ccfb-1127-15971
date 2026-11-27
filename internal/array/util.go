package array

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

func fmtSPrintf(format string, a ...any) string { return fmt.Sprintf(format, a...) }

func fmtFprintf(f *os.File, format string, a ...any) (int, error) {
	return fmt.Fprintf(f, format, a...)
}

func sortInts(x []int) { sort.Ints(x) }

func filterInts(x []int, keep []int) []int {
	m := map[int]bool{}
	for _, v := range keep {
		m[v] = true
	}
	out := x[:0]
	for _, v := range x {
		if m[v] {
			out = append(out, v)
		}
	}
	return out
}

func filepathDir(p string) string { return filepath.Dir(p) }

func filepathJoin(elem ...string) string { return filepath.Join(elem...) }

// parseBackupName 解析 backupFrame 生成的备份文件名:
// g<gen>-s<stripe>-<role>-d<disk>-slot<slot>
func parseBackupName(name string, ref *backupRef) bool {
	parts := strings.Split(name, "-")
	// ["g<gen>", "s<stripe>", "<role>", "d<disk>", "slot<slot>"]
	if len(parts) != 5 ||
		!strings.HasPrefix(parts[0], "g") ||
		!strings.HasPrefix(parts[1], "s") ||
		!strings.HasPrefix(parts[3], "d") ||
		!strings.HasPrefix(parts[4], "slot") {
		return false
	}
	gen, err := strconv.ParseInt(parts[0][1:], 10, 64)
	if err != nil {
		return false
	}
	stripe, err := strconv.ParseInt(parts[1][1:], 10, 64)
	if err != nil {
		return false
	}
	role := parts[2][0]
	if role != RoleData && role != RoleParity {
		return false
	}
	disk, err := strconv.Atoi(parts[3][1:])
	if err != nil {
		return false
	}
	slot, err := strconv.Atoi(parts[4][4:])
	if err != nil {
		return false
	}
	*ref = backupRef{Gen: gen, Stripe: stripe, Role: role, Disk: disk, Slot: slot}
	return true
}

func nowUnix() int64 { return time.Now().Unix() }

func nowFloat() float64 {
	return float64(time.Now().UnixNano()) / 1e9
}

func isNotExist(err error) bool { return errors.Is(err, fs.ErrNotExist) }

func osStat(path string) (fs.FileInfo, error) { return os.Stat(path) }

func osRemove(path string) error { return os.Remove(path) }

// writeJSONAtomic 临时文件 + fsync + rename,保证元数据文件永远是一份完整 JSON。
func writeJSONAtomic(path string, v any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".tmp-json-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	enc := json.NewEncoder(tmp)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

func readJSON(path string, v any) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return json.NewDecoder(f).Decode(v)
}

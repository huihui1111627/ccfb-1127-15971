package array

import (
	"bufio"
	"os"
	"strings"
)

// journalLastUncommittedPhase 返回 journal 中最后一个没有对应 commit 的 begin/backed 阶段;
// 全部条带都已 commit 时返回空串。
func journalLastUncommittedPhase(root string) string {
	f, err := os.Open(journalPath(root))
	if err != nil {
		return ""
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 16<<20)
	phase := ""
	for sc.Scan() {
		line := sc.Text()
		switch {
		case strings.Contains(line, `"type":"begin"`):
			phase = "begin"
		case strings.Contains(line, `"type":"backed"`):
			phase = "backed"
		case strings.Contains(line, `"type":"commit"`):
			phase = ""
		}
	}
	return phase
}

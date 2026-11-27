package array

import (
	"math/rand"
	"os"
	"testing"
	"time"
)

func waitMs(n int) { time.Sleep(time.Duration(n) * time.Millisecond) }

func newTestRng(seed int64) *rand.Rand { return rand.New(rand.NewSource(seed)) }

func readDirNames(dir string) ([]string, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(ents))
	for _, e := range ents {
		names = append(names, e.Name())
	}
	return names, nil
}

func readFileAll(path string) ([]byte, error) { return os.ReadFile(path) }

// waitWorkerDone 等待重排 worker goroutine 退出(测试钩子触发崩溃路径后)。
func waitWorkerDone(t *testing.T, st *Store) {
	t.Helper()
	st.mu.Lock()
	done := st.workerDone
	st.mu.Unlock()
	if done == nil {
		return
	}
	for i := 0; i < 200; i++ {
		select {
		case <-done:
			return
		default:
			waitMs(10)
		}
	}
	t.Fatal("重排 worker 未在预期时间内退出")
}

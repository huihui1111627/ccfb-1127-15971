package array

import (
	"bytes"
	"testing"
)

// 前台条带写在 begin 之后、end 之前断电:只写了部分帧形成撕裂条带。
// 重启后写意图回滚必须把整条带恢复到写之前的完整状态,数据与校验全对。
func TestTornFrontendWriteRollback(t *testing.T) {
	dir := t.TempDir()
	st, err := Create(dir, []int{0, 1, 2, 3}, 4096, 1<<16, 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	// 先写一版完整数据
	original := make([]byte, 1<<16)
	rng := newTestRng(31337)
	if _, err := rng.Read(original); err != nil {
		t.Fatal(err)
	}
	if _, err := st.WriteAt(original, 0); err != nil {
		t.Fatal(err)
	}
	if rep, err := st.Scrub(); err != nil || len(rep.Errors) != 0 {
		t.Fatalf("初始巡检失败: err=%v errors=%v", err, rep.Errors)
	}

	// 第二次写:钩子在 begin 后返回崩溃,只留下 begin 记录(帧可能部分已写)
	patch := bytes.Repeat([]byte{0x7E}, 1<<16)
	st.testHookAfterWriteBegin = func(l Layout, stripe int64) error {
		return errInjectedCrash
	}
	_, werr := st.WriteAt(patch, 0)
	if werr == nil {
		t.Fatal("注入崩溃后写应当失败")
	}
	st.testHookAfterWriteBegin = nil
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	// 重开:写意图回滚撕裂条带
	st2, err := Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st2.Close()

	got := make([]byte, len(original))
	if _, err := st2.ReadAt(got, 0); err != nil {
		t.Fatalf("回滚后读: %v", err)
	}
	if !bytes.Equal(got, original) {
		for i := range got {
			if got[i] != original[i] {
				t.Fatalf("撕裂回滚后数据不一致,首处偏移 %d: got=%d want=%d",
					i, got[i], original[i])
			}
		}
	}
	rep, err := st2.Scrub()
	if err != nil {
		t.Fatalf("回滚后巡检: %v", err)
	}
	if len(rep.Errors) != 0 {
		t.Fatalf("回滚后巡检错误: %v", rep.Errors)
	}

	// 回滚后阵列应能正常接受新写并保持正确
	next := make([]byte, 1<<16)
	rng2 := newTestRng(8888)
	if _, err := rng2.Read(next); err != nil {
		t.Fatal(err)
	}
	if _, err := st2.WriteAt(next, 0); err != nil {
		t.Fatalf("回滚后重写: %v", err)
	}
	got2 := make([]byte, len(next))
	if _, err := st2.ReadAt(got2, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got2, next) {
		t.Fatal("回滚后重写数据不一致")
	}
	if rep, err := st2.Scrub(); err != nil || len(rep.Errors) != 0 {
		t.Fatalf("重写后巡检: err=%v errors=%v", err, rep.Errors)
	}
}

// 写意图正常完成时不应残留 begin(都有配对 end),writeback 目录应清空。
func TestWriteIntentCleanOnSuccess(t *testing.T) {
	st, dir := openTestArray(t, 3, 2048, 8192)
	defer st.Close()
	data := make([]byte, 8192)
	for i := range data {
		data[i] = byte(i)
	}
	if _, err := st.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}
	if ents, _ := readDirNames(writebackDir(dir)); len(ents) != 0 {
		t.Fatalf("正常写后 writeback 残留 %d 个文件", len(ents))
	}
	raw, err := readFileAll(writeIntentPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	// 日志在每次 Open 恢复时清空,正常运行中 begin/end 配对;这里只验证不出现孤立 begin
	lines := splitLines(raw)
	begins, ends := 0, 0
	for _, ln := range lines {
		if bytes.Contains(ln, []byte(`"type":"begin"`)) {
			begins++
		}
		if bytes.Contains(ln, []byte(`"type":"end"`)) {
			ends++
		}
	}
	if begins != ends {
		t.Fatalf("写意图 begin=%d end=%d 不配对", begins, ends)
	}
}

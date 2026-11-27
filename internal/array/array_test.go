package array

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func openTestArray(t *testing.T, n int, chunk, size int64) (*Store, string) {
	t.Helper()
	dir := t.TempDir()
	ids := make([]int, n)
	for i := range ids {
		ids[i] = i
	}
	st, err := Create(dir, ids, chunk, size, 1<<30)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	return st, dir
}

func TestBasicWriteRead(t *testing.T) {
	st, _ := openTestArray(t, 4, 4096, 1<<20)
	defer st.Close()

	data := make([]byte, 1<<20)
	for i := range data {
		data[i] = byte(i * 7)
	}
	if _, err := st.WriteAt(data, 0); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	got := make([]byte, len(data))
	if _, err := st.ReadAt(got, 0); err != nil {
		t.Fatalf("ReadAt: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("读回数据与写入不一致")
	}
}

func TestSubrangeWrite(t *testing.T) {
	st, _ := openTestArray(t, 3, 1024, 8192)
	defer st.Close()

	base := make([]byte, 8192)
	for i := range base {
		base[i] = byte(i)
	}
	if _, err := st.WriteAt(base, 0); err != nil {
		t.Fatal(err)
	}
	patch := bytes.Repeat([]byte{0xAB}, 3000)
	if _, err := st.WriteAt(patch, 2500); err != nil {
		t.Fatal(err)
	}
	want := append([]byte(nil), base...)
	copy(want[2500:], patch)
	got := make([]byte, 8192)
	if _, err := st.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("子区间写后读回不一致")
	}
}

func TestParityRotation(t *testing.T) {
	l := Layout{N: 4, Disks: []int{0, 1, 2, 3}, ChunkSize: 1024}
	counts := map[int]int{}
	for s := int64(0); s < 16; s++ {
		counts[l.ParityLoc(s).DiskID]++
	}
	for id := 0; id < 4; id++ {
		if counts[id] != 4 {
			t.Fatalf("校验块分布不均:disk-%d 承担 %d 次,应为 4", id, counts[id])
		}
	}
}

func TestRebalanceExpand(t *testing.T) {
	st, dir := openTestArray(t, 4, 4096, 1<<18)
	defer st.Close()

	data := make([]byte, 1<<18)
	for i := range data {
		data[i] = byte(i*13 + 1)
	}
	if _, err := st.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}

	if err := st.Rebalance([]int{0, 1, 2, 3, 4}, 4096); err != nil {
		t.Fatalf("Rebalance: %v", err)
	}
	waitRebalance(t, st)

	if st.RebalanceActive() {
		t.Fatal("重排未结束")
	}
	if st.ActiveLayout().N != 5 {
		t.Fatalf("重排后盘数 = %d,应为 5", st.ActiveLayout().N)
	}
	got := make([]byte, len(data))
	if _, err := st.ReadAt(got, 0); err != nil {
		t.Fatalf("重排后读: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("扩盘后数据不一致")
	}
	rep, err := st.Scrub()
	if err != nil {
		t.Fatalf("Scrub: %v", err)
	}
	if len(rep.Errors) != 0 {
		t.Fatalf("巡检错误: %v", rep.Errors)
	}
	if rep.FramesRepaired != 0 {
		t.Fatalf("稳态巡检不应有修复,实际修复 %d 帧", rep.FramesRepaired)
	}
	// 备份应已清空
	if ents, _ := os.ReadDir(filepath.Join(dir, "backup")); len(ents) != 0 {
		t.Fatalf("重排结束后 backup 目录非空: %d 个文件", len(ents))
	}
	// 每个逻辑块搬运次数恰好 1
	moves := st.MoveCounts()
	numChunks := st.ActiveLayout().NumChunks(st.VolumeSize())
	if int64(len(moves)) != numChunks {
		t.Fatalf("搬运计数条目 %d != 逻辑块数 %d", len(moves), numChunks)
	}
	for c, n := range moves {
		if n != 1 {
			t.Fatalf("逻辑块 %d 搬运 %d 次,应为 1", c, n)
		}
	}
}

func TestRebalanceShrinkAndChunkResize(t *testing.T) {
	st, _ := openTestArray(t, 5, 4096, 1<<18)
	defer st.Close()

	data := make([]byte, 1<<18)
	for i := range data {
		data[i] = byte(i*29 + 3)
	}
	if _, err := st.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}
	// 减盘 5->4,同时改块大小 4096 -> 2048
	if err := st.Rebalance([]int{0, 1, 2, 3}, 2048); err != nil {
		t.Fatalf("Rebalance: %v", err)
	}
	waitRebalance(t, st)

	got := make([]byte, len(data))
	if _, err := st.ReadAt(got, 0); err != nil {
		t.Fatalf("重排后读: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("减盘+改块大小后数据不一致")
	}
	if rep, err := st.Scrub(); err != nil || len(rep.Errors) != 0 {
		t.Fatalf("Scrub: err=%v errors=%v", err, rep.Errors)
	}
}

func waitRebalance(t *testing.T, st *Store) {
	t.Helper()
	deadline := 30
	for st.RebalanceActive() {
		deadline--
		if deadline == 0 {
			t.Fatalf("重排超时,状态: %+v", st.SnapshotStatus().Rebalance)
		}
		waitMs(50)
	}
}

func TestKillAndRevive(t *testing.T) {
	st, _ := openTestArray(t, 4, 4096, 1<<18)
	defer st.Close()
	data := make([]byte, 1<<18)
	for i := range data {
		data[i] = byte(i ^ 0x5A)
	}
	if _, err := st.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}
	if err := st.KillDisk(2); err != nil {
		t.Fatal(err)
	}
	// 降级读:靠校验重建,数据仍正确
	got := make([]byte, len(data))
	if _, err := st.ReadAt(got, 0); err != nil {
		t.Fatalf("坏盘降级读失败: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("坏盘期间读回数据不一致")
	}
	rep, err := st.ReviveDisk(2)
	if err != nil {
		t.Fatalf("Revive: %v", err)
	}
	if len(rep.Errors) != 0 {
		t.Fatalf("恢复巡检错误: %v", rep.Errors)
	}
	if rep.FramesRepaired == 0 {
		t.Fatal("坏盘恢复后应有帧被重建修复")
	}
	got2 := make([]byte, len(data))
	if _, err := st.ReadAt(got2, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got2, data) {
		t.Fatal("恢复后数据不一致")
	}
}

func TestCorruptionRepair(t *testing.T) {
	st, _ := openTestArray(t, 3, 4096, 1<<16)
	defer st.Close()
	data := make([]byte, 1<<16)
	for i := range data {
		data[i] = byte(i + 99)
	}
	if _, err := st.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}
	rng := newTestRng(42)
	if _, err := st.InjectCorruption(rng); err != nil {
		t.Fatal(err)
	}
	rep, err := st.Scrub()
	if err != nil {
		t.Fatalf("Scrub: %v", err)
	}
	if rep.FramesRepaired == 0 {
		t.Fatal("损坏帧未被修复")
	}
	got := make([]byte, len(data))
	if _, err := st.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("修复后数据不一致")
	}
}

func TestRebalanceRestart(t *testing.T) {
	dir := t.TempDir()
	ids := []int{0, 1, 2, 3}
	st, err := Create(dir, ids, 4096, 1<<18, 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 1<<18)
	for i := range data {
		data[i] = byte(i*17 + 5)
	}
	if _, err := st.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}
	if err := st.Rebalance([]int{0, 1, 2, 3, 4}, 4096); err != nil {
		t.Fatal(err)
	}
	// 跑到一半直接 Close(模拟进程退出,已落盘的 journal 保留)
	snap := st.SnapshotStatus()
	for snap.Rebalance.Committed == 0 || snap.Rebalance.Committed >= snap.Rebalance.TotalStripes {
		waitMs(20)
		snap = st.SnapshotStatus()
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	// 重新打开:应自动续跑
	st2, err := Open(dir)
	if err != nil {
		t.Fatalf("Open 恢复: %v", err)
	}
	defer st2.Close()
	if !st2.SnapshotStatus().Rebalance.Active {
		t.Fatal("重启后重排未自动恢复")
	}
	waitRebalance(t, st2)
	got := make([]byte, len(data))
	if _, err := st2.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("重启续跑后数据不一致")
	}
	if rep, err := st2.Scrub(); err != nil || len(rep.Errors) != 0 {
		t.Fatalf("Scrub: err=%v errors=%v", err, rep.Errors)
	}
	// 重排恢复后每个位置仍只搬一次
	for c, n := range st2.MoveCounts() {
		if n != 1 {
			t.Fatalf("重启后逻辑块 %d 搬运 %d 次", c, n)
		}
	}
}

func TestFrontendIODuringRebalance(t *testing.T) {
	st, _ := openTestArray(t, 4, 8192, 1<<18)
	defer st.Close()
	ref := make([]byte, 1<<18)
	for i := range ref {
		ref[i] = byte(i * 3)
	}
	if _, err := st.WriteAt(ref, 0); err != nil {
		t.Fatal(err)
	}
	if err := st.Rebalance([]int{0, 1, 2, 3, 4}, 8192); err != nil {
		t.Fatal(err)
	}
	// 重排期间做随机写,同步更新内存参照
	rng := newTestRng(7)
	for st.RebalanceActive() {
		off := rng.Int63n(int64(len(ref)) - 100)
		ln := 1 + int(rng.Int63n(99))
		buf := make([]byte, ln)
		for i := range buf {
			buf[i] = byte(rng.Int63())
		}
		if _, err := st.WriteAt(buf, off); err != nil {
			t.Fatalf("重排中写 off=%d: %v", off, err)
		}
		copy(ref[off:], buf)
	}
	got := make([]byte, len(ref))
	if _, err := st.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, ref) {
		// 找第一个不一致位置辅助定位
		for i := range got {
			if got[i] != ref[i] {
				t.Fatalf("数据不一致,首处偏移 %d: got=%d want=%d", i, got[i], ref[i])
			}
		}
	}
}

func TestStatusShape(t *testing.T) {
	st, _ := openTestArray(t, 4, 4096, 1<<16)
	defer st.Close()
	snap := st.SnapshotStatus()
	if len(snap.Disks) != 4 {
		t.Fatalf("磁盘视图数 %d", len(snap.Disks))
	}
	if snap.VolumeSize != 1<<16 {
		t.Fatal("卷容量错误")
	}
	if err := st.Rebalance([]int{0, 1, 2, 3, 4}, 4096); err != nil {
		t.Fatal(err)
	}
	waitRebalance(t, st)
}

func TestStringer(t *testing.T) {
	l := Layout{Gen: 1, N: 3, ChunkSize: 1024, Disks: []int{0, 1, 2}}
	if s := l.String(); s == "" {
		t.Fatal("String 为空")
	}
	fmt.Println(l.String())
}

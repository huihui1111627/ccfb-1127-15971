package array

import (
	"bytes"
	"testing"
)

// 复现验收中暴露的组合场景:重排中途先"杀进程"(Close+Open 续跑),
// 重启后再坏盘+revive 巡检,要求重建不出现多块互锁,且最终数据与校验全对。
func TestRestartThenDiskKillDuringRebalance(t *testing.T) {
	dir := t.TempDir()
	st, err := Create(dir, []int{0, 1, 2, 3}, 8192, 1<<18, 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	ref := make([]byte, 1<<18)
	rng := newTestRng(555)
	if _, err := rng.Read(ref); err != nil {
		t.Fatal(err)
	}
	if _, err := st.WriteAt(ref, 0); err != nil {
		t.Fatal(err)
	}
	if err := st.Rebalance([]int{0, 1, 2, 3, 4}, 8192); err != nil {
		t.Fatal(err)
	}

	// 第一次:跑到约 1/3 处"杀进程"
	waitProgress(t, st, 0.3)
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st2, err := Open(dir)
	if err != nil {
		t.Fatalf("重启: %v", err)
	}
	defer st2.Close()
	if !st2.SnapshotStatus().Rebalance.Active {
		t.Fatal("重启后重排未恢复")
	}

	// 重启续跑一段后,依次对每块旧盘做 kill+revive,覆盖校验落在不同盘的情况
	for _, disk := range []int{0, 1, 2, 3} {
		if !st2.RebalanceActive() {
			break
		}
		waitMs(30)
		if err := st2.KillDisk(disk); err != nil {
			t.Fatalf("KillDisk(%d): %v", disk, err)
		}
		// 坏盘期间降级读必须正确
		probe := make([]byte, 16384)
		off := rng.Int63n(st2.VolumeSize() - int64(len(probe)))
		if _, err := st2.ReadAt(probe, off); err != nil {
			t.Fatalf("disk-%d 故障期间降级读失败: %v", disk, err)
		}
		if !bytes.Equal(probe, ref[off:off+16384]) {
			t.Fatalf("disk-%d 故障期间数据不符", disk)
		}
		rep, err := st2.ReviveDisk(disk)
		if err != nil {
			t.Fatalf("ReviveDisk(%d): %v", disk, err)
		}
		if len(rep.Errors) != 0 {
			t.Fatalf("disk-%d revive 巡检错误: %v", disk, rep.Errors)
		}
	}

	waitRebalance(t, st2)
	got := make([]byte, len(ref))
	if _, err := st2.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, ref) {
		for i := range got {
			if got[i] != ref[i] {
				t.Fatalf("数据不一致,首处偏移 %d: got=%d want=%d", i, got[i], ref[i])
			}
		}
	}
	rep, err := st2.Scrub()
	if err != nil {
		t.Fatalf("最终巡检: %v", err)
	}
	if len(rep.Errors) != 0 {
		t.Fatalf("最终巡检错误: %v", rep.Errors)
	}
}

// 重启 + 帧损坏注入 + 巡检修复,在重排中循环多次。
func TestRestartThenCorruptionDuringRebalance(t *testing.T) {
	dir := t.TempDir()
	st, err := Create(dir, []int{0, 1, 2, 3}, 8192, 1<<18, 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	ref := make([]byte, 1<<18)
	rng := newTestRng(999)
	if _, err := rng.Read(ref); err != nil {
		t.Fatal(err)
	}
	if _, err := st.WriteAt(ref, 0); err != nil {
		t.Fatal(err)
	}
	if err := st.Rebalance([]int{0, 1, 2, 3, 4}, 8192); err != nil {
		t.Fatal(err)
	}
	waitProgress(t, st, 0.25)
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()

	injections := 0
	for st2.RebalanceActive() && injections < 5 {
		waitMs(40)
		if _, err := st2.InjectCorruption(rng); err != nil {
			continue
		}
		injections++
		rep, err := st2.Scrub()
		if err != nil {
			t.Fatalf("损坏修复巡检: %v", err)
		}
		if len(rep.Errors) != 0 {
			t.Fatalf("巡检错误: %v", rep.Errors)
		}
		if rep.FramesRepaired == 0 {
			t.Fatal("注入损坏后没有帧被修复")
		}
	}
	waitRebalance(t, st2)
	got := make([]byte, len(ref))
	if _, err := st2.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, ref) {
		t.Fatal("重启+损坏修复后数据不一致")
	}
	if rep, err := st2.Scrub(); err != nil || len(rep.Errors) != 0 {
		t.Fatalf("最终巡检: err=%v errors=%v", err, rep.Errors)
	}
}

func waitProgress(t *testing.T, st *Store, target float64) {
	t.Helper()
	for i := 0; i < 500; i++ {
		if st.SnapshotStatus().Rebalance.Progress >= target {
			return
		}
		waitMs(10)
	}
	t.Fatalf("重排未在预期时间内达到进度 %f", target)
}

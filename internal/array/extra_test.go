package array

import (
	"bytes"
	"testing"
)

// 校验块必须轮流落在各块盘上,不能集中在一块盘(要求 7)。
func TestParityOnEveryDiskOnDisk(t *testing.T) {
	st, _ := openTestArray(t, 4, 4096, 1<<18)
	defer st.Close()
	data := make([]byte, 1<<18)
	for i := range data {
		data[i] = byte(i + 1)
	}
	if _, err := st.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}
	l := st.ActiveLayout()
	nStripes := l.NumStripes(st.VolumeSize())
	parityDisks := map[int]bool{}
	for stripeID := int64(0); stripeID < nStripes; stripeID++ {
		loc := l.ParityLoc(stripeID)
		h, _, err := readFrame(slotPath(st2root(st), loc.DiskID, int(stripeID)))
		_ = h
		if err != nil {
			t.Fatalf("读校验帧 stripe=%d: %v", stripeID, err)
		}
		if h.role != RoleParity || h.gen != int64(l.Gen) {
			t.Fatalf("stripe=%d 校验帧角色/代数错误: %+v", stripeID, h)
		}
		parityDisks[loc.DiskID] = true
	}
	if len(parityDisks) != l.N {
		t.Fatalf("校验只落在 %v,未覆盖全部 %d 块盘", parityDisks, l.N)
	}
}

// 辅助:测试里拿 root(通过闭包不优雅,这里直接用 store 的 root 字段)。
func st2root(s *Store) string { return s.root }

// 只改条带块大小,盘数不变(要求 3 的独立场景)。
func TestChunkResizeOnly(t *testing.T) {
	st, _ := openTestArray(t, 4, 8192, 1<<18)
	defer st.Close()
	data := make([]byte, 1<<18)
	for i := range data {
		data[i] = byte(i*5 + 2)
	}
	if _, err := st.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}
	if err := st.Rebalance([]int{0, 1, 2, 3}, 2048); err != nil {
		t.Fatal(err)
	}
	waitRebalance(t, st)
	if st.ActiveLayout().ChunkSize != 2048 {
		t.Fatalf("块大小未变更: %d", st.ActiveLayout().ChunkSize)
	}
	got := make([]byte, len(data))
	if _, err := st.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("仅改块大小后数据不一致")
	}
	if rep, err := st.Scrub(); err != nil || len(rep.Errors) != 0 {
		t.Fatalf("Scrub: err=%v errors=%v", err, rep.Errors)
	}
}

// 重排进行中坏盘、前台读写、再恢复,数据必须一致(要求 1/2/4/6 的综合场景)。
func TestDiskFailureDuringRebalance(t *testing.T) {
	st, _ := openTestArray(t, 4, 8192, 1<<18)
	defer st.Close()
	ref := make([]byte, 1<<18)
	for i := range ref {
		ref[i] = byte(i*11 + 4)
	}
	if _, err := st.WriteAt(ref, 0); err != nil {
		t.Fatal(err)
	}
	if err := st.Rebalance([]int{0, 1, 2, 3, 4}, 8192); err != nil {
		t.Fatal(err)
	}
	rng := newTestRng(123)
	killed := false
	for st.RebalanceActive() {
		snap := st.SnapshotStatus().Rebalance
		// 在重排中段制造一次坏盘
		if !killed && snap.Progress > 0.3 {
			if err := st.KillDisk(1); err != nil {
				t.Fatalf("KillDisk: %v", err)
			}
			killed = true
			// 降级读仍要正确
			probe := make([]byte, 4096)
			off := rng.Int63n(st.VolumeSize() - int64(len(probe)))
			if _, err := st.ReadAt(probe, off); err != nil {
				t.Fatalf("坏盘降级读失败: %v", err)
			}
			if !bytes.Equal(probe, ref[off:off+4096]) {
				t.Fatal("坏盘期间读回数据与参照不符")
			}
			// 恢复盘并巡检,重排应自动续跑
			if _, err := st.ReviveDisk(1); err != nil {
				t.Fatalf("ReviveDisk: %v", err)
			}
		}
		waitMs(10)
	}
	if !killed {
		t.Fatal("测试未能在重排期间触发坏盘(重排可能过快)")
	}
	got := make([]byte, len(ref))
	if _, err := st.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, ref) {
		t.Fatal("重排+坏盘+恢复后数据不一致")
	}
	if rep, err := st.Scrub(); err != nil || len(rep.Errors) != 0 {
		t.Fatalf("最终 Scrub: err=%v errors=%v", err, rep.Errors)
	}
}

// 连续两次重排(4->5->6),每次后数据与校验都正确,移动计数每次重置。
func TestSequentialRebalances(t *testing.T) {
	st, _ := openTestArray(t, 4, 4096, 1<<17)
	defer st.Close()
	ref := make([]byte, 1<<17)
	for i := range ref {
		ref[i] = byte(i*19 + 8)
	}
	if _, err := st.WriteAt(ref, 0); err != nil {
		t.Fatal(err)
	}
	for _, target := range [][]int{{0, 1, 2, 3, 4}, {0, 1, 2, 3, 4, 5}} {
		if err := st.Rebalance(target, 4096); err != nil {
			t.Fatal(err)
		}
		waitRebalance(t, st)
		got := make([]byte, len(ref))
		if _, err := st.ReadAt(got, 0); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, ref) {
			t.Fatalf("重排到 %v 后数据不一致", target)
		}
		if rep, err := st.Scrub(); err != nil || len(rep.Errors) != 0 {
			t.Fatalf("Scrub: err=%v errors=%v", err, rep.Errors)
		}
		for c, n := range st.MoveCounts() {
			if n != 1 {
				t.Fatalf("逻辑块 %d 在本次重排中搬运 %d 次", c, n)
			}
		}
	}
	if st.ActiveLayout().N != 6 {
		t.Fatalf("最终盘数 %d,应为 6", st.ActiveLayout().N)
	}
}

// 重排中断在 backed 之后、commit 之前(最难的断电点),重启后未完成条带重做且不重复搬运。
func TestRestartAfterBackedBeforeCommit(t *testing.T) {
	dir := t.TempDir()
	st, err := Create(dir, []int{0, 1, 2, 3}, 4096, 1<<18, 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 1<<18)
	for i := range data {
		data[i] = byte(i*23 + 6)
	}
	if _, err := st.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}

	// 钩子:第 2 个条带 backed 落盘后、新帧写入前阻塞,模拟进程卡死在该断电点;
	// 信号 arrived 通知测试"已确实停在 backed",Close 关闭 stopCh 后钩子放行,
	// worker 以崩溃错误退出,journal 原样保留。
	const crashStripe = int64(2)
	arrived := make(chan struct{})
	releaseHook := make(chan struct{})
	st.testHookAfterBacked = func(stripe int64) error {
		if stripe != crashStripe {
			return nil
		}
		close(arrived)
		<-releaseHook // 测试释放前一直阻塞,精确停在 backed 之后
		return errInjectedCrash
	}
	if err := st.Rebalance([]int{0, 1, 2, 3, 4}, 4096); err != nil {
		t.Fatal(err)
	}
	<-arrived // 不触碰 store 锁,避免与持锁运行的钩子死锁
	// 此刻 worker 确定停在 stripe=2 的 backed 之后、新帧之前
	if phase := journalLastUncommittedPhase(dir); phase != "backed" {
		t.Fatalf("journal 未完成阶段 = %q,应为 backed", phase)
	}
	// 模拟进程被 kill:让钩子返回崩溃错误,worker 立即退出
	close(releaseHook)
	waitWorkerDone(t, st)
	st.testHookAfterBacked = nil // 重开后的恢复运行不再注入崩溃
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	st2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	if st2.SnapshotStatus().Rebalance.RecoveredPhase != "backed" {
		t.Fatalf("恢复阶段 = %q,应为 backed", st2.SnapshotStatus().Rebalance.RecoveredPhase)
	}
	if st2.SnapshotStatus().Rebalance.Committed != crashStripe {
		t.Fatalf("恢复游标 = %d,应为 %d", st2.SnapshotStatus().Rebalance.Committed, crashStripe)
	}
	waitRebalance(t, st2)
	got := make([]byte, len(data))
	if _, err := st2.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("backed 后断电重启,数据不一致")
	}
	for c, n := range st2.MoveCounts() {
		if n != 1 {
			t.Fatalf("断电重做后逻辑块 %d 搬运 %d 次", c, n)
		}
	}
	if rep, err := st2.Scrub(); err != nil || len(rep.Errors) != 0 {
		t.Fatalf("Scrub: err=%v errors=%v", err, rep.Errors)
	}
}

// 崩溃错误由包内 errInjectedCrash 提供,这里不再重复定义。

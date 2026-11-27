// Command accept 运行端到端验收:固定种子写入、随机杀进程/坏盘、
// 并发前台读写、内存参照逐块比对、结束巡检、输出耗时与延迟统计。
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"striperaid/internal/harness"
)

func main() {
	fs := flag.NewFlagSet("accept", flag.ExitOnError)
	binary := fs.String("binary", "", "striperaid 可执行文件路径(默认用 go run 构建产物)")
	root := fs.String("root", "accept-data", "阵列数据目录(会被清空重建)")
	addr := fs.String("addr", "127.0.0.1:18080", "子进程监听地址")
	seed := fs.Int64("seed", 20261128, "固定随机种子")
	disksStr := fs.String("disks", "0,1,2,3", "初始盘 ID")
	chunkStr := fs.String("chunk", "256KiB", "初始条带块大小")
	sizeStr := fs.String("size", "256MiB", "卷容量(验收演示默认;正式验收可调到数 GiB)")
	capStr := fs.String("disk-cap", "2GiB", "单盘模拟容量")
	targetDisksStr := fs.String("target-disks", "", "重排目标盘(默认加一块盘)")
	targetChunkStr := fs.String("target-chunk", "", "重排目标块大小(默认不变;可同时改盘数和块大小)")
	workers := fs.Int("workers", 4, "前台并发读写线程数")
	ioMax := fs.Int("io-max", 4096, "单次前台 IO 最大字节")
	killEvery := fs.Int64("kill-every", 8, "每推进多少条带 SIGKILL 一次(0=不杀)")
	maxKills := fs.Int("max-kills", 6, "杀进程次数上限")
	killDiskMod := fs.Int("kill-disk-mod", 3, "第 N 次杀进程时顺带坏盘并恢复(0=关闭)")
	corruptMod := fs.Int("corrupt-mod", 2, "第 N 次杀进程时注入帧损坏并巡检(0=关闭)")
	pollMs := fs.Int("poll-ms", 100, "故障轮询间隔毫秒")
	reportPath := fs.String("report", "accept-report.json", "报告输出 JSON 路径")
	_ = fs.Parse(os.Args[1:])

	if err := os.RemoveAll(*root); err != nil {
		fatal(err)
	}
	if err := os.MkdirAll(*root, 0o755); err != nil {
		fatal(err)
	}
	bin := *binary
	if bin == "" {
		bin = buildBinary()
	}

	disks := mustParseDisks(*disksStr)
	cfg := harness.Config{
		Binary:       bin,
		Root:         *root,
		Addr:         *addr,
		Seed:         *seed,
		Disks:        disks,
		ChunkSize:    mustParseSize(*chunkStr),
		VolumeSize:   mustParseSize(*sizeStr),
		DiskCap:      mustParseSize(*capStr),
		Workers:      *workers,
		IOMaxBytes:   *ioMax,
		KillEvery:    *killEvery,
		MaxKills:     *maxKills,
		KillDiskMod:  *killDiskMod,
		CorruptMod:   *corruptMod,
		PollInterval: time.Duration(*pollMs) * time.Millisecond,
	}
	if *targetDisksStr != "" {
		cfg.TargetDisks = mustParseDisks(*targetDisksStr)
	}
	if *targetChunkStr != "" {
		cfg.TargetChunk = mustParseSize(*targetChunkStr)
	}

	fmt.Printf("验收开始:seed=%d size=%s 盘=%d 块=%s 杀进程间隔=%d 条带\n",
		*seed, *sizeStr, len(disks), *chunkStr, *killEvery)
	runner := harness.New(cfg)
	rep, err := runner.Run()

	// 无论成败都落报告
	raw, _ := json.MarshalIndent(rep, "", "  ")
	if werr := os.WriteFile(*reportPath, raw, 0o644); werr != nil {
		fmt.Fprintln(os.Stderr, "写报告失败:", werr)
	}
	printSummary(rep)
	if err != nil {
		fmt.Fprintln(os.Stderr, "\n验收结论: 失败 —", err)
		os.Exit(1)
	}
	fmt.Println("\n验收结论: 全部通过 ✔")
}

func buildBinary() string {
	// 由调用方预先 go build;这里给默认相对路径
	path := "./bin/striperaid"
	if _, err := os.Stat(path); err != nil {
		fatal(fmt.Errorf("找不到 %s,请先执行: go build -o %s ./cmd/striperaid", path, path))
	}
	return path
}

func printSummary(r *harness.Report) {
	if r == nil {
		return
	}
	fmt.Println("\n========== 验收报告摘要 ==========")
	fmt.Printf("种子:                 %d\n", r.Seed)
	fmt.Printf("填充数据量:           %d 字节\n", r.BytesFilled)
	fmt.Printf("前台读/写次数:        %d / %d\n", r.FrontendReads, r.FrontendWrites)
	fmt.Printf("重启窗口重试次数:     %d(杀进程期间的预期连接失败,已重试)\n", r.RestartRetries)
	fmt.Printf("真实 IO 错误:         %d(重启窗口之外的失败)\n", r.IOErrors)
	fmt.Printf("数据不一致块数:       %d\n", r.Mismatches)
	fmt.Printf("SIGKILL 次数:         %d\n", r.ProcessKills)
	fmt.Printf("坏盘并恢复次数:       %d\n", r.DiskKills)
	fmt.Printf("帧损坏注入次数:       %d\n", r.Corruptions)
	fmt.Printf("重排总耗时:           %.2f 秒\n", float64(r.RebalanceMillis)/1000)
	fmt.Printf("巡检条带/修复帧:      %d / %d,巡检错误 %d\n",
		r.Scrub.StripesChecked, r.Scrub.FramesRepaired, len(r.Scrub.Errors))
	lat := r.FinalLatency.Latency
	fmt.Println("前台延迟(重排结束后窗口):")
	fmt.Printf("  读 P50/P95/P99 = %.3f / %.3f / %.3f ms\n", lat.ReadP50Ms, lat.ReadP95Ms, lat.ReadP99Ms)
	fmt.Printf("  写 P50/P95/P99 = %.3f / %.3f / %.3f ms\n", lat.WriteP50Ms, lat.WriteP95Ms, lat.WriteP99Ms)
	if len(r.PhaseLog) > 0 {
		fmt.Println("故障时间线:")
		for _, p := range r.PhaseLog {
			fmt.Println("  " + p)
		}
	}
}

func mustParseDisks(s string) []int {
	var out []int
	for _, p := range strings.Split(s, ",") {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		var n int
		if _, err := fmt.Sscanf(p, "%d", &n); err != nil {
			fatal(err)
		}
		out = append(out, n)
	}
	return out
}

func mustParseSize(s string) int64 {
	s = strings.TrimSpace(s)
	mult := int64(1)
	switch {
	case strings.HasSuffix(s, "GiB"):
		mult, s = 1<<30, s[:len(s)-3]
	case strings.HasSuffix(s, "MiB"):
		mult, s = 1<<20, s[:len(s)-3]
	case strings.HasSuffix(s, "KiB"):
		mult, s = 1<<10, s[:len(s)-3]
	}
	var n int64
	if _, err := fmt.Sscanf(strings.TrimSpace(s), "%d", &n); err != nil {
		fatal(err)
	}
	return n * mult
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "错误:", err)
	os.Exit(1)
}

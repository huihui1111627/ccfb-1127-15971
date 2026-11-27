// Package harness 通过子进程 + HTTP 驱动阵列,执行完整验收:
// 固定种子写入、重排各阶段随机 SIGKILL 杀进程/坏盘/帧损坏、
// 并发前台随机读写、逐块对照内存参照、结束巡检、统计耗时与延迟。
package harness

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// Config 验收参数。
type Config struct {
	Binary       string // striperaid 可执行文件路径
	Root         string // 阵列数据目录
	Addr         string // 子进程监听地址,如 127.0.0.1:18080
	Seed         int64
	Disks        []int
	ChunkSize    int64
	VolumeSize   int64
	DiskCap      int64
	TargetDisks  []int
	TargetChunk  int64
	Workers      int   // 前台并发线程数
	IOMaxBytes   int   // 单次前台 IO 最大字节
	KillEvery    int64 // 每推进多少条带杀一次进程(0=不杀)
	MaxKills     int   // 杀进程次数上限
	KillDiskMod  int   // 第 N 次 kill 时顺带坏盘并恢复(0=不做)
	CorruptMod   int   // 第 N 次 kill 时注入帧损坏并巡检(0=不做)
	PollInterval time.Duration
}

// Status 对应服务端 /api/status 的子集(仅验收需要的字段)。
type Status struct {
	Rebalance struct {
		Active         bool    `json:"active"`
		Committed      int64   `json:"committed_stripes"`
		TotalStripes   int64   `json:"total_stripes"`
		Progress       float64 `json:"progress"`
		SpeedBps       float64 `json:"speed_bps"`
		ETASeconds     float64 `json:"eta_seconds"`
		ElapsedSeconds int64   `json:"elapsed_seconds"`
	} `json:"rebalance"`
	Latency struct {
		ReadCount  int64   `json:"read_count"`
		WriteCount int64   `json:"write_count"`
		ReadP50Ms  float64 `json:"read_p50_ms"`
		ReadP95Ms  float64 `json:"read_p95_ms"`
		ReadP99Ms  float64 `json:"read_p99_ms"`
		WriteP50Ms float64 `json:"write_p50_ms"`
		WriteP95Ms float64 `json:"write_p95_ms"`
		WriteP99Ms float64 `json:"write_p99_ms"`
	} `json:"latency"`
}

// Report 验收结果。
type Report struct {
	Seed            int64       `json:"seed"`
	VolumeSize      int64       `json:"volume_size"`
	BytesFilled     int64       `json:"bytes_filled"`
	FrontendReads   int64       `json:"frontend_reads"`
	FrontendWrites  int64       `json:"frontend_writes"`
	IOErrors        int64       `json:"io_errors"`
	RestartRetries  int64       `json:"restart_window_retries"`
	Mismatches      int64       `json:"mismatches"`
	ProcessKills    int         `json:"process_kills"`
	DiskKills       int         `json:"disk_kills"`
	Corruptions     int         `json:"corruptions"`
	RebalanceMillis int64       `json:"rebalance_millis"`
	Scrub           ScrubReport `json:"scrub"`
	PhaseLog        []string    `json:"phase_log"`
	FinalLatency    Status      `json:"final_status"`
}

type ScrubReport struct {
	StripesChecked int      `json:"stripes_checked"`
	FramesRepaired int      `json:"frames_repaired"`
	Errors         []string `json:"errors"`
}

// Runner 单次验收。
type Runner struct {
	cfg  Config
	rng  *rand.Rand
	ref  []byte
	cli  *http.Client
	cmd  *exec.Cmd
	rep  Report
	mu   sync.Mutex // 保护 ref 与进程重启期间的 worker
	stop atomic.Bool
	// restarting 表示正处于杀进程-重启窗口,此期间的连接失败是预期行为而非 IO 错误
	restarting atomic.Bool
}

func New(cfg Config) *Runner {
	return &Runner{
		cfg: cfg,
		rng: rand.New(rand.NewSource(cfg.Seed)),
		ref: make([]byte, cfg.VolumeSize),
		cli: &http.Client{Timeout: 30 * time.Second},
	}
}

func (r *Runner) baseURL() string { return "http://" + r.cfg.Addr }

// Run 完整验收流程。
func (r *Runner) Run() (*Report, error) {
	r.rep.Seed = r.cfg.Seed
	if err := r.createArray(); err != nil {
		return nil, err
	}
	if err := r.startServer(); err != nil {
		return nil, err
	}
	defer r.stopServer()

	if err := r.fillAndVerify("初始填充"); err != nil {
		return &r.rep, err
	}

	// 前台随机读写 worker
	var wg sync.WaitGroup
	for i := 0; i < r.cfg.Workers; i++ {
		wg.Add(1)
		go r.frontendWorker(i, &wg)
	}

	// 发起重排
	target := r.cfg.TargetDisks
	if len(target) == 0 {
		target = append(append([]int(nil), r.cfg.Disks...), maxDisk(r.cfg.Disks)+1)
	}
	chunk := r.cfg.TargetChunk
	if chunk == 0 {
		chunk = r.cfg.ChunkSize
	}
	t0 := time.Now()
	if err := r.postJSON("/api/rebalance", map[string]any{
		"disks": target, "chunk_size": chunk,
	}); err != nil {
		r.stop.Store(true)
		wg.Wait()
		return nil, fmt.Errorf("发起重排: %w", err)
	}

	// 故障注入循环(杀进程/坏盘/损坏)
	if err := r.faultLoop(); err != nil {
		r.stop.Store(true)
		wg.Wait()
		return &r.rep, err
	}
	r.rep.RebalanceMillis = time.Since(t0).Milliseconds()

	r.stop.Store(true)
	wg.Wait()

	// 全量逐块对照
	if err := r.fillVerifyOnly("重排结束全量校验"); err != nil {
		return &r.rep, err
	}
	// 巡检
	if err := r.scrubAndRecord(); err != nil {
		return &r.rep, err
	}
	st, err := r.status()
	if err != nil {
		return &r.rep, err
	}
	r.rep.FinalLatency = *st
	// 正确性判据只看:逐块数据一致性 + 巡检校验。重启窗口重试不计入失败。
	if r.rep.Mismatches != 0 || r.rep.IOErrors != 0 || len(r.rep.Scrub.Errors) != 0 {
		return &r.rep, fmt.Errorf("验收失败: mismatches=%d ioErrors=%d scrubErrors=%v",
			r.rep.Mismatches, r.rep.IOErrors, r.rep.Scrub.Errors)
	}
	return &r.rep, nil
}

// createArray 用 CLI 建阵列(独立短进程)。
func (r *Runner) createArray() error {
	args := []string{
		"create", "--root", r.cfg.Root,
		"--disks", joinInts(r.cfg.Disks, ","),
		"--chunk", formatSize(r.cfg.ChunkSize),
		"--size", formatSize(r.cfg.VolumeSize),
		"--disk-cap", formatSize(r.cfg.DiskCap),
	}
	cmd := exec.Command(r.cfg.Binary, args...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

// startServer 拉起 serve 子进程并等待端口就绪。
func (r *Runner) startServer() error {
	// 若配置端口被占,自动改用内核分配的空闲端口,避免与无关服务冲突
	addr := r.cfg.Addr
	if !portFree(addr) {
		free, err := freePort()
		if err != nil {
			return err
		}
		addr = free
		r.cfg.Addr = free
	}
	cmd := exec.Command(r.cfg.Binary, "serve", "--root", r.cfg.Root, "--addr", addr)
	var stderr bytes.Buffer
	cmd.Stdout = os.Stdout
	cmd.Stderr = &stderr
	// 独立进程组,便于 SIGKILL 时整组回收,避免遗留孤儿占端口
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		return err
	}
	r.cmd = cmd
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		// 子进程提前退出(如绑定失败)→ 立即返回其错误,不再空等
		if !processAlive(cmd.Process) {
			return fmt.Errorf("serve 子进程提前退出: %s", strings.TrimSpace(stderr.String()))
		}
		if _, err := r.status(); err == nil {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("子进程在 %s 上 15 秒内未就绪;stderr=%s", addr, stderr.String())
}

func processAlive(p *os.Process) bool {
	if p == nil {
		return false
	}
	err := p.Signal(syscall.Signal(0))
	return err == nil
}

func portFree(addr string) bool {
	conn, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
	if err != nil {
		return true // 连不上视为空闲
	}
	_ = conn.Close()
	return false
}

func freePort() (string, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer l.Close()
	return l.Addr().String(), nil
}

func (r *Runner) stopServer() {
	if r.cmd != nil && r.cmd.Process != nil {
		pid := r.cmd.Process.Pid
		_ = syscall.Kill(-pid, syscall.SIGTERM)
		done := make(chan struct{})
		go func() { _ = r.cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			_ = syscall.Kill(-pid, syscall.SIGKILL)
		}
	}
}

// killServer SIGKILL 杀掉子进程组(模拟断电/杀进程),再重新拉起。
func (r *Runner) killServer() error {
	if r.cmd == nil || r.cmd.Process == nil {
		return fmt.Errorf("子进程不存在")
	}
	r.restarting.Store(true)
	defer r.restarting.Store(false)
	pid := r.cmd.Process.Pid
	// 负 pid 表示杀整个进程组
	if err := syscall.Kill(-pid, syscall.SIGKILL); err != nil {
		_ = r.cmd.Process.Kill()
	}
	_, _ = r.cmd.Process.Wait()
	r.logPhase(fmt.Sprintf("SIGKILL pgid=%d", pid))
	r.cmd = nil
	time.Sleep(200 * time.Millisecond) // 确保端口释放
	return r.startServer()
}

// fillAndVerify 固定种子写满整卷并立即全量校验。
func (r *Runner) fillAndVerify(stage string) error {
	const batch = 1 << 20
	buf := make([]byte, batch)
	for off := int64(0); off < r.cfg.VolumeSize; off += batch {
		n := int(min64(batch, r.cfg.VolumeSize-off))
		if _, err := r.rng.Read(buf[:n]); err != nil {
			return err
		}
		if err := r.writeIO(buf[:n], off); err != nil {
			return fmt.Errorf("%s 写 off=%d: %w", stage, off, err)
		}
		copy(r.ref[off:off+int64(n)], buf[:n])
		atomic.AddInt64(&r.rep.BytesFilled, int64(n))
	}
	return r.fillVerifyOnly(stage)
}

// fillVerifyOnly 全卷读回与内存参照逐字节比对。
func (r *Runner) fillVerifyOnly(stage string) error {
	const batch = 1 << 20
	got := make([]byte, batch)
	for off := int64(0); off < r.cfg.VolumeSize; off += batch {
		n := int(min64(batch, r.cfg.VolumeSize-off))
		if err := r.readIO(got[:n], off); err != nil {
			return fmt.Errorf("%s 读 off=%d: %w", stage, off, err)
		}
		for i := 0; i < n; i++ {
			if got[i] != r.ref[off+int64(i)] {
				atomic.AddInt64(&r.rep.Mismatches, 1)
				return fmt.Errorf("%s 不一致,首处偏移 %d: got=%d want=%d",
					stage, off+int64(i), got[i], r.ref[off+int64(i)])
			}
		}
	}
	return nil
}

// frontendWorker 前台并发随机读写;进程重启期间的请求失败按可容忍 IO 错误计数后重试。
func (r *Runner) frontendWorker(id int, wg *sync.WaitGroup) {
	defer wg.Done()
	wRng := rand.New(rand.NewSource(r.cfg.Seed + int64(id*1009) + 77))
	for !r.stop.Load() {
		ln := 1 + wRng.Intn(r.cfg.IOMaxBytes)
		off := wRng.Int63n(r.cfg.VolumeSize - int64(ln))
		if wRng.Intn(2) == 0 {
			buf := make([]byte, ln)
			if _, err := wRng.Read(buf); err != nil {
				continue
			}
			err := r.writeIO(buf, off)
			if err != nil {
				if r.stop.Load() {
					return
				}
				if r.restarting.Load() {
					atomic.AddInt64(&r.rep.RestartRetries, 1)
				} else {
					atomic.AddInt64(&r.rep.IOErrors, 1)
				}
				time.Sleep(50 * time.Millisecond)
				continue
			}
			r.mu.Lock()
			copy(r.ref[off:off+int64(ln)], buf)
			r.mu.Unlock()
			atomic.AddInt64(&r.rep.FrontendWrites, 1)
		} else {
			tmp := make([]byte, ln)
			err := r.readIO(tmp, off)
			if err != nil {
				if r.stop.Load() {
					return
				}
				if r.restarting.Load() {
					atomic.AddInt64(&r.rep.RestartRetries, 1)
				} else {
					atomic.AddInt64(&r.rep.IOErrors, 1)
				}
				time.Sleep(50 * time.Millisecond)
				continue
			}
			r.mu.Lock()
			want := append([]byte(nil), r.ref[off:off+int64(ln)]...)
			r.mu.Unlock()
			for i := range tmp {
				if tmp[i] != want[i] {
					atomic.AddInt64(&r.rep.Mismatches, 1)
					break
				}
			}
			atomic.AddInt64(&r.rep.FrontendReads, 1)
		}
	}
}

// faultLoop 重排期间按条带推进节奏杀进程,并在指定批次制造坏盘/帧损坏。
func (r *Runner) faultLoop() error {
	if r.cfg.KillEvery == 0 {
		// 不杀进程,只等重排结束
		for {
			st, err := r.status()
			if err != nil {
				return err
			}
			if !st.Rebalance.Active {
				return nil
			}
			time.Sleep(r.cfg.PollInterval)
		}
	}
	var lastCommit int64
	kills := 0
	for {
		st, err := r.status()
		if err != nil {
			return err
		}
		if !st.Rebalance.Active {
			return nil
		}
		if st.Rebalance.Committed-lastCommit >= r.cfg.KillEvery && kills < r.cfg.MaxKills {
			lastCommit = st.Rebalance.Committed
			kills++
			r.rep.ProcessKills = kills
			doDiskKill := r.cfg.KillDiskMod > 0 && kills%r.cfg.KillDiskMod == 0
			doCorrupt := r.cfg.CorruptMod > 0 && kills%r.cfg.CorruptMod == 0

			// 真实杀进程并重启,journal 负责续跑
			if err := r.killServer(); err != nil {
				return fmt.Errorf("第 %d 次杀进程失败: %w", kills, err)
			}
			r.logPhase(fmt.Sprintf("第 %d 次重启完成,stripe=%d", kills, st.Rebalance.Committed))

			if doDiskKill {
				disk := r.cfg.Disks[kills%len(r.cfg.Disks)]
				if err := r.postJSON("/api/disk/kill", map[string]int{"disk": disk}); err != nil {
					r.logPhase("坏盘请求失败: " + err.Error())
				} else {
					r.rep.DiskKills++
					r.logPhase(fmt.Sprintf("disk-%d 故障,执行 revive 巡检", disk))
					var rep ScrubReport
					if err := r.postJSONInto("/api/disk/revive", map[string]int{"disk": disk}, &rep); err != nil {
						r.logPhase("revive 失败: " + err.Error())
					}
				}
			}
			if doCorrupt {
				var out map[string]string
				if err := r.postJSONInto("/api/fault/corrupt", map[string]any{}, &out); err != nil {
					r.logPhase("注入损坏失败: " + err.Error())
				} else {
					r.rep.Corruptions++
					r.logPhase("注入损坏: " + out["corrupted"])
					var rep ScrubReport
					if err := r.postJSONInto("/api/scrub", map[string]any{}, &rep); err != nil {
						r.logPhase("损坏巡检失败: " + err.Error())
					}
				}
			}
		}
		time.Sleep(r.cfg.PollInterval)
	}
}

func (r *Runner) scrubAndRecord() error {
	var rep ScrubReport
	if err := r.postJSONInto("/api/scrub", map[string]any{}, &rep); err != nil {
		return err
	}
	r.rep.Scrub = rep
	return nil
}

// ---- HTTP 基础封装 ----

func (r *Runner) status() (*Status, error) {
	resp, err := r.cli.Get(r.baseURL() + "/api/status")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("status %d: %s", resp.StatusCode, b)
	}
	var st Status
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return nil, err
	}
	return &st, nil
}

func (r *Runner) readIO(p []byte, off int64) error {
	url := fmt.Sprintf("%s/api/io?offset=%d&length=%d", r.baseURL(), off, len(p))
	resp, err := r.cli.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("read status %d: %s", resp.StatusCode, b)
	}
	_, err = io.ReadFull(resp.Body, p)
	return err
}

func (r *Runner) writeIO(p []byte, off int64) error {
	url := fmt.Sprintf("%s/api/io?offset=%d", r.baseURL(), off)
	resp, err := r.cli.Post(url, "application/octet-stream", bytes.NewReader(p))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("write status %d: %s", resp.StatusCode, b)
	}
	return nil
}

func (r *Runner) postJSON(path string, body any) error {
	return r.postJSONInto(path, body, nil)
}

func (r *Runner) postJSONInto(path string, body any, out any) error {
	raw, _ := json.Marshal(body)
	resp, err := r.cli.Post(r.baseURL()+path, "application/json", bytes.NewReader(raw))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("POST %s status %d: %s", path, resp.StatusCode, b)
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}

func (r *Runner) logPhase(msg string) {
	r.rep.PhaseLog = append(r.rep.PhaseLog,
		time.Now().Format("15:04:05.000")+" "+msg)
}

func min64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

func maxDisk(ids []int) int {
	m := ids[0]
	for _, id := range ids {
		if id > m {
			m = id
		}
	}
	return m
}

func joinInts(ids []int, sep string) string {
	s := ""
	for i, id := range ids {
		if i > 0 {
			s += sep
		}
		s += fmt.Sprintf("%d", id)
	}
	return s
}

func formatSize(n int64) string {
	switch {
	case n >= 1<<30:
		return fmt.Sprintf("%dGiB", n>>30)
	case n >= 1<<20:
		return fmt.Sprintf("%dMiB", n>>20)
	case n >= 1<<10:
		return fmt.Sprintf("%dKiB", n>>10)
	default:
		return fmt.Sprintf("%dB", n)
	}
}

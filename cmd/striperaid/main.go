// Command striperaid 启动/管理一个用本地文件模拟磁盘的在线条带化单校验阵列。
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"striperaid/internal/array"
	"striperaid/internal/server"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	cmd := os.Args[1]
	fs := flag.NewFlagSet(cmd, flag.ExitOnError)
	switch cmd {
	case "serve":
		cmdServe(fs, os.Args[2:])
	case "create":
		cmdCreate(fs, os.Args[2:])
	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `striperaid — 在线条带化单校验存储(本地文件模拟磁盘)

用法:
  striperaid create --root <目录> --disks 0,1,2,3 --chunk 1MiB --size 512MiB --disk-cap 1GiB
  striperaid serve  --root <目录> --addr :8080

网页打开 http://127.0.0.1:8080/ 即可看重排进度。
HTTP API:
  GET  /api/status                 阵列与重排状态
  GET  /api/moves                  每个逻辑位置的搬运次数
  GET  /api/io?offset=&length=     前台读
  POST /api/io?offset=             前台写(请求体为数据)
  POST /api/rebalance              {"disks":[...],"chunk_size":N}
  POST /api/disk/kill              {"disk":id}
  POST /api/disk/revive            {"disk":id}
  POST /api/fault/corrupt          随机损坏一帧
  POST /api/scrub                  巡检并修复
`)
}

func parseSize(s string) (int64, error) {
	s = strings.TrimSpace(s)
	mult := int64(1)
	switch {
	case strings.HasSuffix(s, "GiB"):
		mult, s = 1<<30, s[:len(s)-3]
	case strings.HasSuffix(s, "MiB"):
		mult, s = 1<<20, s[:len(s)-3]
	case strings.HasSuffix(s, "KiB"):
		mult, s = 1<<10, s[:len(s)-3]
	case strings.HasSuffix(s, "GB"):
		mult, s = 1e9, s[:len(s)-2]
	case strings.HasSuffix(s, "MB"):
		mult, s = 1e6, s[:len(s)-2]
	case strings.HasSuffix(s, "KB"):
		mult, s = 1e3, s[:len(s)-2]
	}
	n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil {
		return 0, err
	}
	return n * mult, nil
}

func parseDisks(s string) ([]int, error) {
	var out []int
	for _, p := range strings.Split(s, ",") {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		n, err := strconv.Atoi(p)
		if err != nil {
			return nil, fmt.Errorf("盘 ID 非法 %q: %w", p, err)
		}
		out = append(out, n)
	}
	return out, nil
}

func cmdCreate(fs *flag.FlagSet, args []string) {
	root := fs.String("root", "data", "阵列数据目录")
	disksStr := fs.String("disks", "0,1,2,3", "初始盘 ID,逗号分隔")
	chunkStr := fs.String("chunk", "256KiB", "条带块大小")
	sizeStr := fs.String("size", "256MiB", "卷逻辑容量")
	capStr := fs.String("disk-cap", "2GiB", "每块模拟盘容量上限")
	_ = fs.Parse(args)

	disks, err := parseDisks(*disksStr)
	must(err)
	chunk, err := parseSize(*chunkStr)
	must(err)
	size, err := parseSize(*sizeStr)
	must(err)
	capB, err := parseSize(*capStr)
	must(err)

	st, err := array.Create(*root, disks, chunk, size, capB)
	must(err)
	fmt.Printf("阵列已创建:root=%s 卷=%d 字节 盘=%v chunk=%d 字节 单盘容量=%d 字节\n",
		*root, st.VolumeSize(), disks, chunk, capB)
}

func cmdServe(fs *flag.FlagSet, args []string) {
	root := fs.String("root", "data", "阵列数据目录")
	addr := fs.String("addr", ":8080", "HTTP 监听地址")
	_ = fs.Parse(args)

	st, err := array.Open(*root)
	must(err)
	defer st.Close()

	srv := server.New(st)
	httpSrv := &http.Server{
		Addr:              *addr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() {
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()
	fmt.Printf("阵列已打开,监控网页: http://127.0.0.1%s/\n", *addr)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	select {
	case sig := <-sigCh:
		fmt.Printf("\n收到信号 %v,优雅关闭中...\n", sig)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(ctx)
		must(st.Close())
	case err := <-errCh:
		_ = st.Close()
		must(err)
	}
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "错误:", err)
		os.Exit(1)
	}
}

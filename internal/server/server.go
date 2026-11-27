// Package server 把阵列能力暴露为 HTTP 接口,并内嵌监控网页。
package server

import (
	"embed"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"strconv"

	"striperaid/internal/array"
)

//go:embed web/*
var webFS embed.FS

// Server 阵列 HTTP 服务。
type Server struct {
	store *array.Store
	mux   *http.ServeMux
}

func New(st *array.Store) *Server {
	s := &Server{store: st, mux: http.NewServeMux()}
	s.routes()
	return s
}

func (s *Server) Handler() http.Handler { return s.mux }

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, err error) {
	writeJSON(w, code, map[string]string{"error": err.Error()})
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /api/status", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, s.store.SnapshotStatus())
	})
	s.mux.HandleFunc("GET /api/moves", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"moves": s.store.MoveCounts()})
	})

	// 卷读写: /api/io?offset=&length= ;GET 读、POST 写(请求体即数据)
	s.mux.HandleFunc("GET /api/io", s.handleIORead)
	s.mux.HandleFunc("POST /api/io", s.handleIOWrite)
	s.mux.HandleFunc("POST /api/rebalance", s.handleRebalance)
	s.mux.HandleFunc("POST /api/disk/kill", s.handleKill)
	s.mux.HandleFunc("POST /api/disk/revive", s.handleRevive)
	s.mux.HandleFunc("POST /api/fault/corrupt", s.handleCorrupt)
	s.mux.HandleFunc("POST /api/scrub", s.handleScrub)

	// 监控网页(内嵌静态资源),仅根路径,避免与 API 模式冲突
	sub, _ := fs.Sub(webFS, "web")
	s.mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		http.FileServer(http.FS(sub)).ServeHTTP(w, r)
	})
}

func (s *Server) handleIORead(w http.ResponseWriter, r *http.Request) {
	off, err := strconv.ParseInt(r.URL.Query().Get("offset"), 10, 64)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	n, err := strconv.Atoi(r.URL.Query().Get("length"))
	if err != nil || n <= 0 {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("length 参数非法"))
		return
	}
	buf := make([]byte, n)
	got, err := s.store.ReadAt(buf, off)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	_, _ = w.Write(buf[:got])
}

func (s *Server) handleIOWrite(w http.ResponseWriter, r *http.Request) {
	off, err := strconv.ParseInt(r.URL.Query().Get("offset"), 10, 64)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	buf := make([]byte, r.ContentLength)
	if _, err := io.ReadFull(r.Body, buf); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	n, err := s.store.WriteAt(buf, off)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]int{"written": n})
}

package server

import (
	"encoding/json"
	"math/rand"
	"net/http"

	"striperaid/internal/array"
)

type rebalanceReq struct {
	Disks     []int `json:"disks"`
	ChunkSize int64 `json:"chunk_size"`
}

func (s *Server) handleRebalance(w http.ResponseWriter, r *http.Request) {
	var req rebalanceReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if req.ChunkSize == 0 {
		req.ChunkSize = s.store.ActiveLayout().ChunkSize
	}
	if err := s.store.Rebalance(req.Disks, req.ChunkSize); err != nil {
		if err == array.ErrRebalanceActive || err == array.ErrNoSpace {
			writeErr(w, http.StatusConflict, err)
			return
		}
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "rebalance started"})
}

type diskReq struct {
	Disk int `json:"disk"`
}

func (s *Server) handleKill(w http.ResponseWriter, r *http.Request) {
	var req diskReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if err := s.store.KillDisk(req.Disk); err != nil {
		writeErr(w, http.StatusConflict, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "disk killed", "disk": itoa(req.Disk)})
}

func (s *Server) handleRevive(w http.ResponseWriter, r *http.Request) {
	var req diskReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	rep, err := s.store.ReviveDisk(req.Disk)
	if err != nil {
		writeErr(w, http.StatusConflict, err)
		return
	}
	writeJSON(w, http.StatusOK, rep)
}

func (s *Server) handleCorrupt(w http.ResponseWriter, r *http.Request) {
	rng := rand.New(rand.NewSource(timeNow().UnixNano()))
	path, err := s.store.InjectCorruption(rng)
	if err != nil {
		writeErr(w, http.StatusConflict, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"corrupted": path})
}

func (s *Server) handleScrub(w http.ResponseWriter, r *http.Request) {
	rep, err := s.store.Scrub()
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, rep)
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	neg := i < 0
	if neg {
		i = -i
	}
	var b [20]byte
	pos := len(b)
	for i > 0 {
		pos--
		b[pos] = byte('0' + i%10)
		i /= 10
	}
	if neg {
		pos--
		b[pos] = '-'
	}
	return string(b[pos:])
}

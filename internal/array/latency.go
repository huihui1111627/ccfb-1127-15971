package array

import "sort"

// latencyStats 前台 I/O 延迟采样(读写各一个环形缓冲),输出分位数。
type latencyStats struct {
	readSamples  []float64
	writeSamples []float64
	readIdx      int
	writeIdx     int
	readTotal    int64
	writeTotal   int64
}

const latencyWindow = 2000

func newLatencyStats() *latencyStats {
	return &latencyStats{
		readSamples:  make([]float64, 0, latencyWindow),
		writeSamples: make([]float64, 0, latencyWindow),
	}
}

func (l *latencyStats) observe(isRead bool, secs float64) {
	if isRead {
		l.readTotal++
		if len(l.readSamples) < latencyWindow {
			l.readSamples = append(l.readSamples, secs)
		} else {
			l.readSamples[l.readIdx] = secs
			l.readIdx = (l.readIdx + 1) % latencyWindow
		}
		return
	}
	l.writeTotal++
	if len(l.writeSamples) < latencyWindow {
		l.writeSamples = append(l.writeSamples, secs)
	} else {
		l.writeSamples[l.writeIdx] = secs
		l.writeIdx = (l.writeIdx + 1) % latencyWindow
	}
}

// Percentile 返回最近窗口内的分位延迟(秒),p 取 0..1。
func percentile(samples []float64, p float64) float64 {
	if len(samples) == 0 {
		return 0
	}
	cp := append([]float64(nil), samples...)
	sort.Float64s(cp)
	idx := int(float64(len(cp)-1) * p)
	return cp[idx]
}

type latencyView struct {
	ReadCount  int64   `json:"read_count"`
	WriteCount int64   `json:"write_count"`
	ReadP50Ms  float64 `json:"read_p50_ms"`
	ReadP95Ms  float64 `json:"read_p95_ms"`
	ReadP99Ms  float64 `json:"read_p99_ms"`
	WriteP50Ms float64 `json:"write_p50_ms"`
	WriteP95Ms float64 `json:"write_p95_ms"`
	WriteP99Ms float64 `json:"write_p99_ms"`
}

func (s *Store) latencySnapshot() latencyView {
	// 调用方已持锁
	return latencyView{
		ReadCount:  s.lat.readTotal,
		WriteCount: s.lat.writeTotal,
		ReadP50Ms:  percentile(s.lat.readSamples, 0.50) * 1000,
		ReadP95Ms:  percentile(s.lat.readSamples, 0.95) * 1000,
		ReadP99Ms:  percentile(s.lat.readSamples, 0.99) * 1000,
		WriteP50Ms: percentile(s.lat.writeSamples, 0.50) * 1000,
		WriteP95Ms: percentile(s.lat.writeSamples, 0.95) * 1000,
		WriteP99Ms: percentile(s.lat.writeSamples, 0.99) * 1000,
	}
}

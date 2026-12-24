package main

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/guilt/xet-server/internal/storage/s3store"
)

var durationBuckets = []float64{
	0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120,
}

type portMetrics struct {
	name     string
	inFlight atomic.Int64
	bytes    atomic.Uint64
	errors   atomic.Uint64

	// requests[methodIdx][statusClassIdx]
	// methodIdx: 0=GET, 1=HEAD, 2=POST, 3=PUT, 4=DELETE, 5=OTHER
	// statusClassIdx: 0=2xx, 1=3xx, 2=4xx, 3=5xx
	requests [6][4]atomic.Uint64

	histBuckets []atomic.Uint64 // len == len(durationBuckets)+1 (+Inf)
	histCount   atomic.Uint64
	histSumBits atomic.Uint64 // math.Float64bits
}

func newPortMetrics(name string) *portMetrics {
	return &portMetrics{
		name:        name,
		histBuckets: make([]atomic.Uint64, len(durationBuckets)+1),
	}
}

func (p *portMetrics) addDuration(sec float64) {
	p.histCount.Add(1)
	for {
		old := p.histSumBits.Load()
		next := math.Float64bits(math.Float64frombits(old) + sec)
		if p.histSumBits.CompareAndSwap(old, next) {
			break
		}
	}
	for i, bound := range durationBuckets {
		if sec <= bound {
			p.histBuckets[i].Add(1)
		}
	}
	p.histBuckets[len(durationBuckets)].Add(1)
}

func methodIndex(method string) int {
	switch method {
	case http.MethodGet:
		return 0
	case http.MethodHead:
		return 1
	case http.MethodPost:
		return 2
	case http.MethodPut:
		return 3
	case http.MethodDelete:
		return 4
	default:
		return 5
	}
}

var methodLabels = [6]string{"GET", "HEAD", "POST", "PUT", "DELETE", "OTHER"}
var classLabels = [4]string{"2xx", "3xx", "4xx", "5xx"}

type snapshotTargetMetrics struct {
	okTotal       atomic.Uint64
	skippedTotal  atomic.Uint64
	errorTotal    atomic.Uint64
	lastSuccessTS atomic.Int64
	lastSizeBytes atomic.Int64
	lastDurBits   atomic.Uint64
}

type metricsState struct {
	startTime time.Time
	s3Enabled atomic.Bool

	cas *portMetrics
	hub *portMetrics

	snapMu      sync.RWMutex
	snapTargets map[string]*snapshotTargetMetrics

	snapshotCycleOK   atomic.Bool
	snapshotCycleTS   atomic.Int64
	snapshotGetRetry  atomic.Uint64
	snapshotPutRetry  atomic.Uint64
	bucketBytes       atomic.Int64
	bucketSnapBytes   atomic.Int64
	bucketPollTS      atomic.Int64
	bucketPollErrors  atomic.Uint64
	bucketPollSuccess atomic.Bool
}

var proxyMetrics = newMetricsState()

func newMetricsState() *metricsState {
	m := &metricsState{
		startTime:   time.Now(),
		cas:         newPortMetrics("cas"),
		hub:         newPortMetrics("hub"),
		snapTargets: make(map[string]*snapshotTargetMetrics),
	}
	m.snapshotCycleOK.Store(true)
	return m
}

func (m *metricsState) port(name string) *portMetrics {
	if name == "hub" {
		return m.hub
	}
	return m.cas
}

func (m *metricsState) snapshotTarget(name string) *snapshotTargetMetrics {
	m.snapMu.RLock()
	t, ok := m.snapTargets[name]
	m.snapMu.RUnlock()
	if ok {
		return t
	}
	m.snapMu.Lock()
	defer m.snapMu.Unlock()
	if t, ok = m.snapTargets[name]; ok {
		return t
	}
	t = &snapshotTargetMetrics{}
	m.snapTargets[name] = t
	return t
}

func (m *metricsState) recordSnapshot(name, result string, size int64, dur time.Duration) {
	t := m.snapshotTarget(name)
	t.lastDurBits.Store(math.Float64bits(dur.Seconds()))
	if size >= 0 {
		t.lastSizeBytes.Store(size)
	}
	switch result {
	case "ok":
		t.okTotal.Add(1)
		t.lastSuccessTS.Store(time.Now().Unix())
	case "skipped":
		t.skippedTotal.Add(1)
		t.lastSuccessTS.Store(time.Now().Unix())
	default:
		t.errorTotal.Add(1)
	}
}

type metricsResponseWriter struct {
	http.ResponseWriter
	status int
	bytes  uint64
}

func (w *metricsResponseWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *metricsResponseWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	w.bytes += uint64(n)
	return n, err
}

func (w *metricsResponseWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *metricsResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func instrumentHandler(port string, next http.Handler) http.Handler {
	pm := proxyMetrics.port(port)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if port == "cas" && (r.URL.Path == "/metrics" || r.URL.Path == "/readyz") {
			next.ServeHTTP(w, r)
			return
		}
		pm.inFlight.Add(1)
		defer pm.inFlight.Add(-1)

		start := time.Now()
		mw := &metricsResponseWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(mw, r)

		dur := time.Since(start).Seconds()
		pm.addDuration(dur)
		pm.bytes.Add(mw.bytes)
		if mw.status >= 400 {
			pm.errors.Add(1)
		}
		if mw.status >= 200 && mw.status < 600 {
			classIdx := mw.status/100 - 2
			pm.requests[methodIndex(r.Method)][classIdx].Add(1)
		}
	})
}

func startBucketMetricsLoop(ctx context.Context, xorbsStore interface{}, snaps *s3store.Store) {
	if snaps == nil {
		return
	}
	xorbs, _ := xorbsStore.(*s3store.Store)
	if xorbs == nil {
		return
	}
	const pollInterval = 5 * time.Minute
	go func() {
		pollBucketUsage(ctx, xorbs, snaps)
		ticker := time.NewTicker(pollInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				pollBucketUsage(ctx, xorbs, snaps)
			}
		}
	}()
}

func pollBucketUsage(ctx context.Context, xorbs, snaps *s3store.Store) {
	pollCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	var hadErr bool
	if total, err := xorbs.TotalBytes(pollCtx); err != nil {
		hadErr = true
		slog.Warn("bucket usage poll failed", "store", "xorbs", "error", err)
	} else {
		proxyMetrics.bucketBytes.Store(total)
	}
	if snaps != nil {
		if total, err := snaps.TotalBytes(pollCtx); err != nil {
			hadErr = true
			slog.Warn("bucket usage poll failed", "store", "snapshots", "error", err)
		} else {
			proxyMetrics.bucketSnapBytes.Store(total)
		}
	}
	proxyMetrics.bucketPollTS.Store(time.Now().Unix())
	if hadErr {
		proxyMetrics.bucketPollErrors.Add(1)
		proxyMetrics.bucketPollSuccess.Store(false)
	} else {
		proxyMetrics.bucketPollSuccess.Store(true)
	}
}

func metricsHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var b strings.Builder
		b.Grow(4096)

		now := time.Now()
		s3Enabled := 0
		if proxyMetrics.s3Enabled.Load() {
			s3Enabled = 1
		}
		cycleOK := 0
		if proxyMetrics.snapshotCycleOK.Load() {
			cycleOK = 1
		}
		pollOK := 0
		if proxyMetrics.bucketPollSuccess.Load() {
			pollOK = 1
		}

		// Service state
		fmt.Fprintf(&b, "# HELP xet_proxy_up Always 1 while the proxy is serving.\n# TYPE xet_proxy_up gauge\nxet_proxy_up 1\n")
		fmt.Fprintf(&b, "# HELP xet_proxy_start_time_seconds Unix start time of the proxy process.\n# TYPE xet_proxy_start_time_seconds gauge\nxet_proxy_start_time_seconds %d\n", proxyMetrics.startTime.Unix())
		fmt.Fprintf(&b, "# HELP xet_proxy_uptime_seconds Process uptime in seconds.\n# TYPE xet_proxy_uptime_seconds gauge\nxet_proxy_uptime_seconds %.3f\n", now.Sub(proxyMetrics.startTime).Seconds())
		fmt.Fprintf(&b, "# HELP xet_proxy_s3_enabled 1 if S3/OBS backend is enabled.\n# TYPE xet_proxy_s3_enabled gauge\nxet_proxy_s3_enabled %d\n", s3Enabled)

		// HTTP traffic
		fmt.Fprintf(&b, "# HELP xet_proxy_http_requests_in_flight Current number of active HTTP requests.\n# TYPE xet_proxy_http_requests_in_flight gauge\n")
		for _, pm := range []*portMetrics{proxyMetrics.cas, proxyMetrics.hub} {
			fmt.Fprintf(&b, "xet_proxy_http_requests_in_flight{port=%q} %d\n", pm.name, pm.inFlight.Load())
		}
		fmt.Fprintf(&b, "# HELP xet_proxy_http_requests_total Total HTTP requests handled.\n# TYPE xet_proxy_http_requests_total counter\n")
		for _, pm := range []*portMetrics{proxyMetrics.cas, proxyMetrics.hub} {
			for mi, method := range methodLabels {
				for ci, class := range classLabels {
					if v := pm.requests[mi][ci].Load(); v > 0 {
						fmt.Fprintf(&b, "xet_proxy_http_requests_total{port=%q,method=%q,status_class=%q} %d\n", pm.name, method, class, v)
					}
				}
			}
		}
		fmt.Fprintf(&b, "# HELP xet_proxy_http_errors_total Total HTTP requests returning 4xx/5xx.\n# TYPE xet_proxy_http_errors_total counter\n")
		for _, pm := range []*portMetrics{proxyMetrics.cas, proxyMetrics.hub} {
			fmt.Fprintf(&b, "xet_proxy_http_errors_total{port=%q} %d\n", pm.name, pm.errors.Load())
		}
		fmt.Fprintf(&b, "# HELP xet_proxy_http_response_bytes_total Total HTTP response body bytes sent.\n# TYPE xet_proxy_http_response_bytes_total counter\n")
		for _, pm := range []*portMetrics{proxyMetrics.cas, proxyMetrics.hub} {
			fmt.Fprintf(&b, "xet_proxy_http_response_bytes_total{port=%q} %d\n", pm.name, pm.bytes.Load())
		}
		fmt.Fprintf(&b, "# HELP xet_proxy_http_request_duration_seconds HTTP request latency histogram.\n# TYPE xet_proxy_http_request_duration_seconds histogram\n")
		for _, pm := range []*portMetrics{proxyMetrics.cas, proxyMetrics.hub} {
			for i, bound := range durationBuckets {
				fmt.Fprintf(&b, "xet_proxy_http_request_duration_seconds_bucket{port=%q,le=\"%g\"} %d\n", pm.name, bound, pm.histBuckets[i].Load())
			}
			fmt.Fprintf(&b, "xet_proxy_http_request_duration_seconds_bucket{port=%q,le=\"+Inf\"} %d\n", pm.name, pm.histBuckets[len(durationBuckets)].Load())
			fmt.Fprintf(&b, "xet_proxy_http_request_duration_seconds_sum{port=%q} %.6f\n", pm.name, math.Float64frombits(pm.histSumBits.Load()))
			fmt.Fprintf(&b, "xet_proxy_http_request_duration_seconds_count{port=%q} %d\n", pm.name, pm.histCount.Load())
		}

		// Snapshots
		fmt.Fprintf(&b, "# HELP xet_proxy_snapshot_last_cycle_ok 1 if the last snapshot cycle succeeded for all targets.\n# TYPE xet_proxy_snapshot_last_cycle_ok gauge\nxet_proxy_snapshot_last_cycle_ok %d\n", cycleOK)
		fmt.Fprintf(&b, "# HELP xet_proxy_snapshot_last_cycle_timestamp_seconds Unix timestamp of the last snapshot cycle.\n# TYPE xet_proxy_snapshot_last_cycle_timestamp_seconds gauge\nxet_proxy_snapshot_last_cycle_timestamp_seconds %d\n", proxyMetrics.snapshotCycleTS.Load())
		fmt.Fprintf(&b, "# HELP xet_proxy_snapshot_retries_total Total snapshot transfer retries.\n# TYPE xet_proxy_snapshot_retries_total counter\n")
		fmt.Fprintf(&b, "xet_proxy_snapshot_retries_total{op=\"get\"} %d\n", proxyMetrics.snapshotGetRetry.Load())
		fmt.Fprintf(&b, "xet_proxy_snapshot_retries_total{op=\"put\"} %d\n", proxyMetrics.snapshotPutRetry.Load())

		proxyMetrics.snapMu.RLock()
		fmt.Fprintf(&b, "# HELP xet_proxy_snapshot_saves_total Total snapshot save outcomes by target.\n# TYPE xet_proxy_snapshot_saves_total counter\n")
		for name, t := range proxyMetrics.snapTargets {
			fmt.Fprintf(&b, "xet_proxy_snapshot_saves_total{target=%q,result=\"ok\"} %d\n", name, t.okTotal.Load())
			fmt.Fprintf(&b, "xet_proxy_snapshot_saves_total{target=%q,result=\"skipped\"} %d\n", name, t.skippedTotal.Load())
			fmt.Fprintf(&b, "xet_proxy_snapshot_saves_total{target=%q,result=\"error\"} %d\n", name, t.errorTotal.Load())
		}
		fmt.Fprintf(&b, "# HELP xet_proxy_snapshot_last_success_timestamp_seconds Unix timestamp of last successful snapshot.\n# TYPE xet_proxy_snapshot_last_success_timestamp_seconds gauge\n")
		for name, t := range proxyMetrics.snapTargets {
			fmt.Fprintf(&b, "xet_proxy_snapshot_last_success_timestamp_seconds{target=%q} %d\n", name, t.lastSuccessTS.Load())
		}
		fmt.Fprintf(&b, "# HELP xet_proxy_snapshot_last_size_bytes Size of the latest serialized snapshot file in bytes.\n# TYPE xet_proxy_snapshot_last_size_bytes gauge\n")
		for name, t := range proxyMetrics.snapTargets {
			fmt.Fprintf(&b, "xet_proxy_snapshot_last_size_bytes{target=%q} %d\n", name, t.lastSizeBytes.Load())
		}
		fmt.Fprintf(&b, "# HELP xet_proxy_snapshot_last_duration_seconds Duration of the latest snapshot save/upload cycle.\n# TYPE xet_proxy_snapshot_last_duration_seconds gauge\n")
		for name, t := range proxyMetrics.snapTargets {
			fmt.Fprintf(&b, "xet_proxy_snapshot_last_duration_seconds{target=%q} %.6f\n", name, math.Float64frombits(t.lastDurBits.Load()))
		}
		proxyMetrics.snapMu.RUnlock()

		// Bucket usage (polled in background every 5m)
		fmt.Fprintf(&b, "# HELP xet_proxy_bucket_bytes Total bytes stored under S3_PREFIX.\n# TYPE xet_proxy_bucket_bytes gauge\nxet_proxy_bucket_bytes %d\n", proxyMetrics.bucketBytes.Load())
		fmt.Fprintf(&b, "# HELP xet_proxy_bucket_snapshots_bytes Total bytes stored under S3_SNAPSHOT_PREFIX.\n# TYPE xet_proxy_bucket_snapshots_bytes gauge\nxet_proxy_bucket_snapshots_bytes %d\n", proxyMetrics.bucketSnapBytes.Load())
		fmt.Fprintf(&b, "# HELP xet_proxy_bucket_last_poll_timestamp_seconds Unix timestamp of the last bucket usage poll.\n# TYPE xet_proxy_bucket_last_poll_timestamp_seconds gauge\nxet_proxy_bucket_last_poll_timestamp_seconds %d\n", proxyMetrics.bucketPollTS.Load())
		fmt.Fprintf(&b, "# HELP xet_proxy_bucket_poll_success 1 if the last bucket usage poll succeeded.\n# TYPE xet_proxy_bucket_poll_success gauge\nxet_proxy_bucket_poll_success %d\n", pollOK)
		fmt.Fprintf(&b, "# HELP xet_proxy_bucket_poll_errors_total Total failed bucket usage polls.\n# TYPE xet_proxy_bucket_poll_errors_total counter\nxet_proxy_bucket_poll_errors_total %d\n", proxyMetrics.bucketPollErrors.Load())

		// Go runtime (sampled only on scrape)
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		fmt.Fprintf(&b, "# HELP go_goroutines Number of goroutines currently existing.\n# TYPE go_goroutines gauge\ngo_goroutines %d\n", runtime.NumGoroutine())
		fmt.Fprintf(&b, "# HELP go_memstats_alloc_bytes Number of bytes allocated and still in use.\n# TYPE go_memstats_alloc_bytes gauge\ngo_memstats_alloc_bytes %d\n", ms.Alloc)
		fmt.Fprintf(&b, "# HELP go_memstats_heap_inuse_bytes Number of heap bytes that are in use.\n# TYPE go_memstats_heap_inuse_bytes gauge\ngo_memstats_heap_inuse_bytes %d\n", ms.HeapInuse)
		fmt.Fprintf(&b, "# HELP go_memstats_heap_sys_bytes Number of heap bytes obtained from system.\n# TYPE go_memstats_heap_sys_bytes gauge\ngo_memstats_heap_sys_bytes %d\n", ms.HeapSys)
		fmt.Fprintf(&b, "# HELP go_memstats_sys_bytes Number of bytes obtained from system.\n# TYPE go_memstats_sys_bytes gauge\ngo_memstats_sys_bytes %d\n", ms.Sys)
		fmt.Fprintf(&b, "# HELP go_gc_cycles_total Total number of completed GC cycles.\n# TYPE go_gc_cycles_total counter\ngo_gc_cycles_total %d\n", ms.NumGC)
		fmt.Fprintf(&b, "# HELP go_gc_pause_seconds_sum Total GC pause duration in seconds.\n# TYPE go_gc_pause_seconds_sum counter\ngo_gc_pause_seconds_sum %.6f\n", float64(ms.PauseTotalNs)/1e9)

		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = w.Write([]byte(b.String()))
	}
}

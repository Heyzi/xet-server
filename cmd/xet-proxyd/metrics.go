package main

import (
	"bytes"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"runtime"
	"runtime/metrics"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/guilt/xet-server/internal/casserver"
	"github.com/guilt/xet-server/internal/proxycas"
	"github.com/guilt/xet-server/internal/proxyhub"
)

var durationBuckets = [...]float64{
	0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120,
}

type latencyHistogram struct {
	buckets [len(durationBuckets) + 1]atomic.Uint64
	nanos   atomic.Int64
}

func (h *latencyHistogram) observe(d time.Duration) {
	i := sort.SearchFloat64s(durationBuckets[:], d.Seconds())
	h.buckets[i].Add(1)
	h.nanos.Add(d.Nanoseconds())
}

func (h *latencyHistogram) writePrometheus(b *bytes.Buffer, metric, labelName, labelVal string) {
	var count uint64
	for i, bound := range durationBuckets {
		count += h.buckets[i].Load()
		fmt.Fprintf(b, "%s_bucket{%s=%q,le=\"%g\"} %d\n", metric, labelName, labelVal, bound, count)
	}
	count += h.buckets[len(durationBuckets)].Load()
	fmt.Fprintf(b, "%s_bucket{%s=%q,le=\"+Inf\"} %d\n", metric, labelName, labelVal, count)
	fmt.Fprintf(b, "%s_sum{%s=%q} %.6f\n", metric, labelName, labelVal, time.Duration(h.nanos.Load()).Seconds())
	fmt.Fprintf(b, "%s_count{%s=%q} %d\n", metric, labelName, labelVal, count)
}

type portMetrics struct {
	name        string
	inFlight    atomic.Int64
	bytes       atomic.Uint64
	errors      atomic.Uint64 // 5xx only (server errors)
	rateLimited atomic.Uint64 // HTTP 429

	// requests[methodIdx][statusClassIdx]
	// methodIdx: 0=GET, 1=HEAD, 2=POST, 3=PUT, 4=DELETE, 5=OTHER
	// statusClassIdx: 0=2xx, 1=3xx, 2=4xx, 3=5xx
	requests [6][4]atomic.Uint64

	hist latencyHistogram
}

func (p *portMetrics) addDuration(d time.Duration) {
	p.hist.observe(d)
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

type opMetrics struct {
	total  atomic.Uint64
	errors atomic.Uint64
	hist   latencyHistogram
}

func (o *opMetrics) observe(dur time.Duration, err error) {
	o.total.Add(1)
	if err != nil {
		o.errors.Add(1)
	}
	o.hist.observe(dur)
}

type catalogMetrics struct {
	CachedModels, CachedFiles, CachedXorbs int
	CachedBytes                            int64
	IndexedModels, IndexedFiles            int
	IndexedBytes                           int64
}

type metricsState struct {
	startTime time.Time
	s3Enabled atomic.Bool

	cas *portMetrics
	hub *portMetrics

	casStats         func() proxycas.CacheStats
	hubStats         func() proxyhub.CacheStats
	hubDownloadStats func() proxyhub.DownloadStats
	dedupDegradation func() casserver.DedupDegradation
	catalogStats     func() catalogMetrics

	upstreamMu  sync.RWMutex
	upstreamOps map[string]*opMetrics

	s3Mu  sync.RWMutex
	s3Ops map[string]*opMetrics

	mirrorMu        sync.RWMutex
	mirrorFallbacks map[string]*atomic.Uint64

	snapMu      sync.RWMutex
	snapTargets map[string]*snapshotTargetMetrics

	snapshotCycleOK      atomic.Bool
	snapshotCycleTS      atomic.Int64
	snapshotGetRetry     atomic.Uint64
	snapshotPutRetry     atomic.Uint64
	snapshotDirtySkipped atomic.Uint64
}

var proxyMetrics = newMetricsState()

func newMetricsState() *metricsState {
	m := &metricsState{
		startTime:       time.Now(),
		cas:             &portMetrics{name: "cas"},
		hub:             &portMetrics{name: "hub"},
		upstreamOps:     make(map[string]*opMetrics),
		s3Ops:           make(map[string]*opMetrics),
		snapTargets:     make(map[string]*snapshotTargetMetrics),
		mirrorFallbacks: make(map[string]*atomic.Uint64),
	}
	m.snapshotCycleOK.Store(true)
	return m
}

func getOrCreateOp(mu *sync.RWMutex, m map[string]*opMetrics, key string) *opMetrics {
	mu.RLock()
	op, ok := m[key]
	mu.RUnlock()
	if ok {
		return op
	}
	mu.Lock()
	defer mu.Unlock()
	if op, ok = m[key]; ok {
		return op
	}
	op = &opMetrics{}
	m[key] = op
	return op
}

func (m *metricsState) recordUpstream(kind string, dur time.Duration, err error) {
	getOrCreateOp(&m.upstreamMu, m.upstreamOps, kind).observe(dur, err)
}

func (m *metricsState) recordS3(op string, dur time.Duration, err error) {
	getOrCreateOp(&m.s3Mu, m.s3Ops, op).observe(dur, err)
}

func (m *metricsState) recordMirrorFallback(mirror string) {
	m.mirrorMu.RLock()
	c, ok := m.mirrorFallbacks[mirror]
	m.mirrorMu.RUnlock()
	if !ok {
		m.mirrorMu.Lock()
		c, ok = m.mirrorFallbacks[mirror]
		if !ok {
			c = &atomic.Uint64{}
			m.mirrorFallbacks[mirror] = c
		}
		m.mirrorMu.Unlock()
	}
	c.Add(1)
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
		debugOn := slog.Default().Enabled(r.Context(), slog.LevelDebug)
		if debugOn {
			slog.Debug("request received", "method", r.Method, "path", r.URL.Path, "remote", r.RemoteAddr)
		}
		mw := &metricsResponseWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(mw, r)

		dur := time.Since(start)
		if debugOn {
			slog.Debug("request completed", "method", r.Method, "path", r.URL.Path, "status", mw.status, "duration", dur)
		}
		pm.addDuration(dur)
		pm.bytes.Add(mw.bytes)
		if mw.status >= 500 {
			pm.errors.Add(1)
		}
		if mw.status == http.StatusTooManyRequests {
			pm.rateLimited.Add(1)
		}
		if mw.status >= 200 && mw.status < 600 {
			classIdx := mw.status/100 - 2
			pm.requests[methodIndex(r.Method)][classIdx].Add(1)
		}
	})
}

var metricsBufPool = sync.Pool{
	New: func() any {
		var b bytes.Buffer
		b.Grow(8192)
		return &b
	},
}

func metricsHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		b := metricsBufPool.Get().(*bytes.Buffer)
		b.Reset()
		defer metricsBufPool.Put(b)

		s3Enabled := 0
		if proxyMetrics.s3Enabled.Load() {
			s3Enabled = 1
		}
		cycleOK := 0
		if proxyMetrics.snapshotCycleOK.Load() {
			cycleOK = 1
		}

		// Service state
		fmt.Fprintf(b, "# HELP xet_proxy_up Always 1 while the proxy is serving.\n# TYPE xet_proxy_up gauge\nxet_proxy_up 1\n")
		fmt.Fprintf(b, "# HELP xet_proxy_start_time_seconds Unix start time of the proxy process.\n# TYPE xet_proxy_start_time_seconds gauge\nxet_proxy_start_time_seconds %d\n", proxyMetrics.startTime.Unix())
		fmt.Fprintf(b, "# HELP xet_proxy_s3_enabled 1 if S3/OBS backend is enabled.\n# TYPE xet_proxy_s3_enabled gauge\nxet_proxy_s3_enabled %d\n", s3Enabled)

		// HTTP traffic
		fmt.Fprintf(b, "# HELP xet_proxy_http_requests_in_flight Current number of active HTTP requests.\n# TYPE xet_proxy_http_requests_in_flight gauge\n")
		for _, pm := range []*portMetrics{proxyMetrics.cas, proxyMetrics.hub} {
			fmt.Fprintf(b, "xet_proxy_http_requests_in_flight{port=%q} %d\n", pm.name, pm.inFlight.Load())
		}
		fmt.Fprintf(b, "# HELP xet_proxy_http_requests_total Total HTTP requests handled.\n# TYPE xet_proxy_http_requests_total counter\n")
		for _, pm := range []*portMetrics{proxyMetrics.cas, proxyMetrics.hub} {
			for mi, method := range methodLabels {
				for ci, class := range classLabels {
					if v := pm.requests[mi][ci].Load(); v > 0 {
						fmt.Fprintf(b, "xet_proxy_http_requests_total{port=%q,method=%q,status_class=%q} %d\n", pm.name, method, class, v)
					}
				}
			}
		}
		fmt.Fprintf(b, "# HELP xet_proxy_http_errors_total Total HTTP requests returning 5xx server errors.\n# TYPE xet_proxy_http_errors_total counter\n")
		for _, pm := range []*portMetrics{proxyMetrics.cas, proxyMetrics.hub} {
			fmt.Fprintf(b, "xet_proxy_http_errors_total{port=%q} %d\n", pm.name, pm.errors.Load())
		}
		fmt.Fprintf(b, "# HELP xet_proxy_rate_limited_total Total HTTP requests rejected with 429 Too Many Requests.\n# TYPE xet_proxy_rate_limited_total counter\n")
		for _, pm := range []*portMetrics{proxyMetrics.cas, proxyMetrics.hub} {
			fmt.Fprintf(b, "xet_proxy_rate_limited_total{port=%q} %d\n", pm.name, pm.rateLimited.Load())
		}
		fmt.Fprintf(b, "# HELP xet_proxy_http_response_bytes_total Total HTTP response body bytes sent.\n# TYPE xet_proxy_http_response_bytes_total counter\n")
		for _, pm := range []*portMetrics{proxyMetrics.cas, proxyMetrics.hub} {
			fmt.Fprintf(b, "xet_proxy_http_response_bytes_total{port=%q} %d\n", pm.name, pm.bytes.Load())
		}
		fmt.Fprintf(b, "# HELP xet_proxy_http_request_duration_seconds HTTP request latency histogram.\n# TYPE xet_proxy_http_request_duration_seconds histogram\n")
		for _, pm := range []*portMetrics{proxyMetrics.cas, proxyMetrics.hub} {
			pm.hist.writePrometheus(b, "xet_proxy_http_request_duration_seconds", "port", pm.name)
		}

		// Cache & singleflight
		if proxyMetrics.casStats != nil || proxyMetrics.hubStats != nil {
			var cs proxycas.CacheStats
			var hs proxyhub.CacheStats
			hasCAS := proxyMetrics.casStats != nil
			hasHub := proxyMetrics.hubStats != nil
			if hasCAS {
				cs = proxyMetrics.casStats()
			}
			if hasHub {
				hs = proxyMetrics.hubStats()
			}
			fmt.Fprintf(b, "# HELP xet_proxy_cache_hits_total Total cache hits.\n# TYPE xet_proxy_cache_hits_total counter\n")
			if hasCAS {
				fmt.Fprintf(b, "xet_proxy_cache_hits_total{layer=\"cas_xorb\"} %d\n", cs.XorbHits)
				fmt.Fprintf(b, "xet_proxy_cache_hits_total{layer=\"cas_recon\"} %d\n", cs.ReconHits)
			}
			if hasHub {
				fmt.Fprintf(b, "xet_proxy_cache_hits_total{layer=\"hub\"} %d\n", hs.Hits)
			}
			fmt.Fprintf(b, "# HELP xet_proxy_cache_misses_total Total cache misses.\n# TYPE xet_proxy_cache_misses_total counter\n")
			if hasCAS {
				fmt.Fprintf(b, "xet_proxy_cache_misses_total{layer=\"cas_xorb\"} %d\n", cs.XorbMisses)
				fmt.Fprintf(b, "xet_proxy_cache_misses_total{layer=\"cas_recon\"} %d\n", cs.ReconMisses)
			}
			if hasHub {
				fmt.Fprintf(b, "xet_proxy_cache_misses_total{layer=\"hub\"} %d\n", hs.Misses)
			}
			if hasCAS {
				fmt.Fprintf(b, "# HELP xet_proxy_cache_live_fallbacks_total Total reconstruction live-relay fallbacks.\n# TYPE xet_proxy_cache_live_fallbacks_total counter\n")
				fmt.Fprintf(b, "xet_proxy_cache_live_fallbacks_total{layer=\"cas_recon\"} %d\n", cs.ReconLiveFallbacks)
				fmt.Fprintf(b, "# HELP xet_proxy_cas_xorb_serves_total Total xorb fetches served by delivery mode.\n# TYPE xet_proxy_cas_xorb_serves_total counter\n")
				fmt.Fprintf(b, "xet_proxy_cas_xorb_serves_total{mode=\"stream\"} %d\n", cs.XorbServesStream)
				fmt.Fprintf(b, "xet_proxy_cas_xorb_serves_total{mode=\"presign\"} %d\n", cs.XorbServesPresign)
				fmt.Fprintf(b, "xet_proxy_cas_xorb_serves_total{mode=\"presign_error\"} %d\n", cs.XorbServesPresignErr)
			}
			if hasHub {
				fmt.Fprintf(b, "# HELP xet_proxy_cache_stale_fallbacks_total Total stale-cache fallbacks on upstream error.\n# TYPE xet_proxy_cache_stale_fallbacks_total counter\n")
				fmt.Fprintf(b, "xet_proxy_cache_stale_fallbacks_total{layer=\"hub\"} %d\n", hs.StaleFallbacks)
			}
			fmt.Fprintf(b, "# HELP xet_proxy_singleflight_shared_total Total duplicate in-flight requests coalesced.\n# TYPE xet_proxy_singleflight_shared_total counter\n")
			if hasCAS {
				fmt.Fprintf(b, "xet_proxy_singleflight_shared_total{layer=\"cas\"} %d\n", cs.SingleflightShared)
			}
			if hasHub {
				fmt.Fprintf(b, "xet_proxy_singleflight_shared_total{layer=\"hub\"} %d\n", hs.SingleflightShared)
			}
		}
		if proxyMetrics.catalogStats != nil {
			cs := proxyMetrics.catalogStats()
			fmt.Fprintf(b, "# HELP xet_proxy_cached_models Number of unique repositories with at least one file cached in CAS.\n# TYPE xet_proxy_cached_models gauge\nxet_proxy_cached_models %d\n", cs.CachedModels)
			fmt.Fprintf(b, "# HELP xet_proxy_cached_files Number of file entries cached in CAS file_recon.\n# TYPE xet_proxy_cached_files gauge\nxet_proxy_cached_files %d\n", cs.CachedFiles)
			fmt.Fprintf(b, "# HELP xet_proxy_cached_xorbs Number of xorbs stored in CAS.\n# TYPE xet_proxy_cached_xorbs gauge\nxet_proxy_cached_xorbs %d\n", cs.CachedXorbs)
			fmt.Fprintf(b, "# HELP xet_proxy_cached_bytes Total raw size in bytes of xorbs stored in CAS.\n# TYPE xet_proxy_cached_bytes gauge\nxet_proxy_cached_bytes %d\n", cs.CachedBytes)
			fmt.Fprintf(b, "# HELP xet_proxy_indexed_models Number of unique repositories indexed in hubserver metadata.\n# TYPE xet_proxy_indexed_models gauge\nxet_proxy_indexed_models %d\n", cs.IndexedModels)
			fmt.Fprintf(b, "# HELP xet_proxy_indexed_files Number of file entries indexed across all revisions in hubserver metadata.\n# TYPE xet_proxy_indexed_files gauge\nxet_proxy_indexed_files %d\n", cs.IndexedFiles)
			fmt.Fprintf(b, "# HELP xet_proxy_indexed_bytes Total upstream-declared size in bytes of indexed files in hubserver metadata.\n# TYPE xet_proxy_indexed_bytes gauge\nxet_proxy_indexed_bytes %d\n", cs.IndexedBytes)
		}
		if proxyMetrics.hubDownloadStats != nil {
			writeDownloadMetrics(b, proxyMetrics.hubDownloadStats())
		}
		if proxyMetrics.dedupDegradation != nil {
			d := proxyMetrics.dedupDegradation()
			fmt.Fprintf(b, "# HELP xet_proxy_dedup_degraded_total Dedup answers served with only the home xorb because related shards could not be read.\n# TYPE xet_proxy_dedup_degraded_total counter\n")
			fmt.Fprintf(b, "xet_proxy_dedup_degraded_total{reason=\"corrupt\"} %d\n", d.Corrupt)
			fmt.Fprintf(b, "xet_proxy_dedup_degraded_total{reason=\"other\"} %d\n", d.Total-d.Corrupt)
		}

		// Upstream calls
		writeOpMetrics(b, "xet_proxy_upstream", "kind", &proxyMetrics.upstreamMu, proxyMetrics.upstreamOps)
		proxyMetrics.mirrorMu.RLock()
		if len(proxyMetrics.mirrorFallbacks) > 0 {
			mirrors := make([]string, 0, len(proxyMetrics.mirrorFallbacks))
			for m := range proxyMetrics.mirrorFallbacks {
				mirrors = append(mirrors, m)
			}
			sort.Strings(mirrors)
			fmt.Fprintf(b, "# HELP xet_proxy_upstream_mirror_fallbacks_total Total fallbacks to configured Hub mirrors.\n# TYPE xet_proxy_upstream_mirror_fallbacks_total counter\n")
			for _, m := range mirrors {
				fmt.Fprintf(b, "xet_proxy_upstream_mirror_fallbacks_total{mirror=%q} %d\n", m, proxyMetrics.mirrorFallbacks[m].Load())
			}
		}
		proxyMetrics.mirrorMu.RUnlock()
		// S3 operations
		writeOpMetrics(b, "xet_proxy_s3", "op", &proxyMetrics.s3Mu, proxyMetrics.s3Ops)

		// Snapshots
		fmt.Fprintf(b, "# HELP xet_proxy_snapshot_dirty_skipped_total Total snapshot cycles skipped because state was clean.\n# TYPE xet_proxy_snapshot_dirty_skipped_total counter\n")
		fmt.Fprintf(b, "xet_proxy_snapshot_dirty_skipped_total %d\n", proxyMetrics.snapshotDirtySkipped.Load())
		fmt.Fprintf(b, "# HELP xet_proxy_snapshot_last_cycle_ok 1 if the last snapshot cycle succeeded for all targets.\n# TYPE xet_proxy_snapshot_last_cycle_ok gauge\nxet_proxy_snapshot_last_cycle_ok %d\n", cycleOK)
		fmt.Fprintf(b, "# HELP xet_proxy_snapshot_last_cycle_timestamp_seconds Unix timestamp of the last snapshot cycle.\n# TYPE xet_proxy_snapshot_last_cycle_timestamp_seconds gauge\nxet_proxy_snapshot_last_cycle_timestamp_seconds %d\n", proxyMetrics.snapshotCycleTS.Load())
		fmt.Fprintf(b, "# HELP xet_proxy_snapshot_retries_total Total snapshot transfer retries.\n# TYPE xet_proxy_snapshot_retries_total counter\n")
		fmt.Fprintf(b, "xet_proxy_snapshot_retries_total{op=\"get\"} %d\n", proxyMetrics.snapshotGetRetry.Load())
		fmt.Fprintf(b, "xet_proxy_snapshot_retries_total{op=\"put\"} %d\n", proxyMetrics.snapshotPutRetry.Load())

		proxyMetrics.snapMu.RLock()
		fmt.Fprintf(b, "# HELP xet_proxy_snapshot_saves_total Total snapshot save outcomes by target.\n# TYPE xet_proxy_snapshot_saves_total counter\n")
		for name, t := range proxyMetrics.snapTargets {
			fmt.Fprintf(b, "xet_proxy_snapshot_saves_total{target=%q,result=\"ok\"} %d\n", name, t.okTotal.Load())
			fmt.Fprintf(b, "xet_proxy_snapshot_saves_total{target=%q,result=\"skipped\"} %d\n", name, t.skippedTotal.Load())
			fmt.Fprintf(b, "xet_proxy_snapshot_saves_total{target=%q,result=\"error\"} %d\n", name, t.errorTotal.Load())
		}
		fmt.Fprintf(b, "# HELP xet_proxy_snapshot_last_success_timestamp_seconds Unix timestamp of last successful snapshot.\n# TYPE xet_proxy_snapshot_last_success_timestamp_seconds gauge\n")
		for name, t := range proxyMetrics.snapTargets {
			fmt.Fprintf(b, "xet_proxy_snapshot_last_success_timestamp_seconds{target=%q} %d\n", name, t.lastSuccessTS.Load())
		}
		fmt.Fprintf(b, "# HELP xet_proxy_snapshot_last_size_bytes Size of the latest serialized snapshot file in bytes.\n# TYPE xet_proxy_snapshot_last_size_bytes gauge\n")
		for name, t := range proxyMetrics.snapTargets {
			fmt.Fprintf(b, "xet_proxy_snapshot_last_size_bytes{target=%q} %d\n", name, t.lastSizeBytes.Load())
		}
		fmt.Fprintf(b, "# HELP xet_proxy_snapshot_last_duration_seconds Duration of the latest snapshot save/upload cycle.\n# TYPE xet_proxy_snapshot_last_duration_seconds gauge\n")
		for name, t := range proxyMetrics.snapTargets {
			fmt.Fprintf(b, "xet_proxy_snapshot_last_duration_seconds{target=%q} %.6f\n", name, math.Float64frombits(t.lastDurBits.Load()))
		}
		proxyMetrics.snapMu.RUnlock()

		// Go runtime (lock-free via runtime/metrics, no STW ReadMemStats pause)
		samples := []metrics.Sample{
			{Name: "/memory/classes/heap/objects:bytes"},
			{Name: "/memory/classes/heap/free:bytes"},
			{Name: "/memory/classes/heap/released:bytes"},
			{Name: "/memory/classes/total:bytes"},
			{Name: "/gc/cycles/total:gc-cycles"},
		}
		metrics.Read(samples)
		val := func(i int) uint64 {
			if samples[i].Value.Kind() == metrics.KindUint64 {
				return samples[i].Value.Uint64()
			}
			return 0
		}
		heapObjects := val(0)
		heapSys := val(0) + val(1) + val(2)
		fmt.Fprintf(b, "# HELP go_goroutines Number of goroutines currently existing.\n# TYPE go_goroutines gauge\ngo_goroutines %d\n", runtime.NumGoroutine())
		fmt.Fprintf(b, "# HELP go_memstats_alloc_bytes Number of bytes allocated and still in use.\n# TYPE go_memstats_alloc_bytes gauge\ngo_memstats_alloc_bytes %d\n", heapObjects)
		fmt.Fprintf(b, "# HELP go_memstats_heap_sys_bytes Number of heap bytes obtained from system.\n# TYPE go_memstats_heap_sys_bytes gauge\ngo_memstats_heap_sys_bytes %d\n", heapSys)
		fmt.Fprintf(b, "# HELP go_memstats_sys_bytes Number of bytes obtained from system.\n# TYPE go_memstats_sys_bytes gauge\ngo_memstats_sys_bytes %d\n", val(3))
		fmt.Fprintf(b, "# HELP go_gc_cycles_total Total number of completed GC cycles.\n# TYPE go_gc_cycles_total counter\ngo_gc_cycles_total %d\n", val(4))

		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = w.Write(b.Bytes())
	}
}

func writeDownloadMetrics(b *bytes.Buffer, ds proxyhub.DownloadStats) {
	fmt.Fprintf(b, "# HELP xet_proxy_download_requests_total Total file download requests by source, delivery mode, and cache outcome.\n# TYPE xet_proxy_download_requests_total counter\n")
	for src, srcLabel := range proxyhub.DownloadSourceLabels {
		for mode, modeLabel := range proxyhub.DownloadModeLabels {
			for out, outLabel := range proxyhub.DownloadOutcomeLabels {
				if v := ds.Requests[src][mode][out]; v > 0 {
					fmt.Fprintf(b, "xet_proxy_download_requests_total{source=%q,mode=%q,outcome=%q} %d\n", srcLabel, modeLabel, outLabel, v)
				}
			}
		}
	}
	fmt.Fprintf(b, "# HELP xet_proxy_download_range_requests_total Total download requests carrying an HTTP Range header.\n# TYPE xet_proxy_download_range_requests_total counter\n")
	for src, srcLabel := range proxyhub.DownloadSourceLabels {
		for mode, modeLabel := range proxyhub.DownloadModeLabels {
			if v := ds.RangeRequests[src][mode]; v > 0 {
				fmt.Fprintf(b, "xet_proxy_download_range_requests_total{source=%q,mode=%q} %d\n", srcLabel, modeLabel, v)
			}
		}
	}
	fmt.Fprintf(b, "# HELP xet_proxy_download_bytes_total Total download bytes by direction.\n# TYPE xet_proxy_download_bytes_total counter\n")
	fmt.Fprintf(b, "xet_proxy_download_bytes_total{direction=\"cache_read\"} %d\n", ds.BytesCacheRead)
	fmt.Fprintf(b, "xet_proxy_download_bytes_total{direction=\"upstream_cached\"} %d\n", ds.BytesUpstreamCached)
	fmt.Fprintf(b, "xet_proxy_download_bytes_total{direction=\"upstream_passthrough\"} %d\n", ds.BytesUpstreamPassthrough)
	fmt.Fprintf(b, "xet_proxy_download_bytes_total{direction=\"presign_logical\"} %d\n", ds.BytesPresignLogical)

	fmt.Fprintf(b, "# HELP xet_proxy_download_save_total Total downloaded object persistence outcomes.\n# TYPE xet_proxy_download_save_total counter\n")
	for i, label := range proxyhub.SaveResultLabels {
		if v := ds.Saves[i]; v > 0 {
			fmt.Fprintf(b, "xet_proxy_download_save_total{result=%q} %d\n", label, v)
		}
	}

	fmt.Fprintf(b, "# HELP xet_proxy_download_invalidations_total Total cached download index entries removed on upstream auth/not-found responses.\n# TYPE xet_proxy_download_invalidations_total counter\n")
	for src, srcLabel := range proxyhub.DownloadSourceLabels {
		if v := ds.Invalidations[src]; v > 0 {
			fmt.Fprintf(b, "xet_proxy_download_invalidations_total{source=%q} %d\n", srcLabel, v)
		}
	}
	if v := ds.Invalidations[len(proxyhub.DownloadSourceLabels)]; v > 0 {
		fmt.Fprintf(b, "xet_proxy_download_invalidations_total{source=\"lfs_batch\"} %d\n", v)
	}

	fmt.Fprintf(b, "# HELP xet_proxy_git_requests_total Total Git/LFS HTTP requests handled by kind and outcome.\n# TYPE xet_proxy_git_requests_total counter\n")
	for k, kindLabel := range proxyhub.GitKindLabels {
		for o, outLabel := range proxyhub.GitOutcomeLabels {
			if v := ds.GitRequests[k][o]; v > 0 {
				fmt.Fprintf(b, "xet_proxy_git_requests_total{kind=%q,outcome=%q} %d\n", kindLabel, outLabel, v)
			}
		}
	}

	fmt.Fprintf(b, "# HELP xet_proxy_lfs_batch_objects_total Total objects in LFS download batch responses by action.\n# TYPE xet_proxy_lfs_batch_objects_total counter\n")
	for i, label := range proxyhub.LFSBatchActionLabels {
		if v := ds.LFSBatchActions[i]; v > 0 {
			fmt.Fprintf(b, "xet_proxy_lfs_batch_objects_total{action=%q} %d\n", label, v)
		}
	}

	fmt.Fprintf(b, "# HELP xet_proxy_explorer_requests_total Total web file explorer requests by tree cache outcome.\n# TYPE xet_proxy_explorer_requests_total counter\n")
	for i, label := range proxyhub.ExplorerOutcomeLabels {
		if v := ds.Explorer[i]; v > 0 {
			fmt.Fprintf(b, "xet_proxy_explorer_requests_total{outcome=%q} %d\n", label, v)
		}
	}
}

func writeOpMetrics(b *bytes.Buffer, prefix, labelName string, mu *sync.RWMutex, ops map[string]*opMetrics) {
	mu.RLock()
	defer mu.RUnlock()
	if len(ops) == 0 {
		return
	}
	keys := make([]string, 0, len(ops))
	for k := range ops {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	fmt.Fprintf(b, "# HELP %s_requests_total Total operations completed.\n# TYPE %s_requests_total counter\n", prefix, prefix)
	for _, k := range keys {
		fmt.Fprintf(b, "%s_requests_total{%s=%q} %d\n", prefix, labelName, k, ops[k].total.Load())
	}
	fmt.Fprintf(b, "# HELP %s_errors_total Total operations returning an error.\n# TYPE %s_errors_total counter\n", prefix, prefix)
	for _, k := range keys {
		fmt.Fprintf(b, "%s_errors_total{%s=%q} %d\n", prefix, labelName, k, ops[k].errors.Load())
	}
	fmt.Fprintf(b, "# HELP %s_duration_seconds Operation latency histogram.\n# TYPE %s_duration_seconds histogram\n", prefix, prefix)
	for _, k := range keys {
		ops[k].hist.writePrometheus(b, prefix+"_duration_seconds", labelName, k)
	}
}

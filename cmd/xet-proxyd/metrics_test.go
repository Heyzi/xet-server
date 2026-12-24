package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/guilt/xet-server/internal/proxyhub"
)

func TestMetricsHandlerAndInstrumentation(t *testing.T) {
	proxyMetrics = newMetricsState()
	proxyMetrics.s3Enabled.Store(true)

	h := instrumentHandler("cas", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("hello"))
	}))
	req := httptest.NewRequest(http.MethodGet, "/v1/reconstructions/abc", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	errH := instrumentHandler("hub", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	errH.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api/missing", nil))

	rlH := instrumentHandler("hub", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	rlH.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api/limited", nil))

	srvErrH := instrumentHandler("hub", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	srvErrH.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api/fail", nil))

	proxyMetrics.catalogStats = func() catalogMetrics {
		return catalogMetrics{CachedModels: 2, CachedFiles: 7, CachedXorbs: 3, CachedBytes: 4096, IndexedModels: 5, IndexedFiles: 20, IndexedBytes: 99999}
	}
	proxyMetrics.recordSnapshot("proxycas", "ok", 1024, 150*time.Millisecond)
	proxyMetrics.recordSnapshot("proxycas", "skipped", 1024, 5*time.Millisecond)

	mRec := httptest.NewRecorder()
	metricsHandler().ServeHTTP(mRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := mRec.Body.String()

	for _, want := range []string{
		"xet_proxy_up 1",
		"xet_proxy_s3_enabled 1",
		`xet_proxy_http_requests_total{port="cas",method="GET",status_class="2xx"} 1`,
		`xet_proxy_http_requests_total{port="hub",method="GET",status_class="4xx"} 2`,
		`xet_proxy_http_requests_total{port="hub",method="GET",status_class="5xx"} 1`,
		`xet_proxy_http_errors_total{port="hub"} 1`,
		`xet_proxy_rate_limited_total{port="hub"} 1`,
		`xet_proxy_http_response_bytes_total{port="cas"} 5`,
		`xet_proxy_http_request_duration_seconds_count{port="cas"} 1`,
		"xet_proxy_cached_models 2",
		"xet_proxy_cached_files 7",
		"xet_proxy_cached_xorbs 3",
		"xet_proxy_cached_bytes 4096",
		"xet_proxy_indexed_models 5",
		"xet_proxy_indexed_files 20",
		"xet_proxy_indexed_bytes 99999",
		`xet_proxy_snapshot_saves_total{target="proxycas",result="ok"} 1`,
		`xet_proxy_snapshot_saves_total{target="proxycas",result="skipped"} 1`,
		`xet_proxy_snapshot_last_size_bytes{target="proxycas"} 1024`,
		"go_goroutines ",
		"go_memstats_alloc_bytes ",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing metric %q in:\n%s", want, body)
		}
	}
	for _, unwanted := range []string{"xet_proxy_uptime_seconds", "go_memstats_heap_inuse_bytes"} {
		if strings.Contains(body, unwanted) {
			t.Errorf("unexpected removed metric %q in:\n%s", unwanted, body)
		}
	}
}

func TestCumulativeDurationBuckets(t *testing.T) {
	proxyMetrics = newMetricsState()
	for _, d := range []time.Duration{5 * time.Millisecond, 6 * time.Millisecond, 121 * time.Second} {
		proxyMetrics.cas.addDuration(d)
	}
	w := httptest.NewRecorder()
	metricsHandler()(w, httptest.NewRequest("GET", "/metrics", nil))
	for _, want := range []string{`bucket{port="cas",le="0.005"} 1`, `bucket{port="cas",le="0.01"} 2`, `bucket{port="cas",le="+Inf"} 3`, `count{port="cas"} 3`, `sum{port="cas"} 121.011000`} {
		if !strings.Contains(w.Body.String(), "xet_proxy_http_request_duration_seconds_"+want+"\n") {
			t.Errorf("missing %s", want)
		}
	}
}

func TestMetricsHubOnlyEmitsMetadataAndSortedOps(t *testing.T) {
	proxyMetrics = newMetricsState()
	proxyMetrics.hubStats = func() proxyhub.CacheStats {
		return proxyhub.CacheStats{Hits: 3, Misses: 2, SingleflightShared: 1}
	}
	proxyMetrics.recordUpstream("zeta", 10*time.Millisecond, nil)
	proxyMetrics.recordUpstream("alpha", 5*time.Millisecond, nil)

	w := httptest.NewRecorder()
	metricsHandler()(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := w.Body.String()

	for _, want := range []string{
		"# TYPE xet_proxy_cache_hits_total counter",
		`xet_proxy_cache_hits_total{layer="hub"} 3`,
		"# TYPE xet_proxy_cache_misses_total counter",
		`xet_proxy_cache_misses_total{layer="hub"} 2`,
		"# TYPE xet_proxy_singleflight_shared_total counter",
		`xet_proxy_singleflight_shared_total{layer="hub"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q in:\n%s", want, body)
		}
	}
	idxAlpha := strings.Index(body, `xet_proxy_upstream_requests_total{kind="alpha"}`)
	idxZeta := strings.Index(body, `xet_proxy_upstream_requests_total{kind="zeta"}`)
	if !(idxAlpha >= 0 && idxAlpha < idxZeta) {
		t.Fatalf("expected deterministic sorted upstream keys, got alpha=%d zeta=%d", idxAlpha, idxZeta)
	}
}

package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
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

	proxyMetrics.recordSnapshot("proxycas", "ok", 1024, 150*time.Millisecond)
	proxyMetrics.recordSnapshot("proxycas", "skipped", 1024, 5*time.Millisecond)
	proxyMetrics.bucketBytes.Store(4096)
	proxyMetrics.bucketSnapBytes.Store(2048)
	proxyMetrics.bucketPollSuccess.Store(true)

	mRec := httptest.NewRecorder()
	metricsHandler().ServeHTTP(mRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := mRec.Body.String()

	for _, want := range []string{
		"xet_proxy_up 1",
		"xet_proxy_s3_enabled 1",
		`xet_proxy_http_requests_total{port="cas",method="GET",status_class="2xx"} 1`,
		`xet_proxy_http_requests_total{port="hub",method="GET",status_class="4xx"} 1`,
		`xet_proxy_http_errors_total{port="hub"} 1`,
		`xet_proxy_http_response_bytes_total{port="cas"} 5`,
		`xet_proxy_http_request_duration_seconds_count{port="cas"} 1`,
		`xet_proxy_snapshot_saves_total{target="proxycas",result="ok"} 1`,
		`xet_proxy_snapshot_saves_total{target="proxycas",result="skipped"} 1`,
		`xet_proxy_snapshot_last_size_bytes{target="proxycas"} 1024`,
		"xet_proxy_bucket_bytes 4096",
		"xet_proxy_bucket_snapshots_bytes 2048",
		"xet_proxy_bucket_poll_success 1",
		"go_goroutines ",
		"go_memstats_heap_inuse_bytes ",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing metric %q in:\n%s", want, body)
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

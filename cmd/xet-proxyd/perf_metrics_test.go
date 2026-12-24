package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/guilt/xet-server/internal/proxycas"
	"github.com/guilt/xet-server/internal/proxyhub"
)

type fakeDirtySnapshotter struct {
	dirty bool
	calls int
}

func (f *fakeDirtySnapshotter) IsDirty() bool { return f.dirty }
func (f *fakeDirtySnapshotter) Snapshot(path string) error {
	f.calls++
	return os.WriteFile(path, []byte("{}"), 0o644)
}

func TestSaveSnapshotsSkipsCleanTarget(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "snap.json")
	snap := &fakeDirtySnapshotter{dirty: true}
	targets := []snapshotTarget{{name: "test-dirty", path: path, snapshotter: snap}}

	before := proxyMetrics.snapshotDirtySkipped.Load()
	saveSnapshots(context.Background(), nil, targets)
	if snap.calls != 1 {
		t.Fatalf("expected 1 snapshot call when dirty, got %d", snap.calls)
	}

	snap.dirty = false
	saveSnapshots(context.Background(), nil, targets)
	if snap.calls != 1 {
		t.Fatalf("expected clean snapshot to be skipped, got %d calls", snap.calls)
	}
	if proxyMetrics.snapshotDirtySkipped.Load() <= before {
		t.Fatalf("expected snapshotDirtySkipped counter to increment")
	}
}

func TestMetricsHandlerExposesCacheUpstreamAndS3Metrics(t *testing.T) {
	origCAS := proxyMetrics.casStats
	origHub := proxyMetrics.hubStats
	defer func() {
		proxyMetrics.casStats = origCAS
		proxyMetrics.hubStats = origHub
	}()

	proxyMetrics.casStats = func() proxycas.CacheStats {
		return proxycas.CacheStats{XorbHits: 7, XorbMisses: 3, ReconHits: 5, ReconMisses: 2, ReconLiveFallbacks: 1, SingleflightShared: 4}
	}
	proxyMetrics.hubStats = func() proxyhub.CacheStats {
		return proxyhub.CacheStats{Hits: 11, Misses: 6, StaleFallbacks: 2, SingleflightShared: 8}
	}
	proxyMetrics.recordUpstream("cas_xorb", 15*time.Millisecond, nil)
	proxyMetrics.recordS3("get", 5*time.Millisecond, nil)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	metricsHandler().ServeHTTP(rec, req)
	body := rec.Body.String()

	for _, want := range []string{
		`xet_proxy_cache_hits_total{layer="cas_xorb"} 7`,
		`xet_proxy_cache_misses_total{layer="cas_xorb"} 3`,
		`xet_proxy_cache_hits_total{layer="hub"} 11`,
		`xet_proxy_cache_stale_fallbacks_total{layer="hub"} 2`,
		`xet_proxy_singleflight_shared_total{layer="cas"} 4`,
		`xet_proxy_singleflight_shared_total{layer="hub"} 8`,
		`xet_proxy_upstream_requests_total{kind="cas_xorb"}`,
		`xet_proxy_s3_requests_total{op="get"}`,
		`xet_proxy_snapshot_dirty_skipped_total`,
		`go_memstats_heap_inuse_bytes`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q", want)
		}
	}
}

package proxyhub

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCredentialFingerprintFastPathAndIsolation(t *testing.T) {
	r1 := httptest.NewRequest(http.MethodGet, "/", nil)
	r2 := httptest.NewRequest(http.MethodGet, "/", nil)
	r2.Header.Set("Authorization", "Bearer tok-a")
	r3 := httptest.NewRequest(http.MethodGet, "/", nil)
	r3.Header.Set("Authorization", "Bearer tok-b")

	fp1 := credentialFingerprint(r1)
	fp2 := credentialFingerprint(r2)
	fp3 := credentialFingerprint(r3)
	if fp1 == "" || fp1 == fp2 || fp2 == fp3 {
		t.Fatalf("unexpected fingerprints: %q %q %q", fp1, fp2, fp3)
	}
}

func TestSingleflightCoalescesConcurrentRepoInfo(t *testing.T) {
	var hits atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			close(started)
		}
		<-release
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":  "alice/m",
			"sha": "abc123",
		})
	}))
	defer upstream.Close()

	srv := New(upstream.URL, "http://localhost:8420")
	srv.CacheTTL = time.Minute
	var observed atomic.Int32
	srv.UpstreamObserver = func(kind string, dur time.Duration, err error) {
		if kind == "hub_repo_info" {
			observed.Add(1)
		}
	}

	const n = 6
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodGet, "/api/models/alice/m/revision/main", nil)
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Errorf("status = %d, body=%s", rec.Code, rec.Body.String())
			}
		}()
	}

	<-started
	time.Sleep(25 * time.Millisecond)
	close(release)
	wg.Wait()

	if got := hits.Load(); got != 1 {
		t.Fatalf("expected 1 upstream call, got %d", got)
	}
	if observed.Load() != 1 {
		t.Fatalf("expected 1 observed hub_repo_info call, got %d", observed.Load())
	}
	stats := srv.Stats()
	if stats.SingleflightShared == 0 {
		t.Fatalf("expected SingleflightShared > 0, got %+v", stats)
	}

	// Cached hit.
	req := httptest.NewRequest(http.MethodGet, "/api/models/alice/m/revision/main", nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("cached status = %d", rec.Code)
	}
	if got := srv.Stats().Hits; got < 1 {
		t.Fatalf("expected Hits >= 1, got %d", got)
	}
}

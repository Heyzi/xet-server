package proxycas

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guilt/xet-server/internal/hfclient"
	"github.com/guilt/xet-server/internal/merklehash"
	"github.com/guilt/xet-server/internal/reconwire"
	"github.com/guilt/xet-server/internal/storage/fsstore"
)

func TestSingleflightCoalescesConcurrentXorbMisses(t *testing.T) {
	xorbBytes, xorbHash := buildFooterlessXorb(t, [][]byte{[]byte("singleflight-xorb")})
	var upstreamHits atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if upstreamHits.Add(1) == 1 {
			close(started)
		}
		<-release
		w.WriteHeader(http.StatusOK)
		w.Write(xorbBytes)
	}))
	defer upstream.Close()

	store, err := fsstore.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := New(store)
	var observed atomic.Int32
	srv.UpstreamObserver = func(kind string, dur time.Duration, err error) {
		if kind == "cas_xorb" {
			observed.Add(1)
		}
	}

	const n = 8
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodGet, "/v1/xorbs/default/"+xorbHash.Hex(), nil)
			req = req.WithContext(WithCASClient(req.Context(), hfclient.NewCASClient(upstream.URL)))
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Errorf("status = %d, want 200: %s", rec.Code, rec.Body.String())
			}
			if !bytes.Equal(rec.Body.Bytes(), xorbBytes) {
				t.Errorf("body mismatch")
			}
		}()
	}

	<-started
	time.Sleep(25 * time.Millisecond)
	close(release)
	wg.Wait()

	if got := upstreamHits.Load(); got != 1 {
		t.Fatalf("expected 1 upstream xorb fetch, got %d", got)
	}
	stats := srv.Stats()
	if stats.SingleflightShared == 0 {
		t.Fatalf("expected SingleflightShared > 0, got %+v", stats)
	}
	if observed.Load() != 1 {
		t.Fatalf("expected 1 observed cas_xorb call, got %d", observed.Load())
	}

	// Next request should be a pure cache hit.
	req := httptest.NewRequest(http.MethodGet, "/v1/xorbs/default/"+xorbHash.Hex(), nil)
	req = req.WithContext(WithCASClient(req.Context(), hfclient.NewCASClient(upstream.URL)))
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("cached hit status = %d", rec.Code)
	}
	if got := srv.Stats().XorbHits; got < 1 {
		t.Fatalf("expected XorbHits >= 1, got %d", got)
	}
}

func TestFetchPresignedRangesRunsConcurrently(t *testing.T) {
	var inFlight atomic.Int32
	var maxInFlight atomic.Int32
	payload := []byte("0123456789abcdef")

	cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		time.Sleep(30 * time.Millisecond)
		inFlight.Add(-1)
		w.WriteHeader(http.StatusPartialContent)
		w.Write(payload)
	}))
	defer cdn.Close()

	store, err := fsstore.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := New(store)
	entries := []reconwire.FetchInfoEntry{
		{URL: cdn.URL + "/a", URLRange: reconwire.ByteRange{Start: 0, End: 15}},
		{URL: cdn.URL + "/b", URLRange: reconwire.ByteRange{Start: 16, End: 31}},
		{URL: cdn.URL + "/c", URLRange: reconwire.ByteRange{Start: 32, End: 47}},
	}
	parts, err := srv.fetchPresignedRanges(context.Background(), hfclient.NewCASClient(cdn.URL), merklehash.Hash{}.Hex(), entries)
	if err != nil {
		t.Fatal(err)
	}
	if len(parts) != 3 {
		t.Fatalf("got %d parts, want 3", len(parts))
	}
	if got := maxInFlight.Load(); got < 2 {
		t.Fatalf("expected concurrent presigned downloads (maxInFlight >= 2), got %d", got)
	}
}

func TestPresignedRangeLimits(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.(http.Flusher).Flush()
		w.Write([]byte("abcd"))
	}))
	defer server.Close()
	s := New(nil)
	for _, end := range []int64{-1, 2, 4, maxXorbBytes} {
		entries := []reconwire.FetchInfoEntry{{URL: server.URL, URLRange: reconwire.ByteRange{Start: 0, End: end}}}
		if _, err := s.fetchPresignedRanges(t.Context(), hfclient.NewCASClient(server.URL), "hash", entries); err == nil {
			t.Errorf("accepted end %d", end)
		}
	}
}

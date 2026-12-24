package proxyhub

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/guilt/xet-server/internal/storage/fsstore"
)

func TestDownloadStatsEndToEnd(t *testing.T) {
	payload := []byte("hello download metrics payload")
	sum := sha256.Sum256(payload)
	digest := hex.EncodeToString(sum[:])

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/org/model/resolve/main/file.bin":
			if r.Header.Get("If-None-Match") == strconv.Quote(digest) {
				w.WriteHeader(http.StatusNotModified)
				return
			}
			w.Header().Set("ETag", strconv.Quote(digest))
			w.Header().Set("X-Linked-Etag", strconv.Quote(digest))
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			_, _ = w.Write(payload)
		case "/org/model/resolve/main/gone.bin":
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer upstream.Close()

	srv := New(upstream.URL, "http://127.0.0.1:8420")
	srv.CacheTTL = time.Minute
	dir := t.TempDir()
	if err := srv.EnableDownloads(&fsstore.Store{Root: dir + "/store"}, dir+"/dl"); err != nil {
		t.Fatal(err)
	}

	// 1. First GET: miss -> cached via fsstore hardlink.
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/org/model/resolve/main/file.bin", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("first GET status = %d, want 200", rec.Code)
	}

	// 2. Second GET with Range: local hit.
	req := httptest.NewRequest(http.MethodGet, "/org/model/resolve/main/file.bin", nil)
	req.Header.Set("Range", "bytes=0-4")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusPartialContent {
		t.Fatalf("range GET status = %d, want 206", rec.Code)
	}

	// 3. Missing file: passthrough.
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/org/model/resolve/main/gone.bin", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("gone GET status = %d, want 404", rec.Code)
	}

	st := srv.DownloadStats()
	if got := st.Requests[DownloadSourceResolveGet][DownloadModeStream][DownloadOutcomeMiss]; got != 1 {
		t.Errorf("miss = %d, want 1", got)
	}
	if got := st.Requests[DownloadSourceResolveGet][DownloadModeStream][DownloadOutcomeHit]; got != 1 {
		t.Errorf("hit = %d, want 1", got)
	}
	if got := st.Requests[DownloadSourceResolveGet][DownloadModeStream][DownloadOutcomePassthrough]; got != 1 {
		t.Errorf("passthrough = %d, want 1", got)
	}
	if got := st.RangeRequests[DownloadSourceResolveGet][DownloadModeStream]; got != 1 {
		t.Errorf("rangeRequests = %d, want 1", got)
	}
	if got := st.Saves[SaveResultOKLink]; got != 1 {
		t.Errorf("saves[ok_link] = %d, want 1", got)
	}
	if got := st.BytesUpstreamCached; got != uint64(len(payload)) {
		t.Errorf("bytesUpstreamCached = %d, want %d", got, len(payload))
	}
	if got := st.BytesCacheRead; got != 5 {
		t.Errorf("bytesCacheRead = %d, want 5", got)
	}
}

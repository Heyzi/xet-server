package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guilt/xet-server/internal/casserver"
	"github.com/guilt/xet-server/internal/storage/s3store"
)

type testSnapshot string

func (s testSnapshot) Snapshot(path string) error { return os.WriteFile(path, []byte(s), 0600) }

func TestSnapshotTransfers(t *testing.T) {
	for _, method := range []string{"GET", "PUT"} {
		t.Run(method, func(t *testing.T) {
			var calls atomic.Int32
			both := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != method {
					t.Errorf("unexpected method %s", r.Method)
				}
				if method == "PUT" {
					b, err := io.ReadAll(r.Body)
					if err != nil || string(b) != filepath.Base(r.URL.Path) {
						t.Errorf("body %q: %v", b, err)
					}
				}
				switch calls.Add(1) {
				case 1:
					select {
					case <-both:
					case <-time.After(3 * time.Second):
						t.Error("transfers serialized")
					}
					w.WriteHeader(503)
				case 2:
					close(both)
				}
				if method == "GET" {
					io.WriteString(w, filepath.Base(r.URL.Path))
				}
			}))
			defer server.Close()
			store := s3store.New(server.URL, "bucket", "", "ak", "sk", "region")
			dir := t.TempDir()
			a, b := filepath.Join(dir, "cas"), filepath.Join(dir, "hub")
			if method == "GET" {
				if err := restoreSnapshots(t.Context(), store, a, b); err != nil {
					t.Fatal(err)
				}
				for _, path := range []string{a, b} {
					data, err := os.ReadFile(path)
					if err != nil || string(data) != filepath.Base(path) {
						t.Fatalf("restored %q: %v", data, err)
					}
				}
			} else if !saveSnapshots(t.Context(), store, []snapshotTarget{{"cas", a, testSnapshot("cas")}, {"hub", b, testSnapshot("hub")}}) {
				t.Fatal("save failed")
			}
			if calls.Load() != 3 {
				t.Fatal(calls.Load())
			}
		})
	}
}

func TestRestoreFailure(t *testing.T) {
	var status atomic.Int32
	status.Store(403)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(int(status.Load())) }))
	defer server.Close()
	store := s3store.New(server.URL, "bucket", "", "ak", "sk", "region")
	path := filepath.Join(t.TempDir(), "cas")
	if err := testSnapshot(`{"version":99}`).Snapshot(path); err != nil {
		t.Fatal(err)
	}
	if err := restoreSnapshots(t.Context(), store, path); err == nil {
		t.Fatal("ignored forbidden response")
	}
	if calls := forbiddenCalls(t, store, path); calls != 1 {
		t.Fatalf("expected 1 attempt on 403 without retries, got %d", calls)
	}
	if err := casserver.New(nil).LoadSnapshotStrict(path); err == nil {
		t.Fatal("accepted incompatible CAS index")
	}
	status.Store(404)
	if err := restoreSnapshots(t.Context(), store, path); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("stale snapshot")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := restoreSnapshots(ctx, store, path); err == nil {
		t.Fatal("ignored cancellation")
	}
}

func TestSaveSnapshotsSkipsUnchanged(t *testing.T) {
	var puts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		puts.Add(1)
		io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	store := s3store.New(server.URL, "bucket", "", "ak", "sk", "region")
	path := filepath.Join(t.TempDir(), "cas-dedup")
	targets := []snapshotTarget{{"cas", path, testSnapshot(`{"v":1}`)}}
	if !saveSnapshots(t.Context(), store, targets) {
		t.Fatal("first save failed")
	}
	if !saveSnapshots(t.Context(), store, targets) {
		t.Fatal("second save failed")
	}
	if puts.Load() != 1 {
		t.Fatalf("expected 1 PUT for unchanged snapshot, got %d", puts.Load())
	}
	targets[0].snapshotter = testSnapshot(`{"v":2}`)
	if !saveSnapshots(t.Context(), store, targets) {
		t.Fatal("third save failed")
	}
	if puts.Load() != 2 {
		t.Fatalf("expected 2 PUTs after change, got %d", puts.Load())
	}
}

func TestNewXorbStoreNormalizesPrefix(t *testing.T) {
	t.Setenv("S3_BUCKET", " my-bucket \n")
	t.Setenv("S3_ENDPOINT", "https://obs.example.com/")
	t.Setenv("S3_REGION", "ru-moscow-1")
	t.Setenv("S3_ACCESS_KEY_ID", "ak")
	t.Setenv("S3_SECRET_ACCESS_KEY", "sk")
	t.Setenv("S3_PREFIX", " xet ")
	t.Setenv("S3_SNAPSHOT_PREFIX", "")
	t.Setenv("S3_VIRTUAL_HOST", "true")

	xorbs, snaps, err := newXorbStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	xs, ok := xorbs.(*s3store.Store)
	if !ok {
		t.Fatalf("expected *s3store.Store, got %T", xorbs)
	}
	if xs.Bucket != "my-bucket" || xs.Prefix != "xet/" || !xs.VirtualHost {
		t.Fatalf("unexpected xorb store bucket=%q prefix=%q virtualHost=%v", xs.Bucket, xs.Prefix, xs.VirtualHost)
	}
	if snaps.Prefix != "xet/snapshots/" || !snaps.VirtualHost {
		t.Fatalf("unexpected snapshot prefix=%q virtualHost=%v", snaps.Prefix, snaps.VirtualHost)
	}
	if got := s3ObjectURL(snaps, "cas.json"); got != "https://my-bucket.obs.example.com/xet/snapshots/cas.json" {
		t.Fatalf("unexpected virtual-host URL %q", got)
	}
}

func forbiddenCalls(t *testing.T, _ *s3store.Store, path string) int32 {
	t.Helper()
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	defer server.Close()
	store := s3store.New(server.URL, "bucket", "", "ak", "sk", "region")
	if err := restoreSnapshots(t.Context(), store, path); err == nil {
		t.Fatal("expected forbidden error")
	}
	return calls.Load()
}

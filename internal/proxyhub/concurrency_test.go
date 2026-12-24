package proxyhub

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"
)

func TestDeniedHeadRevokesConcurrentFill(t *testing.T) {
	start, release := make(chan struct{}), make(chan struct{})
	var code atomic.Int32
	s := downloadsForTest(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if c := code.Load(); c != 0 {
			w.WriteHeader(int(c))
			return
		}
		if r.Method == "GET" {
			close(start)
			<-release
			io.WriteString(w, payload)
		}
	}))
	s.downloads.store = testBucket(t)
	const path = "/org/m/resolve/main/model.bin"
	done := make(chan int, 1)
	go func() { done <- requestFile(s, "GET", path, "Bearer a", "").Code }()
	select {
	case <-start:
	case <-time.After(4 * time.Second):
		t.Fatal("no GET")
	}
	code.Store(403)
	denied := requestFile(s, "HEAD", path, "Bearer a", "").Code
	close(release)
	first := <-done
	code.Store(503)
	next := requestFile(s, "GET", path, "Bearer a", "").Code
	t.Logf("HEAD=%d in-flight GET=%d later offline GET=%d", denied, first, next)
	if denied != 403 || first != 403 || next == 307 {
		t.Error("grant restored after denial")
	}
}

func TestRevalidationRenewsTTL(t *testing.T) {
	var heads atomic.Int32
	s := downloadsForTest(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "HEAD" && heads.Add(1) > 1 {
			w.WriteHeader(304)
			return
		}
		io.WriteString(w, payload)
	}))
	s.downloads.store = testBucket(t)
	s.CacheTTL = time.Second
	get := func() {
		if w := requestFile(s, "GET", "/org/m/resolve/main/x", "", ""); w.Code != 307 {
			t.Fatal(w.Code)
		}
	}
	get()
	path := s.indexPath(httptest.NewRequest("GET", "/org/m/resolve/main/x", nil), "/org/m/resolve/main/x")
	l, e := s.downloads.begin(path)
	e.Saved = time.Now().Add(-time.Hour)
	if err := l.publish(t.Context(), e, false); err != nil {
		t.Fatal(err)
	}
	l.end()
	for range 10 {
		get()
	}
	if heads.Load() != 2 {
		t.Errorf("HEADs=%d want 2", heads.Load())
	}
}

func TestParallelAliasesShareDigest(t *testing.T) {
	var gets, heads atomic.Int32
	release := make(chan struct{})
	s := downloadsForTest(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Linked-Etag", oid)
		w.Header().Set("X-Linked-Size", fmt.Sprint(len(payload)))
		if r.Method == "HEAD" && heads.Add(1) == 2 {
			close(release)
		}
		if r.Method == "GET" {
			gets.Add(1)
			select {
			case <-release:
			case <-time.After(time.Second):
			}
			io.WriteString(w, payload)
		}
	}))
	s.downloads.store = testBucket(t)
	done := make(chan int, 2)
	for _, ref := range []string{"main", "v1"} {
		go func() { done <- requestFile(s, "GET", "/org/m/resolve/"+ref+"/file", "", "").Code }()
	}
	for range 2 {
		if code := <-done; code != 307 {
			t.Errorf("status %d", code)
		}
	}
	if gets.Load() != 1 {
		t.Errorf("origin GETs=%d want 1", gets.Load())
	}
}

func TestCanceledWaiterReturnsImmediately(t *testing.T) {
	start, release := make(chan struct{}), make(chan struct{})
	s := downloadsForTest(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" {
			close(start)
			<-release
			io.WriteString(w, payload)
		}
	}))
	s.downloads.store = testBucket(t)
	const path = "/org/m/resolve/main/model.bin"
	done := make(chan int, 1)
	go func() { done <- requestFile(s, "GET", path, "", "").Code }()
	<-start
	ctx, cancel := context.WithCancel(t.Context())
	req := httptest.NewRequestWithContext(ctx, "GET", path, nil)
	w := httptest.NewRecorder()
	waiting := make(chan struct{})
	go func() { s.ServeHTTP(w, req); close(waiting) }()
	time.Sleep(30 * time.Millisecond)
	cancel()
	select {
	case <-waiting:
	case <-time.After(150 * time.Millisecond):
		t.Error("canceled caller still waiting on unrelated GET")
	}
	close(release)
	<-done
	<-waiting
	t.Log(w.Code)
}

func TestActionBudgetAndRevocation(t *testing.T) {
	var d downloadCache
	c := &d.actions
	path := t.TempDir() + "/index"
	l, _ := d.begin(path)
	defer l.end()
	for i := 0; i <= maxActions; i++ {
		c.add(fmt.Sprint(i), lfsAction{path: path}, l)
	}
	defer c.timer.Stop()
	if _, ok := c.get("0"); ok || len(c.items) != maxActions {
		t.Fatal("action limit")
	}
	d.revokeLFS(path)
	if c.add("late", lfsAction{path: path}, l) {
		t.Fatal("revoked action recreated")
	}
	if _, ok := c.get("1"); ok {
		t.Fatal("revoked action still available")
	}
}

func TestHotIndexAvoidsDiskReads(t *testing.T) {
	d := new(downloadCache)
	path := t.TempDir() + "/index"
	l, _ := d.begin(path)
	if err := l.publish(t.Context(), downloadEntry{Digest: oid}, true); err != nil {
		t.Fatal(err)
	}
	l.end()
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	l, e := d.begin(path)
	defer l.end()
	if e.Digest != oid {
		t.Fatal("entry was not retained")
	}
	d.invalidate(path)
	if err := l.publish(t.Context(), e, true); err == nil {
		t.Fatal("revoked generation published")
	}
}

func BenchmarkHotDownloadIndex(b *testing.B) {
	d := new(downloadCache)
	path := b.TempDir() + "/index"
	l, _ := d.begin(path)
	if err := l.publish(b.Context(), downloadEntry{Digest: oid}, true); err != nil {
		b.Fatal(err)
	}
	l.end()
	b.ReportAllocs()
	for b.Loop() {
		l, _ := d.begin(path)
		l.end()
	}
}

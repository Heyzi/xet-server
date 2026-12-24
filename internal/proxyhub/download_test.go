package proxyhub

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guilt/xet-server/internal/auth"
	"github.com/guilt/xet-server/internal/storage/fsstore"
	"github.com/guilt/xet-server/internal/storage/s3store"
)

func downloadsForTest(t *testing.T, h http.Handler) *Server {
	t.Helper()
	origin := httptest.NewServer(h)
	t.Cleanup(origin.Close)
	s := New(origin.URL, "")
	store, err := fsstore.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err = s.EnableDownloads(store, t.TempDir()); err != nil {
		t.Fatal(err)
	}
	return s
}

func requestFile(s *Server, method, path, token, span string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, nil)
	if token != "" {
		r.Header.Set("Authorization", token)
	}
	if span != "" {
		r.Header.Set("Range", span)
	}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

func TestDownloadRedirectRangeAndOffline(t *testing.T) {
	cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Error("credential reached CDN")
		}
		http.ServeContent(w, r, "file", time.Time{}, strings.NewReader("0123456789"))
	}))
	defer cdn.Close()
	var status atomic.Int32
	s := downloadsForTest(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if code := status.Load(); code != 0 {
			w.WriteHeader(int(code))
			return
		}
		http.Redirect(w, r, cdn.URL+"/signed", 302)
	}))
	const file = "/org/m/resolve/main/file"
	check := func(method, token, span string, code int, want string) {
		t.Helper()
		w := requestFile(s, method, file, token, span)
		if w.Code != code || w.Body.String() != want {
			t.Fatalf("%s %s: %d %q", method, span, w.Code, w.Body.String())
		}
	}
	check("GET", "Bearer a", "bytes=1-3", 206, "123")
	status.Store(503)
	check("GET", "Bearer a", "", 503, "")
	status.Store(0)
	check("GET", "Bearer a", "", 200, "0123456789")
	status.Store(503)
	check("GET", "Bearer a", "bytes=-3", 206, "789")
	check("GET", "Bearer a", "bytes=10-", 416, "")
	check("GET", "Bearer b", "", 503, "")
	s.NoCache = true
	check("GET", "Bearer a", "", 503, "")
	s.NoCache = false
	status.Store(403)
	check("GET", "Bearer a", "", 403, "")
	status.Store(503)
	check("GET", "Bearer a", "", 503, "")
}

func TestExplorer(t *testing.T) {
	var down atomic.Bool
	s := downloadsForTest(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if down.Load() {
			w.WriteHeader(503)
			return
		}
		if r.URL.Path != "/api/models/org/m/tree/main" {
			t.Errorf("path %s", r.URL.Path)
		}
		io.WriteString(w, `[{"type":"file","path":"weights/a #.bin","size":2048},{"type":"file","path":"<script>.txt","size":5}]`)
	}))
	page := func(path string) string { return requestFile(s, "GET", path, "", "").Body.String() }
	html := page("/?repo=org/m")
	if !strings.Contains(html, "weights") || strings.Contains(html, "<script>") || !strings.Contains(html, "&lt;script&gt;") {
		t.Fatal(html)
	}
	down.Store(true)
	if !strings.Contains(page("/"), "org/m") {
		t.Fatal("missing model")
	}
	if strings.Contains(requestFile(s, "GET", "/", "Bearer other", "").Body.String(), "org/m") {
		t.Fatal("another user's model")
	}
	html = page("/?repo=org/m&dir=weights")
	if !strings.Contains(html, "/org/m/resolve/main/weights/a%20%23.bin") || !strings.Contains(html, "2 KiB") {
		t.Fatal(html)
	}
	if requestFile(s, "GET", "/?repo=../bad", "", "").Code != 400 {
		t.Fatal("unsafe name")
	}
}

const payload = "test model weights"

var oid = fmt.Sprintf("%x", sha256.Sum256([]byte(payload)))

func lfsOrigin(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/vnd.git-lfs+json")
	fmt.Fprintf(w, `{"transfer":"basic","objects":[{"oid":"%s","size":%d,"actions":{"download":{"href":"http://%s/content","header":{"X-Key":"signed"}}}}]}`, oid, len(payload), r.Host)
}

func TestLFSDownload(t *testing.T) {
	var offline, corrupt atomic.Bool
	corrupt.Store(true)
	s := downloadsForTest(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if offline.Load() {
			w.WriteHeader(503)
			return
		}
		if r.URL.Path == "/content" {
			if r.Header.Get("X-Key") != "signed" {
				t.Error("missing action header")
			}
			if corrupt.Load() {
				io.WriteString(w, "bad")
				return
			}
			io.WriteString(w, payload)
			return
		}
		lfsOrigin(w, r)
	}))
	batch := func(token string) batchObject {
		data := fmt.Sprintf(`{"operation":"download","objects":[{"oid":"%s","size":%d}]}`, oid, len(payload))
		r := httptest.NewRequest("POST", "/org/m.git/info/lfs/objects/batch", strings.NewReader(data))
		r.Header.Set("Authorization", token)
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		var b struct{ Objects []batchObject }
		if err := json.Unmarshal(w.Body.Bytes(), &b); err != nil || len(b.Objects) != 1 {
			t.Fatal(w.Body.String())
		}
		return b.Objects[0]
	}
	fetch := func(o batchObject) string {
		var a struct {
			Href   string
			Header map[string]string
		}
		if err := json.Unmarshal(o.Actions["download"], &a); err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequest("GET", a.Href, nil)
		if !strings.HasPrefix(r.URL.Path, "/_lfs/") {
			t.Fatal(a.Href)
		}
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		if w.Code != 404 {
			t.Fatal("unprotected action")
		}
		for k, v := range a.Header {
			r.Header.Set(k, v)
		}
		w = httptest.NewRecorder()
		s.ServeHTTP(w, r)
		return w.Body.String()
	}
	fetch(batch("Basic a"))
	offline.Store(true)
	if batch("Basic a").Error == nil {
		t.Fatal("cached corrupt object")
	}
	corrupt.Store(false)
	offline.Store(false)
	if fetch(batch("Basic a")) != payload {
		t.Fatal("online")
	}
	offline.Store(true)
	if fetch(batch("Basic a")) != payload || batch("Basic b").Error == nil {
		t.Fatal("offline isolation")
	}
}

func TestGitCloneLFS(t *testing.T) {
	if _, err := exec.LookPath("git-lfs"); err != nil {
		t.Skip("requires git-lfs")
	}
	root := t.TempDir()
	git := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = root
		cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1", "GIT_TERMINAL_PROMPT=0", "HOME="+root)
		data, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %s %v", args, data, err)
		}
		return strings.TrimSpace(string(data))
	}
	backend := filepath.Join(git("--exec-path"), "git-http-backend")
	if _, err := os.Stat(backend); err != nil {
		t.Skip(err)
	}
	git("init", "-q", "org/m.git")
	repo := filepath.Join(root, "org/m.git")
	for name, data := range map[string]string{".gitattributes": "*.bin filter=lfs diff=lfs merge=lfs -text\n", "model.bin": fmt.Sprintf("version https://git-lfs.github.com/spec/v1\noid sha256:%s\nsize %d\n", oid, len(payload))} {
		if err := os.WriteFile(filepath.Join(repo, name), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	git("-C", repo, "add", ".")
	git("-C", repo, "-c", "user.name=test", "-c", "user.email=test@example.invalid", "commit", "-qm", "fixture")
	handler := &cgi.Handler{Path: backend, Dir: root, Env: []string{"GIT_PROJECT_ROOT=" + root, "GIT_HTTP_EXPORT_ALL=1"}}
	s := downloadsForTest(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/org/m.git/info/lfs/objects/batch":
			lfsOrigin(w, r)
		case "/content":
			io.WriteString(w, payload)
		default:
			handler.ServeHTTP(w, r)
		}
	}))
	s.downloads.store = testBucket(t)
	ts := httptest.NewServer(s)
	defer ts.Close()
	git("-c", "filter.lfs.process=git-lfs filter-process", "-c", "filter.lfs.required=true", "clone", ts.URL+"/org/m.git", "out")
	b, err := os.ReadFile(filepath.Join(root, "out/model.bin"))
	if err != nil || !bytes.Equal(b, []byte(payload)) {
		t.Fatalf("clone %q %v", b, err)
	}
}

func testBucket(t *testing.T) *s3store.Store {
	var saved atomic.Pointer[[]byte]
	bucket := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/bucket/cache/blob-"+oid || (r.Method != "GET" && r.Header.Get("Authorization") == "") {
			t.Errorf("bad S3 request %s", r.URL.Path)
		}
		if r.Method == "GET" && (r.URL.Query().Get("X-Amz-Signature") == "" || r.Header.Get("Authorization") != "" || r.URL.Query().Get("X-Amz-Expires") != "3600") {
			t.Error("expected direct client GET with presigned URL")
		}
		switch r.Method {
		case "PUT":
			data, err := io.ReadAll(r.Body)
			if err != nil || string(data) != payload {
				t.Errorf("upload %q %v", data, err)
			}
			saved.Store(&data)
		default:
			if data := saved.Load(); data != nil {
				http.ServeContent(w, r, "file", time.Time{}, bytes.NewReader(*data))
			} else {
				http.NotFound(w, r)
			}
		}
	}))
	t.Cleanup(bucket.Close)
	return s3store.New(bucket.URL, "bucket", "cache/", "id", "key", "region")
}

func TestDownloadS3Restart(t *testing.T) {
	store := testBucket(t)
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Repo-Commit", strings.Repeat("a", 40))
		io.WriteString(w, payload)
	}))
	defer origin.Close()
	dir := t.TempDir()
	start := func() *Server {
		s := New(origin.URL, "")
		if err := s.EnableDownloads(store, dir); err != nil {
			t.Fatal(err)
		}
		return s
	}
	const file = "/org/m/resolve/main/model.bin"
	check := func(s *Server) {
		t.Helper()
		w := requestFile(s, "GET", file, "", "bytes=5-9")
		if w.Code != 307 || w.Body.Len() != 0 || !strings.HasPrefix(w.Header().Get("Location"), store.Endpoint+"/bucket/cache/blob-"+oid+"?") {
			t.Fatalf("expected S3 redirect, got %d %v %q", w.Code, w.Header(), w.Body.String())
		}
		req, _ := http.NewRequest("GET", w.Header().Get("Location"), nil)
		req.Header.Set("Range", "bytes=5-9")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != 206 || string(b) != "model" || resp.Header.Get("Content-Range") != "bytes 5-9/18" {
			t.Fatalf("client GET %d %q %v", resp.StatusCode, b, err)
		}
	}
	check(start())
	origin.Close()
	s := start()
	check(s)
	if w := requestFile(s, "HEAD", file, "", ""); w.Code != 200 || w.Header().Get("Content-Length") != "18" {
		t.Fatalf("HEAD %d %v", w.Code, w.Header())
	}
}

func TestPresignedDownloadsShareObject(t *testing.T) {
	var gets atomic.Int32
	var denied atomic.Bool
	s := downloadsForTest(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if denied.Load() {
			w.WriteHeader(403)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/objects/batch") {
			lfsOrigin(w, r)
			return
		}
		if r.Method == "GET" {
			gets.Add(1)
		}
		if r.Header.Get("Range") != "" {
			t.Error("partial cache fill")
		}
		if strings.Contains(r.URL.Path, "/alias/") {
			w.Header().Set("X-Linked-Etag", oid)
			w.Header().Set("X-Linked-Size", "18")
		}
		w.Header().Set("ETag", `"original"`)
		w.Header().Set("Content-Length", fmt.Sprint(len(payload)))
		io.WriteString(w, payload)
	}))
	store := testBucket(t)
	s.downloads.store = store
	file := "/org/m/resolve/main/model.bin"
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			w := requestFile(s, "GET", file, "", "bytes=1-2")
			if w.Code != 307 || w.Body.Len() != 0 {
				t.Errorf("status %d %q", w.Code, w.Body.String())
			}
		})
	}
	wg.Wait()
	if w := requestFile(s, "GET", file, "", ""); w.Code != 307 {
		t.Fatalf("warm %d", w.Code)
	}
	if w := requestFile(s, "GET", "/org/m/resolve/alias/model.bin", "", ""); w.Code != 307 {
		t.Fatalf("alias %d", w.Code)
	}
	batch := func() string {
		req := httptest.NewRequest("POST", "/org/m.git/info/lfs/objects/batch", strings.NewReader(`{"operation":"download","transfers":["xet","basic"],"objects":[{"oid":"`+oid+`","size":18}]}`))
		w := httptest.NewRecorder()
		s.ServeHTTP(w, req)
		return w.Body.String()
	}
	var b struct{ Objects []batchObject }
	if err := json.Unmarshal([]byte(batch()), &b); err != nil {
		t.Fatal(err)
	}
	var action struct {
		Href   string
		Header map[string]string
	}
	if err := json.Unmarshal(b.Objects[0].Actions["download"], &action); err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("GET", action.Href, nil)
	for k, v := range action.Header {
		r.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	if w.Code != 307 || !strings.Contains(batch(), "X-Amz-Signature=") || gets.Load() != 1 {
		t.Fatalf("status %d, origin downloads %d", w.Code, gets.Load())
	}
	denied.Store(true)
	if w := requestFile(s, "GET", file, "", ""); w.Code != 403 || w.Header().Get("Location") != "" {
		t.Fatalf("denied %d", w.Code)
	}
}

func TestS3FailureDoesNotRelay(t *testing.T) {
	bucket := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) }))
	defer bucket.Close()
	s := downloadsForTest(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, payload) }))
	s.downloads.store = s3store.New(bucket.URL, "bucket", "cache/", "id", "key", "region")
	w := requestFile(s, "GET", "/org/m/resolve/main/file", "", "")
	if w.Code != 502 || strings.Contains(w.Body.String(), payload) || w.Header().Get("Location") != "" {
		t.Fatalf("failed S3 %d %q", w.Code, w.Body.String())
	}
}

func TestExplorerStaticAuth(t *testing.T) {
	s := downloadsForTest(t, http.NotFoundHandler())
	s.SetAuthenticator(auth.NewStaticTokenAuth("secret"))
	if w := requestFile(s, "GET", "/", "", ""); w.Code != 401 || w.Header().Get("WWW-Authenticate") == "" {
		t.Fatal(w.Code)
	}
	r := httptest.NewRequest("GET", "/", nil)
	r.SetBasicAuth("user", "secret")
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	if w.Code != 200 {
		t.Fatal(w.Code)
	}
}

func TestExplorerRevisionInput(t *testing.T) {
	s := downloadsForTest(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/models/org/m/tree/v2" {
			t.Errorf("path %s", r.URL.Path)
		}
		io.WriteString(w, `[{"type":"file","path":"model.bin","size":12}]`)
	}))
	page := requestFile(s, "GET", "/?repo=org/m%40v2", "", "").Body.String()
	if strings.Count(page, "<input") != 1 || !strings.Contains(page, "/org/m/resolve/v2/model.bin") || !strings.Contains(page, "org/m@v2") {
		t.Fatal(page)
	}
}

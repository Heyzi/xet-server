package proxyhub

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/guilt/xet-server/internal/hfclient"
	"github.com/guilt/xet-server/internal/hubserver"
	"github.com/guilt/xet-server/internal/singleflight"
	"github.com/guilt/xet-server/internal/storage"
	"github.com/guilt/xet-server/internal/storage/fsstore"
	"github.com/guilt/xet-server/internal/storage/s3store"
)

var downloadCopyBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 256*1024)
		return &b
	},
}

func copyPooled(dst io.Writer, src io.Reader) (int64, error) {
	bp := downloadCopyBufPool.Get().(*[]byte)
	defer downloadCopyBufPool.Put(bp)
	return io.CopyBuffer(dst, src, *bp)
}

type downloadCache struct {
	store   storage.Store
	dir     string
	actions actionCache
	index   [64]indexShard
	blobs   singleflight.Group[downloadEntry]
	fills   singleflight.Group[fillResult]
}

type downloadEntry struct {
	ObjectKey                 string `json:",omitempty"`
	Digest                    string
	Size                      int64
	ETag, Commit, ContentType string
	Saved                     time.Time
}

func (e downloadEntry) objectKey() string {
	if strings.HasPrefix(e.ObjectKey, "stream-") && !strings.ContainsAny(e.ObjectKey, "/?#%") {
		return e.ObjectKey
	}
	return "blob-" + e.Digest
}

func (s *Server) EnableDownloads(store storage.Store, dir string) error {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	s.downloads = &downloadCache{store: store, dir: dir}
	return nil
}

func (s *Server) indexPath(r *http.Request, resource string) string {
	if s.NoCache || s.downloads == nil {
		return ""
	}
	key := sha256.Sum256([]byte(cacheKey(s.Hub.HubBaseURL, credentialFingerprint(r), resource)))
	return filepath.Join(s.downloads.dir, hex.EncodeToString(key[:])+".json")
}

func readEntry(path string) (e downloadEntry) {
	if path != "" {
		b, err := os.ReadFile(path)
		if err == nil && json.Unmarshal(b, &e) == nil && validDigest(e.Digest) && e.Size >= 0 {
			return e
		}
	}
	return downloadEntry{}
}

func validDigest(v string) bool {
	if len(v) != 64 {
		return false
	}
	_, err := hex.DecodeString(v)
	return err == nil
}

func (s *Server) cachedHead(w http.ResponseWriter, r *http.Request) bool {
	l, e := s.downloads.begin(s.indexPath(r, r.URL.EscapedPath()))
	defer l.end()
	return s.serveEntry(w, r, e, DownloadSourceResolveHead, DownloadOutcomeStale)
}

func (s *Server) serveEntry(w http.ResponseWriter, r *http.Request, e downloadEntry, src DownloadSource, outcome DownloadOutcome) bool {
	if e.Digest == "" {
		return false
	}
	start, end, partial, err := hubserver.ParseLFSRange(r.Header.Get("Range"), e.Size)
	if err != nil {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", e.Size))
		w.WriteHeader(416)
		s.dlMetrics.requests[src][DownloadModeStream][DownloadOutcomeRangeInvalid].Add(1)
		return true
	}
	n := e.Size
	if partial {
		n = end - start + 1
	}
	key := "blob-" + e.Digest
	var body io.ReadCloser
	if r.Method != http.MethodHead {
		if partial {
			body, err = s.downloads.store.GetRange(r.Context(), key, start, n)
		} else {
			body, err = s.downloads.store.Get(r.Context(), key)
		}
		if err != nil {
			return false
		}
		defer body.Close()
	}
	h := w.Header()
	h.Set("Accept-Ranges", "bytes")
	h.Set("Content-Length", strconv.FormatInt(n, 10))
	h.Set("ETag", e.ETag)
	if e.Commit != "" {
		h.Set("X-Repo-Commit", e.Commit)
	}
	if e.ContentType != "" {
		h.Set("Content-Type", e.ContentType)
	}
	if partial {
		h.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, e.Size))
		w.WriteHeader(206)
	}
	if body != nil {
		written, _ := copyPooled(w, io.LimitReader(body, n))
		if written > 0 {
			s.dlMetrics.bytesCacheRead.Add(uint64(written))
		}
	}
	s.cacheHits.Add(1)
	s.dlMetrics.requests[src][DownloadModeStream][outcome].Add(1)
	return true
}

// Only the origin gets the caller's credentials. CDN URLs carry their own signature.
func (s *Server) send(req *http.Request) (*http.Response, error) {
	client := s.Hub.HTTP
	if client == nil {
		client = http.DefaultClient
	}
	var commit, linked string
	c := *client
	c.CheckRedirect = func(next *http.Request, via []*http.Request) error {
		if len(via) >= 10 {
			return http.ErrUseLastResponse
		}
		if len(via) == 1 && next.Response != nil {
			commit = next.Response.Header.Get("X-Repo-Commit")
			linked = next.Response.Header.Get("X-Linked-Etag")
		}
		prev := via[0].URL
		if next.URL.Host != prev.Host || next.URL.Scheme != prev.Scheme {
			if req.Method == http.MethodHead {
				return http.ErrUseLastResponse
			}
			next.Header = http.Header{}
			for _, k := range []string{"Range", "Accept-Encoding"} {
				if v := via[0].Header.Get(k); v != "" {
					next.Header.Set(k, v)
				}
			}
		}
		return nil
	}
	resp, err := c.Do(req)
	if err == nil {
		if commit != "" {
			resp.Header.Set("X-Repo-Commit", commit)
		}
		if linked != "" {
			resp.Header.Set("X-Linked-Etag", linked)
		}
	}
	return resp, err
}

func (s *Server) downloadWithSource(w http.ResponseWriter, r *http.Request, a *lfsAction, src DownloadSource) {
	path := s.indexPath(r, r.URL.EscapedPath())
	target := s.Hub.HubBaseURL + r.URL.RequestURI()
	headers := http.Header{}
	if v := r.Header.Get("Authorization"); v != "" {
		headers.Set("Authorization", v)
	}
	if a != nil {
		path, target, headers = a.path, a.href, a.headers.Clone()
	}
	l, e := s.downloads.begin(path)
	defer l.end()
	// A batch denial may have revoked the action before we acquired the lease.
	if a != nil {
		if _, ok := s.downloads.actions.get(r.Header.Get("X-Lfs-Action")); !ok {
			http.NotFound(w, r)
			return
		}
	}
	hasRange := r.Header.Get("Range") != ""
	w.Header().Set("Content-Disposition", "attachment")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if path != "" && r.Method == http.MethodGet {
		if signer, ok := s.downloads.store.(storage.URLPresigner); ok {
			if hasRange {
				s.dlMetrics.rangeRequests[src][DownloadModePresign].Add(1)
			}
			s.signedDownload(w, r, signer, l, e, target, headers, a, src)
			return
		}
	}
	if hasRange {
		s.dlMetrics.rangeRequests[src][DownloadModeStream].Add(1)
	}
	if e.fresh(a, s.CacheTTL) && s.serveEntry(w, r, e, src, DownloadOutcomeHit) {
		return
	}
	if path != "" && r.Method == http.MethodGet {
		release, err := storage.AcquireTransfer(r.Context())
		if err != nil {
			return
		}
		defer release()
	}
	if target == "" {
		s.dlMetrics.requests[src][DownloadModeStream][DownloadOutcomeError].Add(1)
		http.NotFound(w, r)
		return
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, target, nil)
	if err != nil {
		s.dlMetrics.requests[src][DownloadModeStream][DownloadOutcomeError].Add(1)
		w.WriteHeader(502)
		return
	}
	req.Header = headers
	req.Header.Set("Accept-Encoding", "identity")
	if hasRange {
		req.Header.Set("Range", r.Header.Get("Range"))
	}
	if e.ETag != "" && a == nil {
		req.Header.Set("If-None-Match", e.ETag)
	}
	start := time.Now()
	resp, err := s.send(req)
	s.observeUpstream("hub_download", start, err)
	if err != nil {
		if !l.valid() || !s.serveEntry(w, r, e, src, DownloadOutcomeStale) {
			s.dlMetrics.requests[src][DownloadModeStream][DownloadOutcomeError].Add(1)
			http.Error(w, "download unavailable", 502)
		}
		return
	}
	defer resp.Body.Close()
	if e.matches(resp) {
		e.Saved = time.Now()
		if err := l.publish(r.Context(), e, false); err != nil {
			w.WriteHeader(403)
			return
		}
		if s.serveEntry(w, r, e, src, DownloadOutcomeRevalidated) {
			return
		}
	}
	if resp.StatusCode == 304 {
		w.WriteHeader(502)
		return
	}
	if resp.StatusCode >= 500 && l.valid() && s.serveEntry(w, r, e, src, DownloadOutcomeStale) {
		return
	}
	if path != "" && (resp.StatusCode == 401 || resp.StatusCode == 403 || resp.StatusCode == 404) {
		if s.downloads.invalidate(path) {
			s.dlMetrics.invalidations[src].Add(1)
		}
	}
	for _, k := range []string{"Content-Type", "Content-Length", "Content-Range", "Accept-Ranges", "ETag", "Last-Modified", "X-Repo-Commit", "X-Error-Code", "WWW-Authenticate"} {
		if v := resp.Header.Get(k); v != "" {
			w.Header().Set(k, v)
		}
	}
	if path == "" || resp.StatusCode != 200 || r.Method != http.MethodGet || resp.Header.Get("Content-Range") != "" {
		w.WriteHeader(resp.StatusCode)
		n, _ := copyPooled(w, resp.Body)
		if n > 0 {
			s.dlMetrics.bytesUpstreamPassthrough.Add(uint64(n))
		}
		s.dlMetrics.requests[src][DownloadModeStream][DownloadOutcomePassthrough].Add(1)
		return
	}
	s.cacheMisses.Add(1)
	s.dlMetrics.requests[src][DownloadModeStream][DownloadOutcomeMiss].Add(1)
	saved, err := s.saveDownload(r, resp, a, w, false)
	if err == nil {
		err = l.publish(r.Context(), saved, true)
	}
	if err != nil {
		slog.Warn("cache download", "error", err)
	}
}

func (s *Server) saveDownload(r *http.Request, resp *http.Response, a *lfsAction, stream io.Writer, checked bool) (downloadEntry, error) {
	var e downloadEntry
	expected := strings.Trim(resp.Header.Get("X-Linked-Etag"), "\"")
	if a != nil {
		expected = a.oid
	} else if !strings.Contains(r.URL.Path, "/resolve/") && strings.Contains(r.URL.Path, "/objects/") {
		expected = filepath.Base(r.URL.Path)
	}
	if store, ok := s.downloads.store.(*s3store.Store); ok {
		if !validDigest(expected) {
			expected = ""
		}
		size := resp.ContentLength
		if a != nil {
			size = a.size
		}
		put := store.PutDownload
		if checked {
			put = store.PutDownloadUnchecked
		}
		key, digest, n, err := put(r.Context(), resp.Body, size, strings.ToLower(expected))
		if n > 0 {
			s.dlMetrics.bytesUpstreamCached.Add(uint64(n))
		}
		if err != nil {
			switch {
			case errors.Is(err, storage.ErrSizeMismatch):
				s.dlMetrics.saves[SaveResultSizeMismatch].Add(1)
			case errors.Is(err, storage.ErrContentMismatch):
				s.dlMetrics.saves[SaveResultContentMismatch].Add(1)
			default:
				s.dlMetrics.saves[SaveResultError].Add(1)
			}
			return e, err
		}
		s.dlMetrics.saves[SaveResultOKS3Stream].Add(1)
		return entryFor(resp, key, digest, n), nil
	}
	f, err := os.CreateTemp(s.downloads.dir, "part-")
	if err != nil {
		s.dlMetrics.saves[SaveResultError].Add(1)
		if stream != nil {
			n, _ := io.Copy(stream, resp.Body)
			if n > 0 {
				s.dlMetrics.bytesUpstreamPassthrough.Add(uint64(n))
			}
		}
		return e, err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	h := sha256.New()
	dst := io.MultiWriter(h, f)
	if stream != nil {
		dst = io.MultiWriter(stream, dst)
	}
	n, err := copyPooled(dst, resp.Body)
	if n > 0 {
		s.dlMetrics.bytesUpstreamCached.Add(uint64(n))
	}
	if err != nil {
		s.dlMetrics.saves[SaveResultError].Add(1)
		return e, err
	}
	if resp.ContentLength >= 0 && n != resp.ContentLength {
		s.dlMetrics.saves[SaveResultSizeMismatch].Add(1)
		return e, storage.ErrSizeMismatch
	}
	digest := hex.EncodeToString(h.Sum(nil))
	if (validDigest(expected) && !strings.EqualFold(expected, digest)) || (a != nil && a.size != n) {
		s.dlMetrics.saves[SaveResultContentMismatch].Add(1)
		return e, storage.ErrContentMismatch
	}
	e = entryFor(resp, "", digest, n)
	key := "blob-" + digest
	fs, local := s.downloads.store.(*fsstore.Store)
	saveResult := SaveResultOKPut
	if local && fs.LinkFile(key, f.Name()) == nil {
		saveResult = SaveResultOKLink
	} else {
		if _, err = f.Seek(0, 0); err == nil {
			_, err = s.downloads.store.Put(r.Context(), key, f, n)
		}
	}
	if err != nil {
		s.dlMetrics.saves[SaveResultError].Add(1)
	} else {
		s.dlMetrics.saves[saveResult].Add(1)
	}
	return e, err
}

func transient(err error) bool {
	var status *hfclient.StatusError
	return !errors.As(err, &status) || status.Status >= 500
}

func writeIndexTemp(path string, v any) (string, error) {
	f, err := os.CreateTemp(filepath.Dir(path), ".index-*")
	if err != nil {
		return "", err
	}
	err = json.NewEncoder(f).Encode(v)
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		os.Remove(f.Name())
		return "", err
	}
	return f.Name(), nil
}

func writeIndex(path string, v any) error {
	tmp, err := writeIndexTemp(path, v)
	if err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return err
	}
	return nil
}

func entryFor(resp *http.Response, key, digest string, n int64) downloadEntry {
	e := downloadEntry{Digest: digest, Size: n, ETag: resp.Header.Get("ETag"), Commit: resp.Header.Get("X-Repo-Commit"), ContentType: resp.Header.Get("Content-Type"), Saved: time.Now()}
	if key != "blob-"+digest {
		e.ObjectKey = key
	}
	if e.ETag == "" {
		e.ETag = strconv.Quote(digest)
	}
	return e
}

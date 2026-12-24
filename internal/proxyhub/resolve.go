package proxyhub

// HEAD negotiates Xet. Direct HTTP GET uses download.go.
import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/guilt/xet-server/internal/auth"
	"github.com/guilt/xet-server/internal/hfclient"
	"github.com/guilt/xet-server/internal/hubserver"
)

// handleResolve serves one file's resolve metadata. repoType comes from
// the request URL's own prefix (see parseResolvePath): "model" for a bare
// /{repo_id}/resolve/... path, "dataset"/"space" for the prefixed shapes.
// It is threaded into BOTH the upstream call (the real Hub 404s a dataset
// resolved at the model URL) and every Embedded Ingest*/Has* call, which
// key their state by repoType - mixing types there would look up the
// wrong revisionState.
func (s *Server) handleResolve(w http.ResponseWriter, r *http.Request, repoType, repoID, revision, filename string) {
	credFP := credentialFingerprint(r)
	key := cacheKey(repoType, repoID, revision, filename, credFP)
	cred := auth.CredentialFromRequest(r)

	if s.NoCache {
		info, err := s.Hub.Resolve(r.Context(), cred, repoType, repoID, revision, filename)
		if err != nil {
			writeUpstreamError(w, err)
			return
		}
		if info.XetHash == "" {
			s.relayHubLive(w, r)
			return
		}
		writeResolveHeaders(w, r, repoType, repoID, revision, info)
		return
	}

	// A completed tree listing already carries every file's Xet hash and
	// size, and handleListTree ingests both into Embedded. Use that snapshot
	// to answer resolves directly instead of making one upstream HEAD per
	// file. Without this, a large repo (a 248k-file speech dataset, for
	// example) issues one resolve HEAD per file, which both wastes round
	// trips and trips Hugging Face's rate limiter; the resulting upstream
	// failures then fell back to an incomplete cached entry and surfaced as
	// spurious 404s. The tree key includes the caller credential, and the
	// tree is scoped to the same repo/revision, so serving from it cannot
	// cross principals or revisions.
	treeKey := cacheKey(repoType, repoID, revision, credFP)
	_, treeKnown, _ := s.treeFreshness.Get(treeKey, -1)
	if (s.resolveFreshness.Fresh(key, s.CacheTTL) || treeKnown) && s.Embedded.HasResolvableFile(repoType, repoID, revision, filename) {
		s.cacheHits.Add(1)
		s.Embedded.ServeHTTP(w, r)
		return
	}
	s.cacheMisses.Add(1)

	info, err, shared := s.resolveFlight.DoContext(r.Context(), key, func(ctx context.Context) (*hfclient.ResolveInfo, error) {
		r := r.WithContext(ctx)
		// Read before the upstream call: a newer commit published by
		// another request meanwhile must not be replaced by this answer.
		base, _, baseErr := s.Embedded.RevisionGeneration(ctx, repoType, repoID, revision)
		callCtx, cancel := s.callContext(r)
		defer cancel()
		start := time.Now()
		res, err := s.Hub.Resolve(callCtx, cred, repoType, repoID, revision, filename)
		s.observeUpstream("hub_resolve", start, err)
		if err != nil {
			return nil, err
		}
		if res.XetHash != "" {
			if baseErr != nil {
				return res, baseErr
			}
			hash := parseXetHashHex(res.XetHash)
			file := hubserver.FileRef{Path: filename, SHA256Hex: trimQuotes(res.ETag), Size: res.LinkedSize, XetHash: hash}
			if _, err := s.Embedded.PublishRevision(ctx, repoType, repoID, revision, hubserver.RevisionObservation{
				CommitOID:      res.RepoCommit,
				BaseGeneration: base,
				Files:          []hubserver.FileRef{file},
			}); err != nil {
				if !errors.Is(err, hubserver.ErrRevisionConflict) {
					slog.Warn("cache resolve", "error", err)
				}
				return res, err
			}
			s.recordFileSize(hash, res.LinkedSize)
			s.resolveFreshness.MarkFresh(key)
		}
		return res, err
	})
	if shared {
		s.singleflightShared.Add(1)
	}
	if err != nil {
		if info != nil && info.XetHash != "" {
			writeResolveHeaders(w, r, repoType, repoID, revision, info)
			return
		}
		if !transient(err) && s.downloads != nil {
			if s.downloads.invalidate(s.indexPath(r, r.URL.EscapedPath())) {
				s.dlMetrics.invalidations[DownloadSourceResolveHead].Add(1)
			}
			writeUpstreamError(w, err)
			return
		}
		if transient(err) && s.cachedHead(w, r) {
			return
		}
		// Only this credential's own prior successful fetch may back a
		// stale serve - see handleRepoInfo's identical note.
		_, known, _ := s.resolveFreshness.Get(key, -1)
		if !isAuthFailure(err) && (known || treeKnown || (s.downloads == nil && !s.Embedded.HasMetaStore())) && s.Embedded.HasFile(repoType, repoID, revision, filename) {
			s.staleFallbacks.Add(1)
			s.Embedded.ServeHTTP(w, r)
			return
		}
		writeUpstreamError(w, err)
		return
	}

	// A file with no X-Xet-Hash upstream is NOT a Xet file (e.g. a small
	// inline blob like a repo's README.md or .gitattributes). Embedded's
	// resolve handler can only serve Xet files - it answers via the CAS
	// reconstruction data keyed by the Xet hash, and this proxy's
	// XetHashForSHA256 bridge reports "unknown" for everything else - so
	// serving from Embedded would 404 (exactly the bigcode/the-stack-v2
	// failure on resolve/main/.gitattributes after the directory fix).
	// These files are tiny metadata blobs; relay them live from the real
	// Hub instead, and never ingest them into Embedded (so the cached
	// path above can't later hand back a CAS-backed 404). Real Xet files
	// keep the fetch-and-cache path below.
	if info.XetHash == "" {
		s.relayHubLive(w, r)
		return
	}

	// A concurrent publication of another commit can replace the file rows
	// between the publication above and this read. Answer from the
	// upstream response instead of a spurious 404.
	fw := &notFoundFallbackWriter{w: w, header: make(http.Header)}
	s.Embedded.ServeHTTP(fw, r)
	if fw.notFound {
		writeResolveHeaders(w, r, repoType, repoID, revision, info)
	}
}

// notFoundFallbackWriter passes a response through unless its status is
// 404, in which case nothing is written and notFound is set. Headers are
// buffered until the status is known.
type notFoundFallbackWriter struct {
	w        http.ResponseWriter
	header   http.Header
	decided  bool
	notFound bool
}

func (f *notFoundFallbackWriter) Header() http.Header {
	if f.decided && !f.notFound {
		return f.w.Header()
	}
	return f.header
}

func (f *notFoundFallbackWriter) WriteHeader(code int) {
	if f.decided {
		if !f.notFound {
			f.w.WriteHeader(code)
		}
		return
	}
	f.decided = true
	if code == http.StatusNotFound {
		f.notFound = true
		return
	}
	dst := f.w.Header()
	for k, v := range f.header {
		dst[k] = v
	}
	f.w.WriteHeader(code)
}

func (f *notFoundFallbackWriter) Write(b []byte) (int, error) {
	if !f.decided {
		f.WriteHeader(http.StatusOK)
	}
	if f.notFound {
		return len(b), nil
	}
	return f.w.Write(b)
}

func (f *notFoundFallbackWriter) Flush() {
	if f.decided && !f.notFound {
		if fl, ok := f.w.(http.Flusher); ok {
			fl.Flush()
		}
	}
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (f *notFoundFallbackWriter) Unwrap() http.ResponseWriter { return f.w }

// writeResolveHeaders is the -no-cache path's own header writer,
// matching hubserver's exact header set without needing Embedded at
// all - mirrors internal/hubserver/resolve.go's handleResolve.
func writeResolveHeaders(w http.ResponseWriter, r *http.Request, repoType, repoID, revision string, info *hfclient.ResolveInfo) {
	refreshRoute := refreshRouteURL(r, repoType, repoID, revision)
	w.Header().Set("X-Repo-Commit", info.RepoCommit)
	w.Header().Set("ETag", info.ETag)
	w.Header().Set("X-Linked-Etag", info.ETag)
	w.Header().Set("X-Linked-Size", strconv.FormatInt(info.LinkedSize, 10))
	w.Header().Set("Content-Length", strconv.FormatInt(info.LinkedSize, 10))
	w.Header().Set("X-Xet-Hash", info.XetHash)
	w.Header().Set("X-Xet-Refresh-Route", refreshRoute)

	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}
	http.Error(w, "direct GET not supported; use the Xet download path via X-Xet-Hash", http.StatusNotImplemented)
}

// refreshRouteURL is proxyhub's own copy of hubserver.refreshRouteURL -
// duplicated (not imported) since it's an unexported helper of a
// package this one only otherwise touches through its exported
// Ingest*/Has*/ServeHTTP surface (see splitRepoPath's identical note in
// proxyhub.go). Encodes the X-Xet-Refresh-Route wire contract, so any
// change here must be mirrored in hubserver's copy.
//
// The /api/ namespace always carries a pluralized repo type, so a
// dataset's refresh route must be /api/datasets/... - hardcoding
// "models" here would send the client's token refresh to a nonexistent
// model of the same name once its first token expired mid-download.
func refreshRouteURL(r *http.Request, repoType, repoID, revision string) string {
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	return scheme + "://" + r.Host + "/api/" + repoType + "s/" + repoID + "/xet-read-token/" + revision
}

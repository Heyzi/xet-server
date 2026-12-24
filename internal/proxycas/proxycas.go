// Package proxycas implements the CAS-facing side of a caching
// pull-through proxy for the real Xet CAS backend, by EMBEDDING a real
// internal/casserver.Server as its serving engine rather than
// reimplementing byte-range serving, reconstruction-response building,
// footer/shard indexing, or snapshotting independently - every one of
// those already exists, is already tested, and this package's whole
// job is to keep it filled with data fetched from upstream, not to grow
// a second copy of the same logic that has to be kept in sync by hand.
//
// For each request, this package's job is: check whether the embedded
// Server already has what's needed (via its Has*/Ingest* API - see
// casserver.Server's own doc comments on IngestXorb/IngestShard/
// IngestFileRecon/HasXorbFooter/HasXorbBytes/HasFileRecon); if so,
// delegate straight to embedded.ServeHTTP with no upstream call at all -
// this is what makes anything already cached fully offline-capable. On
// a miss, fetch the missing piece from upstream (via internal/hfclient's
// CASClient, discovered per-repo through internal/proxyhub's own
// xet-token handling - see WithCASClient), feed it into the embedded
// Server through Ingest*, then delegate.
//
// Reconstruction is the one place this needs real care: real production
// Xet's fetch_info/xorbs URLs are presigned URLs pointing directly at
// blob storage, not at the CAS server itself - casserver's own
// xorbFetchURL always returns its own byte-serving endpoint (it has no
// notion of a presigned upstream URL), so simply feeding an upstream
// reconstruction's raw xorb hashes into IngestFileRecon and then
// delegating to embedded.ServeHTTP is already correct: the embedded
// server's own reconstruction handler emits URLs pointing at ITSELF,
// which is exactly the rewriting proxycas needs, for free. The one
// upstream Range-header subtlety still applies here (see
// ensureFileReconCached's doc comment): a ranged upstream response only
// contains that window's terms, so the FIRST fetch for a file must
// always be for the whole thing, regardless of what the downstream
// caller actually asked for - IngestFileRecon assumes a complete list.
//
// A file often cites only part of a shared xorb (Xet dedups across
// files/repos). Those bytes cannot reproduce the original xorb's hash,
// but they are still a complete chunk stream: ensureFileReconCached
// repackages each contiguous fetch_info group as a new xorb under its
// own content hash and rewrites the file's terms to point at it. No
// partial slice is ever stored under the original hash, and the file
// remains fully servable after the handoff to a plain xetd. Only when
// fetch_info leaves a gap in a term's coverage does the request fall
// back to a live relay (correctness is preserved, but that file is not
// cached).
//
// -no-cache disables all of the above: every request is relayed live to
// upstream via internal/hfclient directly, embedded is never touched.
package proxycas

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/guilt/xet-server/internal/auth"
	"github.com/guilt/xet-server/internal/casserver"
	"github.com/guilt/xet-server/internal/hfclient"
	"github.com/guilt/xet-server/internal/merklehash"
	"github.com/guilt/xet-server/internal/ratelimit"
	"github.com/guilt/xet-server/internal/reconwire"
	"github.com/guilt/xet-server/internal/shardformat"
	"github.com/guilt/xet-server/internal/singleflight"
	"github.com/guilt/xet-server/internal/storage"
	"github.com/guilt/xet-server/internal/xorbformat"
)

const (
	// maxXorbPrefetchConcurrency bounds parallel xorb fetches inside a
	// single reconstruction miss.
	maxXorbPrefetchConcurrency = 4
	// maxPresignedConcurrency bounds parallel presigned range downloads
	// for a single xorb.
	maxPresignedConcurrency = 4
)

var copyBufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 256*1024)
		return &buf
	},
}

// CacheStats holds lock-free snapshot counters for proxycas cache behavior.
type CacheStats struct {
	XorbHits             uint64
	XorbMisses           uint64
	XorbServesStream     uint64
	XorbServesPresign    uint64
	XorbServesPresignErr uint64
	ReconHits            uint64
	ReconMisses          uint64
	ReconLiveFallbacks   uint64
	SingleflightShared   uint64
}

// xorbPrefix/chunkDedupPrefix match casserver's own (unexported)
// constants of the same name/value - duplicated here only because this
// package needs them to validate a path segment before delegating,
// same as casserver's own handlers do.
const (
	xorbPrefix       = "default"
	chunkDedupPrefix = "default-merkledb"
)

// Server wraps an embedded *casserver.Server, filling it from upstream
// on demand. See the package doc comment for the overall design.
type Server struct {
	presigner storage.URLPresigner
	// Embedded is the real serving engine - exported so a caller (e.g.
	// cmd/xet-proxyd) can call its own Snapshot/LoadSnapshot directly;
	// this package never needs its own snapshot format, since it has no
	// state of its own beyond what Embedded already tracks.
	Embedded *casserver.Server

	mux *http.ServeMux

	// NoCache disables all caching (the -no-cache flag's effect): every
	// request is relayed live to upstream via internal/hfclient, and
	// Embedded is never read or written. Off by default.
	NoCache bool

	// VerifyXorbBytesOnHit re-checks storage.Has (a HEAD round trip on S3)
	// even when the xorb footer is already indexed in memory. Off by
	// default because ReconcileXorbLengths removes stale index entries on
	// startup; enabling it trades an extra round trip per cache hit for
	// immediate detection of externally deleted blobs.
	VerifyXorbBytesOnHit bool

	// UpstreamObserver, if set, records upstream call durations and errors.
	UpstreamObserver func(kind string, dur time.Duration, err error)

	// authenticator/rateLimiter use atomic.Pointer so hot-path reads are
	// lock-free while setters remain safe at runtime.
	authenticator atomic.Pointer[auth.Authenticator]
	rateLimiter   atomic.Pointer[ratelimit.Limiter]

	xorbFlight  singleflight.Group[struct{}]
	reconFlight singleflight.Group[bool]

	xorbHits             atomic.Uint64
	xorbMisses           atomic.Uint64
	xorbServesStream     atomic.Uint64
	xorbServesPresign    atomic.Uint64
	xorbServesPresignErr atomic.Uint64
	reconHits            atomic.Uint64
	reconMisses          atomic.Uint64
	reconLiveFallbacks   atomic.Uint64
	singleflightShared   atomic.Uint64
}

// New creates a Server backed by xorbs for the embedded casserver.Server's
// local storage.
func New(xorbs storage.Store) *Server {
	presigner, _ := xorbs.(storage.URLPresigner)
	s := &Server{
		presigner: presigner,
		Embedded:  casserver.New(xorbs),
		mux:       http.NewServeMux(),
	}
	var noAuth auth.Authenticator = auth.NoAuth{}
	s.authenticator.Store(&noAuth)
	s.routes()
	return s
}

// Stats returns a point-in-time snapshot of cache and coalescing counters.
func (s *Server) Stats() CacheStats {
	return CacheStats{
		XorbHits:             s.xorbHits.Load(),
		XorbMisses:           s.xorbMisses.Load(),
		XorbServesStream:     s.xorbServesStream.Load(),
		XorbServesPresign:    s.xorbServesPresign.Load(),
		XorbServesPresignErr: s.xorbServesPresignErr.Load(),
		ReconHits:            s.reconHits.Load(),
		ReconMisses:          s.reconMisses.Load(),
		ReconLiveFallbacks:   s.reconLiveFallbacks.Load(),
		SingleflightShared:   s.singleflightShared.Load(),
	}
}

func (s *Server) observeUpstream(kind string, start time.Time, err error) {
	if s.UpstreamObserver != nil {
		s.UpstreamObserver(kind, time.Since(start), err)
	}
}

// SetAuthenticator gates this package's own handlers (see
// authenticator's doc comment on why this package needs its own copy)
// AND forwards to the embedded casserver.Server, so casserver's own
// scope checks - the ones that actually run once a request is
// delegated - stay in sync.
func (s *Server) SetAuthenticator(a auth.Authenticator) {
	s.authenticator.Store(&a)
	// Embedded's setter rebuilds its route table, so that half must still
	// be called before the embedded server starts serving (see
	// casserver.Server.SetAuthenticator). This package's own gate is safe
	// to update at runtime.
	s.Embedded.SetAuthenticator(a)
}

// SetRateLimiter installs a per-source-IP rate limiter in front of
// EVERY route this package serves (see rateLimiter's doc comment on why
// that's broader than casserver.Server.SetUploadRateLimiter's
// upload-only scope). Unlike casserver's own SetUploadRateLimiter, this
// never rebuilds the mux - gate reads s.rateLimiter fresh on every
// request, so a later call takes effect immediately, matching this
// package's own SetAuthenticator/requireScope contract exactly. Does
// NOT forward to Embedded: casserver's own upload rate limiter is a
// distinct, narrower concern (guarding its own local CPU cost) that a
// caller wanting both should configure separately via
// s.Embedded.SetUploadRateLimiter.
func (s *Server) SetRateLimiter(l *ratelimit.Limiter) {
	s.rateLimiter.Store(l)
}

func (s *Server) authenticatorSnapshot() auth.Authenticator {
	p := s.authenticator.Load()
	if p == nil {
		return auth.NoAuth{}
	}
	return *p
}

func (s *Server) rateLimiterSnapshot() *ratelimit.Limiter {
	return s.rateLimiter.Load()
}

// requireScope authenticates r against s.authenticator and checks for
// scope, writing a 401/403 and returning false if the request should
// not proceed to any upstream fetch/ingest. Every handler in this
// package calls this before doing anything else - see authenticator's
// doc comment for why the check has to happen here too, not only once
// (and later) at the point of delegating to Embedded.
func (s *Server) requireScope(w http.ResponseWriter, r *http.Request, scope auth.Scope) bool {
	authenticator := s.authenticatorSnapshot()
	principal, err := authenticator.Authenticate(r)
	if err != nil {
		if errors.Is(err, auth.ErrUnauthenticated) {
			httpError(w, "unauthenticated: "+err.Error(), http.StatusUnauthorized)
		} else {
			httpError(w, "authentication failed: "+err.Error(), http.StatusForbidden)
		}
		return false
	}
	if !principal.HasScope(scope) {
		httpError(w, "principal lacks required scope: "+string(scope), http.StatusForbidden)
		return false
	}
	return true
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.mux.ServeHTTP(w, r) }

// xorbsPath/etc. are proxycas's own copies of casserver's path
// constants, used only to build this package's own route table below -
// unexported since no caller outside this package references them.
const (
	xorbsPath             = casserver.XorbsPath
	shardsPath            = casserver.ShardsPath
	reconstructionsPath   = casserver.ReconstructionsPath
	reconstructionsPathV2 = casserver.ReconstructionsPathV2
	chunksPath            = casserver.ChunksPath
)

func (s *Server) routes() {
	mux := http.NewServeMux()
	mux.Handle("GET "+xorbsPath, s.gate(auth.ScopeRead, s.handleFetchXorb))
	mux.Handle("HEAD "+xorbsPath, s.gate(auth.ScopeRead, s.handleHeadXorb))
	mux.Handle("POST "+xorbsPath, s.gate(auth.ScopeWrite, s.handleUploadXorb))
	mux.Handle("POST "+shardsPath, s.gate(auth.ScopeWrite, s.handleUploadShard))
	mux.Handle("GET "+reconstructionsPath, s.gate(auth.ScopeRead, s.handleReconstruction))
	mux.Handle("GET "+reconstructionsPathV2, s.gate(auth.ScopeRead, s.handleReconstructionV2))
	mux.Handle("GET "+chunksPath, s.gate(auth.ScopeRead, s.handleChunkDedup))
	s.mux = mux
}

// gate wraps next so it only runs once requireScope passes and (if a
// rate limiter is configured) the per-source-IP rate limit allows it -
// same order as casserver.Server.routes' own upload-limiter wrapping
// (auth first, then rate limiting), so an unauthenticated flood never
// gets to consume another client's rate-limit budget by sharing its
// source IP. Reads s.authenticator/s.rateLimiter fresh on every request
// (not captured at routes() time), so a later SetAuthenticator/
// SetRateLimiter call takes effect immediately with no mux rebuild
// needed.
func (s *Server) gate(scope auth.Scope, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !s.requireScope(w, r, scope) {
			return
		}
		if limiter := s.rateLimiterSnapshot(); limiter != nil {
			limiter.Middleware(http.HandlerFunc(next)).ServeHTTP(w, r)
			return
		}
		next(w, r)
	}
}

// casClientContextKey is how internal/proxyhub hands this request's
// per-repo upstream CASClient down to this package's handlers - set via
// WithCASClient before the request reaches this server's mux.
type casClientContextKey struct{}

// WithCASClient returns a copy of ctx carrying casClient, for handlers in
// this package to read via casClientFromContext. internal/proxyhub calls
// this (after resolving the repo's CAS endpoint via a Hub xet-token
// request) before forwarding a request into this server's ServeHTTP.
func WithCASClient(ctx context.Context, casClient *hfclient.CASClient) context.Context {
	return context.WithValue(ctx, casClientContextKey{}, casClient)
}

func casClientFromContext(r *http.Request) (*hfclient.CASClient, error) {
	c, ok := r.Context().Value(casClientContextKey{}).(*hfclient.CASClient)
	if !ok || c == nil {
		return nil, fmt.Errorf("proxycas: no upstream CAS client in request context (caller must set one via WithCASClient)")
	}
	return c, nil
}

// tokenRefresherContextKey is how cmd/xet-proxyd hands this request's
// upstream xet-token refresher (internal/proxyhub.Server) down to this
// package's handlers, so a fetch the real CAS rejects with 401 can be
// retried with a freshly-minted token - see fetchCASWithHeal.
type tokenRefresherContextKey struct{}

// TokenRefresher mints a fresh replacement for an upstream xet access
// token the real CAS rejected. Implemented by internal/proxyhub.Server
// (FreshXetTokenFor) and installed into the request context by
// cmd/xet-proxyd's withUpstreamCASClient middleware; proxycas itself never
// constructs one, and never heals a 401 when none is wired in.
type TokenRefresher interface {
	FreshXetTokenFor(ctx context.Context, presentedToken string) (freshToken string, ok bool)
}

// WithTokenRefresher returns a copy of ctx carrying refresher, for
// handlers in this package to read via tokenRefresherFromContext.
func WithTokenRefresher(ctx context.Context, refresher TokenRefresher) context.Context {
	return context.WithValue(ctx, tokenRefresherContextKey{}, refresher)
}

func tokenRefresherFromContext(r *http.Request) (TokenRefresher, error) {
	c, ok := r.Context().Value(tokenRefresherContextKey{}).(TokenRefresher)
	if !ok || c == nil {
		return nil, fmt.Errorf("proxycas: no token refresher in request context (caller must set one via WithTokenRefresher)")
	}
	return c, nil
}

// httpError writes a plain-text HTTP error, logging it at a level
// matching its cause - same convention as casserver's own httpError: a
// 5xx (this proxy's own fault, or an upstream failure it's relaying) is
// worth surfacing at Warn by default, while a 4xx (a client protocol/
// input error, expected under normal operation) logs at Debug only, so
// it doesn't spam the default log level.
func httpError(w http.ResponseWriter, msg string, code int) {
	if code >= 500 {
		slog.Warn("proxycas: request failed", "status", code, "error", msg)
	} else {
		slog.Debug("proxycas: request rejected", "status", code, "error", msg)
	}
	http.Error(w, msg, code)
}

// upstreamStatusError wraps a non-2xx status from an upstream CAS fetch
// so writeFetchError can classify it: a 404 means "upstream doesn't have
// it either" (relay as 404); anything else is an upstream/network fault
// (502).
type upstreamStatusError struct {
	Status int
	Body   string
}

func (e *upstreamStatusError) Error() string {
	return fmt.Sprintf("upstream status %d: %s", e.Status, e.Body)
}

// writeFetchError classifies err from an upstream CAS fetch: a
// *upstreamStatusError carries the real upstream status, relayed as-is
// (a 404 means "upstream doesn't have it either"; a 401/403 means the
// caller's own credential was rejected upstream - either way, the real
// status is more useful downstream than a blanket 502, and matches
// proxyhub.writeUpstreamError's identical relay-4xx-as-is policy for the
// same class of failure). Anything else (a network/dial/timeout failure,
// with no real upstream status at all) is a 502.
func writeFetchError(w http.ResponseWriter, r *http.Request, action string, err error) {
	var statusErr *upstreamStatusError
	if errors.As(err, &statusErr) {
		if statusErr.Status == http.StatusNotFound {
			http.NotFound(w, r)
			return
		}
		if statusErr.Status >= 400 && statusErr.Status < 500 {
			httpError(w, action+": "+err.Error(), statusErr.Status)
			return
		}
	}
	httpError(w, action+": "+err.Error(), http.StatusBadGateway)
}

// relayResponse copies resp's status, headers, and body verbatim to w -
// used by every -no-cache code path, and by any handler relaying a
// non-2xx upstream response unchanged.
func relayResponse(w http.ResponseWriter, resp *http.Response) {
	for k, vs := range resp.Header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	bp := copyBufPool.Get().(*[]byte)
	defer copyBufPool.Put(bp)
	io.CopyBuffer(w, resp.Body, *bp)
}

// fetchCASWithHeal runs fetch with the request's presented credential and,
// when the upstream response is a 401, transparently mints a fresh
// replacement xet access token (via the TokenRefresher the caller wired in -
// cmd/xet-proxyd's proxyhub) and retries fetch once with it. A client whose
// short-lived xet token expired mid-download otherwise sees a baffling "401
// Unauthorized" from the real CAS for a repo it just successfully downloaded
// other files from; the replacement is minted with the client's OWN
// credential for the same repo/ref, so this only restores access the client
// already had. Returns the final response (the caller must close it) - the
// original 401 response when there is nothing to heal with or the heal fails,
// or the retried response when it succeeds. err is only ever the first
// fetch's error: a failed heal retry falls back to relaying the original 401
// rather than substituting a proxy-synthesized 502 for a real upstream
// status.
func (s *Server) fetchCASWithHeal(r *http.Request, fetch func(cred auth.CredentialHelper) (*http.Response, error)) (*http.Response, error) {
	resp, err := fetch(auth.CredentialFromRequest(r))
	if err != nil || resp.StatusCode != http.StatusUnauthorized {
		return resp, err
	}
	refresher, rerr := tokenRefresherFromContext(r)
	if rerr != nil {
		return resp, nil
	}
	fresh, ok := refresher.FreshXetTokenFor(r.Context(), auth.BearerToken(r))
	if !ok || fresh == "" {
		return resp, nil
	}
	// Keep the original 401's body open as a fallback: if the heal retry
	// errors, the caller relays the original upstream 401 (the truthful
	// status) rather than a 502 synthesized by this proxy.
	retry, retryErr := fetch(auth.NewBearerCredentialHelper(fresh))
	if retryErr != nil {
		slog.Warn("proxycas: token-heal retry failed, relaying original 401", "error", retryErr)
		return resp, nil
	}
	if retry.StatusCode == http.StatusUnauthorized {
		slog.Warn("proxycas: upstream still rejected freshly minted replacement token", "status", retry.StatusCode)
	}
	resp.Body.Close()
	return retry, nil
}

// --- xorb byte serving -------------------------------------------------

// maxXorbBytes matches casserver's own cap.
const maxXorbBytes = 128 * 1024 * 1024

// handleFetchXorb implements GET /v1/xorbs/{prefix}/{hash}: serve from
// the embedded server if it already has hash's bytes; otherwise fetch
// the full xorb from upstream, ingest it (unless NoCache), and delegate.
func (s *Server) handleFetchXorb(w http.ResponseWriter, r *http.Request) {
	prefix := r.PathValue("prefix")
	hexHash := r.PathValue("hash")
	if prefix != xorbPrefix {
		httpError(w, "unsupported xorb prefix", http.StatusBadRequest)
		return
	}
	hash, err := merklehash.FromHex(hexHash)
	if err != nil {
		httpError(w, "invalid hash", http.StatusBadRequest)
		return
	}

	if s.NoCache {
		s.relayXorbLive(w, r, prefix, hexHash)
		return
	}

	if err := s.ensureXorbCached(r, hash); err != nil {
		writeFetchError(w, r, "fetch xorb", err)
		return
	}
	if s.presigner != nil {
		location, err := s.presigner.PresignGet(r.Context(), hash.Hex(), 3600)
		if err != nil {
			s.xorbServesPresignErr.Add(1)
			httpError(w, "cannot sign xorb", 502)
			return
		}
		s.xorbServesPresign.Add(1)
		w.Header().Set("Location", location)
		w.Header().Set("Cache-Control", "private, no-store")
		w.WriteHeader(http.StatusTemporaryRedirect)
		return
	}
	s.xorbServesStream.Add(1)
	s.Embedded.ServeHTTP(w, r)
}

// handleHeadXorb implements HEAD /v1/xorbs/{prefix}/{hash}: same
// cache-or-fetch as handleFetchXorb; under -no-cache, relays a real
// upstream HEAD instead (see relayHeadXorbLive) rather than
// fetch-and-discarding a full GET or writing to local storage.
func (s *Server) handleHeadXorb(w http.ResponseWriter, r *http.Request) {
	prefix := r.PathValue("prefix")
	hexHash := r.PathValue("hash")
	if prefix != xorbPrefix {
		httpError(w, "unsupported xorb prefix", http.StatusBadRequest)
		return
	}
	hash, err := merklehash.FromHex(hexHash)
	if err != nil {
		httpError(w, "invalid hash", http.StatusBadRequest)
		return
	}

	if s.NoCache {
		s.relayHeadXorbLive(w, r, prefix, hexHash)
		return
	}

	if err := s.ensureXorbCached(r, hash); err != nil {
		writeFetchError(w, r, "head xorb", err)
		return
	}
	s.Embedded.ServeHTTP(w, r)
}

// handleUploadXorb implements POST /v1/xorbs/{prefix}/{hash}: relay the
// upload to upstream write-through, then (unless NoCache) also ingest
// the same bytes into the embedded server so a download immediately
// after this upload is already a local hit.
func (s *Server) handleUploadXorb(w http.ResponseWriter, r *http.Request) {
	prefix := r.PathValue("prefix")
	hexHash := r.PathValue("hash")
	if prefix != xorbPrefix {
		httpError(w, "unsupported xorb prefix", http.StatusBadRequest)
		return
	}
	hash, err := merklehash.FromHex(hexHash)
	if err != nil {
		httpError(w, "invalid hash", http.StatusBadRequest)
		return
	}
	cas, err := casClientFromContext(r)
	if err != nil {
		httpError(w, err.Error(), http.StatusInternalServerError)
		return
	}
	cred := auth.CredentialFromRequest(r)

	r.Body = http.MaxBytesReader(w, r.Body, maxXorbBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		httpError(w, "read body (exceeds max xorb size or connection error): "+err.Error(), http.StatusRequestEntityTooLarge)
		return
	}

	resp, err := cas.UploadXorb(r.Context(), cred, prefix, hexHash, bytes.NewReader(body))
	if err != nil {
		httpError(w, "upload to upstream: "+err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))

	if resp.StatusCode == http.StatusOK && !s.NoCache {
		// A failed ingest is non-fatal here: the upload to upstream
		// already succeeded (the caller's actual request), and a future
		// fetch of this xorb falls back to fetching it from upstream
		// again - the same as any other as-yet-uncached xorb. Still
		// logged at Warn: a silently failing write-through would leave
		// this proxy quietly serving every subsequent read for this xorb
		// from upstream instead of cache, indistinguishable from working
		// correctly until something inspects the logs.
		if _, err := s.Embedded.IngestXorb(r.Context(), hash, bytes.NewReader(body)); err != nil {
			slog.Warn("proxycas: write-through xorb ingest failed (upload to upstream already succeeded)", "hash", hash.Hex(), "error", err)
		}
	}

	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	w.WriteHeader(resp.StatusCode)
	w.Write(respBody)
}

// handleChunkDedup implements GET /v1/chunks/{prefix}/{hash}: always
// relayed live - shard bytes have no stable reusable cache key this
// package computes, and casserver's own chunk-dedup index is populated
// only as a side effect of a real shard upload/ingest, which this
// package never receives one of independent from a real client's own
// upload (see handleUploadShard).
func (s *Server) handleChunkDedup(w http.ResponseWriter, r *http.Request) {
	prefix := r.PathValue("prefix")
	hexHash := r.PathValue("hash")
	if prefix != chunkDedupPrefix {
		httpError(w, "unsupported chunk-dedup prefix", http.StatusBadRequest)
		return
	}
	cas, err := casClientFromContext(r)
	if err != nil {
		httpError(w, err.Error(), http.StatusInternalServerError)
		return
	}
	resp, err := s.fetchCASWithHeal(r, func(cred auth.CredentialHelper) (*http.Response, error) {
		return cas.FetchChunkDedup(r.Context(), cred, prefix, hexHash)
	})
	if err != nil {
		httpError(w, "fetch chunk-dedup from upstream: "+err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	relayResponse(w, resp)
}

// relayXorbLive fetches hash directly from upstream and streams the
// response straight to w - the -no-cache code path for GET.
func (s *Server) relayXorbLive(w http.ResponseWriter, r *http.Request, prefix, hexHash string) {
	cas, err := casClientFromContext(r)
	if err != nil {
		httpError(w, err.Error(), http.StatusInternalServerError)
		return
	}
	resp, err := s.fetchCASWithHeal(r, func(cred auth.CredentialHelper) (*http.Response, error) {
		return cas.FetchXorb(r.Context(), cred, prefix, hexHash, r.Header.Get("Range"))
	})
	if err != nil {
		httpError(w, "fetch xorb from upstream: "+err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	relayResponse(w, resp)
}

// relayHeadXorbLive is relayXorbLive's HEAD counterpart - see
// hfclient.CASClient.HeadXorb's doc comment for why this issues a real
// upstream HEAD instead of a GET.
func (s *Server) relayHeadXorbLive(w http.ResponseWriter, r *http.Request, prefix, hexHash string) {
	cas, err := casClientFromContext(r)
	if err != nil {
		httpError(w, err.Error(), http.StatusInternalServerError)
		return
	}
	resp, err := s.fetchCASWithHeal(r, func(cred auth.CredentialHelper) (*http.Response, error) {
		return cas.HeadXorb(r.Context(), cred, prefix, hexHash)
	})
	if err != nil {
		httpError(w, "head xorb from upstream: "+err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	relayResponse(w, resp)
}

// ensureXorbCached ensures hash's bytes and footer are present in the
// embedded server, fetching+ingesting from upstream on a miss. Concurrent
// misses for the same xorb are coalesced via singleflight.
func (s *Server) ensureXorbCached(r *http.Request, hash merklehash.Hash) error {
	if s.Embedded.HasXorbFooter(hash) {
		if !s.VerifyXorbBytesOnHit {
			s.xorbHits.Add(1)
			return nil
		}
		if has, err := s.Embedded.HasXorbBytes(r.Context(), hash); err == nil && has {
			s.xorbHits.Add(1)
			return nil
		}
	}
	s.xorbMisses.Add(1)
	cas, err := casClientFromContext(r)
	if err != nil {
		return err
	}
	_, err, shared := s.xorbFlight.DoContext(r.Context(), hash.Hex(), func(ctx context.Context) (struct{}, error) {
		r := r.WithContext(ctx)
		if s.Embedded.HasXorbFooter(hash) && !s.VerifyXorbBytesOnHit {
			return struct{}{}, nil
		}
		return struct{}{}, s.fetchAndIngestXorb(r, cas, hash)
	})
	if shared {
		s.singleflightShared.Add(1)
	}
	return err
}

func (s *Server) fetchAndIngestXorb(r *http.Request, cas *hfclient.CASClient, hash merklehash.Hash) error {
	release, err := storage.AcquireTransfer(r.Context())
	if err != nil {
		return err
	}
	defer release()
	start := time.Now()
	resp, err := s.fetchCASWithHeal(r, func(cred auth.CredentialHelper) (*http.Response, error) {
		return cas.FetchXorb(r.Context(), cred, xorbPrefix, hash.Hex(), "")
	})
	s.observeUpstream("cas_xorb", start, err)
	if err != nil {
		return fmt.Errorf("fetch xorb %s from upstream: %w", hash.Hex(), err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return &upstreamStatusError{Status: resp.StatusCode, Body: string(body)}
	}
	if s.presigner != nil {
		data, err := io.ReadAll(io.LimitReader(resp.Body, maxXorbBytes+1))
		if err != nil {
			return err
		}
		if len(data) > maxXorbBytes {
			return errors.New("xorb exceeds size limit")
		}
		return s.ingestBytes(r.Context(), hash, data)
	}
	if _, err := s.Embedded.IngestXorb(r.Context(), hash, resp.Body); err != nil {
		return fmt.Errorf("ingest xorb %s: %w", hash.Hex(), err)
	}
	return nil
}

func (s *Server) ingestBytes(ctx context.Context, hash merklehash.Hash, data []byte) error {
	footer, actual, err := xorbformat.DeriveFooter(bytes.NewReader(data))
	if err != nil {
		return err
	}
	if actual != hash {
		return casserver.ErrXorbHashMismatch
	}
	_, err = s.Embedded.IngestXorbPrepared(ctx, hash, footer, bytes.NewReader(data), int64(len(data)))
	return err
}

// errPartialXorbCoverage reports that a reconstruction's fetch_info
// cannot be assembled into the original whole xorb under its own content
// hash (either it starts mid-xorb, or it starts at chunk 0 but stops
// short).
//
// This is a normal, expected condition, not a failure: a xorb packs chunks
// from many files, and a given file's reconstruction only ever cites the
// chunk ranges THAT file needs. A file using chunks 15-21 of a 1000-chunk
// xorb gets exactly one fetch_info entry covering those bytes. The
// presigned URL in that entry is scoped by signature to precisely that
// byte range - requesting the full object returns 403 - so the slice can
// never be widened into the original xorb.
//
// The slice is still useful: ensureFileReconCached turns each contiguous
// cited chunk group into a new xorb under its own content hash (see
// cachePartialGroup), so the file remains offline-capable without storing
// anything under a hash it does not match. If fetch_info leaves a gap in
// a term's coverage, the whole file falls back to a live relay instead.
var errPartialXorbCoverage = errors.New("proxycas: reconstruction fetch_info covers only part of the xorb")

// cacheXorbFromFetchInfo ensures hash's bytes and footer are present in
// the embedded server, fetching the xorb's bytes via the presigned URLs an
// upstream reconstruction's fetch_info provides (concatenating the covered
// byte ranges in order) and ingesting on a miss. The real Xet CAS server
// does not serve xorb bodies over GET /v1/xorbs/ (its allow list is
// HEAD,POST) - the presigned URLs are the only way to get the bytes - so
// a fetch_info-bearing reconstruction must be cached this way. An upstream
// without presigned URLs (this project's own casserver, or a test
// stand-in) falls back to the direct xorb-fetch path via ensureXorbCached.
//
// Returns errPartialXorbCoverage when fetch_info can't reproduce the
// original xorb's hash - see that error's doc comment. A mid-xorb slice
// is detected BEFORE any network transfer; a chunk-0 prefix is only
// detectable after hashing the fetched bytes. Both cases are expected,
// and ensureFileReconCached responds by caching the exact cited slice as
// a synthetic xorb rather than by failing the file.
func (s *Server) cacheXorbFromFetchInfo(r *http.Request, hash merklehash.Hash, infos []reconwire.FetchInfoEntry) error {
	if s.Embedded.HasXorbFooter(hash) {
		if !s.VerifyXorbBytesOnHit {
			return nil
		}
		if has, err := s.Embedded.HasXorbBytes(r.Context(), hash); err == nil && has {
			return nil
		}
	}
	if len(infos) == 0 {
		return s.ensureXorbCached(r, hash)
	}
	// A complete xorb must be cited from its very first chunk. Anything
	// else is a mid-xorb slice that can't be completed (see
	// errPartialXorbCoverage). Cheap structural check, no I/O.
	if !citesXorbFromStart(infos) {
		return errPartialXorbCoverage
	}

	cas, err := casClientFromContext(r)
	if err != nil {
		return err
	}

	// Fetch the covered byte ranges concurrently (bounded) and concatenate
	// in ascending offset order to recover the full (compressed) xorb.
	ordered := append([]reconwire.FetchInfoEntry(nil), infos...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].URLRange.Start < ordered[j].URLRange.Start })

	release, err := storage.AcquireTransfer(r.Context())
	if err != nil {
		return err
	}
	defer release()
	parts, err := s.fetchPresignedRanges(r.Context(), cas, hash.Hex(), ordered)
	if err != nil {
		return err
	}
	// Range slices share one allocation in wire order.
	buf := parts[0][:cap(parts[0])]
	if err := s.ingestBytes(r.Context(), hash, buf); err != nil {
		// A hash mismatch here means the cited ranges started at chunk 0
		// but still stopped short of the xorb's end - a partial slice
		// that merely looked complete to the structural check above.
		// Same expected condition as errPartialXorbCoverage, just only
		// detectable after hashing, so report it as such rather than as
		// a hard ingest failure.
		if errors.Is(err, casserver.ErrXorbHashMismatch) {
			return errPartialXorbCoverage
		}
		return fmt.Errorf("ingest xorb %s: %w", hash.Hex(), err)
	}
	return nil
}

// fetchPresignedRanges downloads ordered presigned byte ranges with
// bounded concurrency and returns their bodies in the same order.
func (s *Server) fetchPresignedRanges(ctx context.Context, cas *hfclient.CASClient, xorbHex string, entries []reconwire.FetchInfoEntry) ([][]byte, error) {
	parts := make([][]byte, len(entries))
	if len(entries) == 0 {
		return parts, nil
	}
	var total int64
	for _, info := range entries {
		r := info.URLRange
		if r.Start < 0 || r.End < r.Start || r.End-r.Start >= maxXorbBytes-total {
			return nil, errPartialXorbCoverage
		}
		total += r.End - r.Start + 1
	}
	buf := make([]byte, total)
	for i, info := range entries {
		n := info.URLRange.End - info.URLRange.Start + 1
		parts[i], buf = buf[:n], buf[n:]
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	workers := maxPresignedConcurrency
	if len(entries) < workers {
		workers = len(entries)
	}
	fetchOne := func(idx int, info reconwire.FetchInfoEntry) error {
		rangeHeader := fmt.Sprintf("bytes=%d-%d", info.URLRange.Start, info.URLRange.End)
		start := time.Now()
		resp, err := cas.FetchPresigned(ctx, info.URL, rangeHeader)
		s.observeUpstream("cdn_presigned", start, err)
		if err != nil {
			return fmt.Errorf("fetch xorb %s presigned range %s: %w", xorbHex, rangeHeader, err)
		}
		if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			resp.Body.Close()
			return &upstreamStatusError{Status: resp.StatusCode, Body: string(body)}
		}
		defer resp.Body.Close()
		if resp.ContentLength >= 0 && resp.ContentLength != int64(len(parts[idx])) {
			return errPartialXorbCoverage
		}
		if _, err := io.ReadFull(resp.Body, parts[idx]); err != nil {
			return fmt.Errorf("read xorb %s presigned range %s: %w", xorbHex, rangeHeader, err)
		}
		var extra [1]byte
		if n, err := io.ReadFull(resp.Body, extra[:]); n != 0 || err != io.EOF {
			return errPartialXorbCoverage
		}
		return nil
	}
	if workers == 1 {
		if err := fetchOne(0, entries[0]); err != nil {
			return nil, err
		}
		return parts, nil
	}
	jobs := make(chan int, len(entries))
	for i := range entries {
		jobs <- i
	}
	close(jobs)
	var firstErr error
	var errOnce sync.Once
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				if ctx.Err() != nil {
					return
				}
				if err := fetchOne(idx, entries[idx]); err != nil {
					errOnce.Do(func() {
						firstErr = err
						cancel()
					})
					return
				}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	return parts, ctx.Err()
}

// cachePartialGroup caches one contiguous chunk group that a file's
// fetch_info describes for a single xorb, and returns the synthetic hash
// plus the chunk range that hash covers. The group may include chunks the
// current term does not use: upstream V1 commonly returns one entry per
// contiguous run of needed chunks, shared by several terms.
//
// Real CAS presigned URLs are scoped to exactly the bytes described by
// one fetch_info entry, so the cited slice can never be widened into the
// original xorb. It is still a complete, self-describing chunk stream,
// though: scanning its chunk headers lets us repackage exactly the
// chunks in the group as a new xorb under its own content hash. The file
// terms then point at that synthetic xorb, so the handoff to a plain
// xetd is complete and offline-capable without storing a partial slice
// under the original xorb's hash.
//
// Returns errPartialXorbCoverage (caller relays live) if the entries do
// not provide every chunk in the group or the repackaged stream is
// malformed.
func (s *Server) cachePartialGroup(r *http.Request, xorbHash merklehash.Hash, xorbHex string, group []reconwire.FetchInfoEntry) (merklehash.Hash, uint32, uint32, error) {
	if len(group) == 0 {
		return merklehash.Hash{}, 0, 0, errPartialXorbCoverage
	}
	if err := validateFetchGroup(group); err != nil {
		return merklehash.Hash{}, 0, 0, err
	}
	groupStart, groupEnd := groupChunkRange(group)

	cas, err := casClientFromContext(r)
	if err != nil {
		return merklehash.Hash{}, 0, 0, err
	}

	release, err := storage.AcquireTransfer(r.Context())
	if err != nil {
		return merklehash.Hash{}, 0, 0, err
	}
	defer release()
	parts, err := s.fetchPresignedRanges(r.Context(), cas, xorbHex, group)
	if err != nil {
		return merklehash.Hash{}, 0, 0, err
	}
	chunks := make(map[uint32][]byte)
	for gi, info := range group {
		body := parts[gi]
		rangeHeader := fmt.Sprintf("bytes=%d-%d", info.URLRange.Start, info.URLRange.End)
		if info.URLRange.End < info.URLRange.Start || int64(len(body)) != info.URLRange.End-info.URLRange.Start+1 {
			slog.Debug("proxycas: presigned slice length does not match url_range",
				"xorb", xorbHex, "range", rangeHeader, "got", len(body))
			return merklehash.Hash{}, 0, 0, errPartialXorbCoverage
		}
		entries, err := xorbformat.ScanChunks(bytes.NewReader(body))
		if err != nil {
			return merklehash.Hash{}, 0, 0, fmt.Errorf("scan partial xorb %s range %s: %w", xorbHex, rangeHeader, err)
		}
		for i, ce := range entries {
			idx := info.Range.Start + uint32(i)
			if idx >= groupEnd {
				break
			}
			if idx < groupStart {
				continue
			}
			end := ce.DataOffset + int64(ce.Header.CompressedLength)
			if end > int64(len(body)) {
				return merklehash.Hash{}, 0, 0, errPartialXorbCoverage
			}
			if _, ok := chunks[idx]; !ok {
				chunks[idx] = body[ce.HeaderOffset:end]
			}
		}
	}
	var total int
	for idx := groupStart; idx < groupEnd; idx++ {
		if len(chunks[idx]) == 0 {
			return merklehash.Hash{}, 0, 0, errPartialXorbCoverage
		}
		total += len(chunks[idx])
	}

	data := parts[0][:cap(parts[0])]
	offset := 0
	for idx := groupStart; idx < groupEnd; idx++ {
		if offset >= len(data) || &data[offset] != &chunks[idx][0] {
			data = make([]byte, 0, total)
			for i := groupStart; i < groupEnd; i++ {
				data = append(data, chunks[i]...)
			}
			break
		}
		offset += len(chunks[idx])
	}
	data = data[:total]
	footer, syntheticHash, err := xorbformat.DeriveFooter(bytes.NewReader(data))
	if err != nil {
		return merklehash.Hash{}, 0, 0, fmt.Errorf("derive partial xorb %s footer: %w", xorbHex, err)
	}
	if footer.NumChunks != groupEnd-groupStart {
		return merklehash.Hash{}, 0, 0, errPartialXorbCoverage
	}
	if _, err := s.Embedded.IngestXorbPrepared(r.Context(), syntheticHash, footer, bytes.NewReader(data), int64(len(data))); err != nil {
		return merklehash.Hash{}, 0, 0, fmt.Errorf("ingest partial xorb %s as %s: %w", xorbHex, syntheticHash.Hex(), err)
	}
	if syntheticHash == xorbHash {
		// The group turned out to be the whole xorb (the file cited it
		// across several adjacent fetch_info entries). The original hash
		// is correct, so terms keep their original chunk indexes.
		groupStart = 0
	}
	slog.Debug("proxycas: cached partial xorb group as synthetic xorb",
		"original_xorb", xorbHex, "synthetic_xorb", syntheticHash.Hex(),
		"chunks", footer.NumChunks)
	return syntheticHash, groupStart, groupEnd, nil
}

// validateFetchGroup rejects entries with an empty chunk range.
func validateFetchGroup(group []reconwire.FetchInfoEntry) error {
	for _, info := range group {
		if info.Range.End <= info.Range.Start {
			return errPartialXorbCoverage
		}
	}
	return nil
}

func groupChunkRange(group []reconwire.FetchInfoEntry) (start, end uint32) {
	start, end = group[0].Range.Start, group[0].Range.End
	for _, info := range group[1:] {
		if info.Range.Start < start {
			start = info.Range.Start
		}
		if info.Range.End > end {
			end = info.Range.End
		}
	}
	return start, end
}

// fillPartialGroups caches every contiguous fetch_info group for one
// xorb and rewrites the file terms that fall inside each group. Terms
// that cannot be placed in a complete group leave the file uncacheable,
// in which case the caller relays live.
func (s *Server) fillPartialGroups(r *http.Request, xorbHash merklehash.Hash, xorbHex string, slots []termSlot, infos []reconwire.FetchInfoEntry, entries []shardformat.FileDataSequenceEntry) error {
	groups := contiguousFetchGroups(infos)
	if len(groups) == 0 {
		return errPartialXorbCoverage
	}
	assigned := make([]bool, len(entries))
	for _, group := range groups {
		hash, groupStart, groupEnd, err := s.cachePartialGroup(r, xorbHash, xorbHex, group)
		if err != nil {
			if errors.Is(err, errPartialXorbCoverage) {
				continue
			}
			return err
		}
		for _, slot := range slots {
			term := slot.term
			if term.Range.Start < groupStart || term.Range.End > groupEnd {
				continue
			}
			entries[slot.idx] = shardformat.FileDataSequenceEntry{
				XorbHash:             hash,
				UnpackedSegmentBytes: term.UnpackedLength,
				ChunkIndexStart:      term.Range.Start - groupStart,
				ChunkIndexEnd:        term.Range.End - groupStart,
			}
			assigned[slot.idx] = true
		}
	}
	for _, slot := range slots {
		if !assigned[slot.idx] {
			return errPartialXorbCoverage
		}
	}
	return nil
}

// contiguousFetchGroups merges fetch_info entries whose chunk ranges
// touch or overlap. Each returned group is a complete chunk run that can
// be repackaged as one synthetic xorb.
func contiguousFetchGroups(infos []reconwire.FetchInfoEntry) [][]reconwire.FetchInfoEntry {
	ordered := append([]reconwire.FetchInfoEntry(nil), infos...)
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].Range.Start != ordered[j].Range.Start {
			return ordered[i].Range.Start < ordered[j].Range.Start
		}
		return ordered[i].Range.End < ordered[j].Range.End
	})
	var groups [][]reconwire.FetchInfoEntry
	for _, info := range ordered {
		if info.Range.End <= info.Range.Start {
			continue
		}
		if len(groups) == 0 {
			groups = append(groups, []reconwire.FetchInfoEntry{info})
			continue
		}
		last := &groups[len(groups)-1]
		_, end := groupChunkRange(*last)
		if info.Range.Start <= end {
			*last = append(*last, info)
			continue
		}
		groups = append(groups, []reconwire.FetchInfoEntry{info})
	}
	return groups
}

// citesXorbFromStart reports whether infos covers the xorb beginning at
// its first chunk (index 0). A xorb is content-addressed over ALL its
// chunks, so a citation that starts anywhere else can never reproduce the
// original hash - see errPartialXorbCoverage. Such a citation is still
// cacheable as a synthetic xorb by cachePartialGroup.
func citesXorbFromStart(infos []reconwire.FetchInfoEntry) bool {
	for _, info := range infos {
		if info.Range.Start == 0 {
			return true
		}
	}
	return false
}

// --- shard upload --------------------------------------------------------

// maxShardBytes matches casserver's own cap.
const maxShardBytes = 512 * 1024 * 1024

// handleUploadShard implements POST /v1/shards: relay write-through to
// upstream, then (unless NoCache) also ingest the same bytes into the
// embedded server. Without this route, hf_xet's real upload flow (which
// always POSTs a shard after xorb uploads) would 404 against this proxy.
func (s *Server) handleUploadShard(w http.ResponseWriter, r *http.Request) {
	cas, err := casClientFromContext(r)
	if err != nil {
		httpError(w, err.Error(), http.StatusInternalServerError)
		return
	}
	cred := auth.CredentialFromRequest(r)

	r.Body = http.MaxBytesReader(w, r.Body, maxShardBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		httpError(w, "read body (exceeds max shard size or connection error): "+err.Error(), http.StatusRequestEntityTooLarge)
		return
	}

	resp, err := cas.UploadShard(r.Context(), cred, bytes.NewReader(body))
	if err != nil {
		httpError(w, "upload to upstream: "+err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))

	if resp.StatusCode == http.StatusOK && !s.NoCache {
		// A failed ingest is non-fatal here for the same reason as
		// handleUploadXorb: the upstream write already succeeded. Still
		// logged at Warn for the same reason.
		if err := s.Embedded.IngestShard(body); err != nil {
			slog.Warn("proxycas: write-through shard ingest failed (upload to upstream already succeeded)", "error", err)
		}
	}

	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	w.WriteHeader(resp.StatusCode)
	w.Write(respBody)
}

// --- reconstruction --------------------------------------------------------

// handleReconstruction implements GET /v1/reconstructions/{file_id}.
func (s *Server) handleReconstruction(w http.ResponseWriter, r *http.Request) {
	s.handleReconstructionCommon(w, r, false)
}

// handleReconstructionV2 implements GET /v2/reconstructions/{file_id}.
func (s *Server) handleReconstructionV2(w http.ResponseWriter, r *http.Request) {
	s.handleReconstructionCommon(w, r, true)
}

// handleReconstructionCommon serves file_id's reconstruction, at
// whatever byte range the caller's Range header requests, either
// entirely from the embedded server (once this file's complete
// reconstruction and every xorb it references are known) or by
// fetching the WHOLE file's reconstruction from upstream on a miss -
// see the package doc comment for why this is a whole-file fetch, not a
// relay of the caller's own range: a Range-limited upstream response
// only contains that window's terms, and IngestFileRecon assumes a
// complete list. Under NoCache, this is a pure relay of the caller's
// Range header and upstream's response, unmodified (URLs stay as the
// real presigned URLs).
func (s *Server) handleReconstructionCommon(w http.ResponseWriter, r *http.Request, v2 bool) {
	fileIDHex := r.PathValue("file_id")
	fileID, err := merklehash.FromHex(fileIDHex)
	if err != nil {
		httpError(w, "invalid file_id", http.StatusBadRequest)
		return
	}

	if s.NoCache {
		s.relayReconstructionLive(w, r, fileIDHex, v2)
		return
	}

	found, err := s.ensureFileReconCached(r, fileID)
	if err != nil {
		if s.presigner != nil {
			writeFetchError(w, r, "cache reconstruction", err)
			return
		}
		s.reconLiveFallbacks.Add(1)
		// The client only needs upstream's reconstruction response and the
		// presigned URLs inside it - it fetches xorb bodies straight from
		// the CDN, not through this proxy's CAS - so a caching failure must
		// never fail the download. Relay live and let the client proceed;
		// the local cache simply doesn't advance for this file.
		if errors.Is(err, errPartialXorbCoverage) {
			// A term's fetch_info did not exactly cover the chunk range
			// it cites, so no synthetic xorb could be built from the
			// presigned slice. This is now the exception, not the rule:
			// ordinary shared-xorb slices are cached by fillPartialGroups.
			slog.Debug("proxycas: file not cacheable (term/slice coverage mismatch), relaying live",
				"file_id", fileIDHex)
		} else {
			slog.Warn("proxycas: reconstruction cache-ingest failed, falling back to live relay (client still downloads via presigned URLs)",
				"file_id", fileIDHex, "error", err)
		}
		s.relayReconstructionLive(w, r, fileIDHex, v2)
		return
	}
	if !found {
		http.NotFound(w, r)
		return
	}
	s.Embedded.ServeHTTP(w, r)
}

func (s *Server) relayReconstructionLive(w http.ResponseWriter, r *http.Request, fileIDHex string, v2 bool) {
	cas, err := casClientFromContext(r)
	if err != nil {
		httpError(w, err.Error(), http.StatusInternalServerError)
		return
	}
	resp, err := s.fetchCASWithHeal(r, func(cred auth.CredentialHelper) (*http.Response, error) {
		return cas.FetchReconstruction(r.Context(), cred, fileIDHex, r.Header.Get("Range"), v2)
	})
	if err != nil {
		httpError(w, "fetch reconstruction from upstream: "+err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	relayResponse(w, resp)
}

// ensureFileReconCached returns found=true if fileID's complete
// reconstruction is now known to the embedded server (already was, or
// was just fetched+ingested), found=false for an upstream 404 (unknown
// file - the one non-error "not found" outcome, distinct from every
// other failure, which is returned as an error).
//
// Deliberately prefetches EVERY xorb the file's reconstruction
// references, not just the ones the caller's own Range header touches:
// once HasFileRecon(fileID) is true, a later request for a DIFFERENT
// range of the same file takes the fast path above with no further
// upstream calls - that only stays correct if every term's footer (and
// bytes) is already cached, since casserver's own reconstruction
// handler has no fallback for a term whose footer isn't found (it
// httpErrors). Fetching only the requested window's xorbs on the first
// touch would make the file only PARTIALLY offline-resilient, and any
// subsequent different-range request would need its own extra
// bookkeeping to detect and backfill the gap. The cost is fetching more
// than one request strictly needs; the benefit is that any file ever
// requested - at any range - becomes wholly and safely offline-capable
// after that first request.
type termSlot struct {
	idx  int
	term reconwire.Term
}

func (s *Server) ensureFileReconCached(r *http.Request, fileID merklehash.Hash) (found bool, err error) {
	if s.Embedded.HasFileRecon(fileID) {
		s.reconHits.Add(1)
		return true, nil
	}
	s.reconMisses.Add(1)

	found, err, shared := s.reconFlight.DoContext(r.Context(), fileID.Hex(), func(ctx context.Context) (bool, error) {
		r := r.WithContext(ctx)
		if s.Embedded.HasFileRecon(fileID) {
			return true, nil
		}
		return s.fetchAndCacheFileRecon(r, fileID)
	})
	if shared {
		s.singleflightShared.Add(1)
	}
	return found, err
}

func (s *Server) fetchAndCacheFileRecon(r *http.Request, fileID merklehash.Hash) (found bool, err error) {
	cas, err := casClientFromContext(r)
	if err != nil {
		return false, err
	}

	fileIDHex := fileID.Hex()
	start := time.Now()
	resp, err := s.fetchCASWithHeal(r, func(cred auth.CredentialHelper) (*http.Response, error) {
		return cas.FetchReconstruction(r.Context(), cred, fileIDHex, "", false)
	})
	s.observeUpstream("cas_recon", start, err)
	if err != nil {
		return false, fmt.Errorf("fetch reconstruction for %s from upstream: %w", fileIDHex, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return false, nil
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return false, &upstreamStatusError{Status: resp.StatusCode, Body: string(body)}
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return false, fmt.Errorf("read reconstruction for %s: %w", fileIDHex, err)
	}
	var wire reconwire.ResponseV1
	if err := json.Unmarshal(body, &wire); err != nil {
		return false, fmt.Errorf("decode reconstruction for %s: %w", fileIDHex, err)
	}

	entries := make([]shardformat.FileDataSequenceEntry, len(wire.Terms))
	byHash := make(map[string][]termSlot)
	var order []string
	for i, term := range wire.Terms {
		if _, ok := byHash[term.Hash]; !ok {
			order = append(order, term.Hash)
		}
		byHash[term.Hash] = append(byHash[term.Hash], termSlot{idx: i, term: term})
	}

	cacheOne := func(req *http.Request, hashHex string) error {
		slots := byHash[hashHex]
		xorbHash, err := merklehash.FromHex(hashHex)
		if err != nil {
			return fmt.Errorf("reconstruction for %s: invalid xorb hash %q: %w", fileIDHex, hashHex, err)
		}
		infos := wire.FetchInfo[hashHex]
		if err := s.cacheXorbFromFetchInfo(req, xorbHash, infos); err != nil {
			if !errors.Is(err, errPartialXorbCoverage) {
				return fmt.Errorf("cache xorb %s referenced by %s: %w", hashHex, fileIDHex, err)
			}
			// The file cites only part of a shared xorb, so the original
			// xorb can't be reconstructed. Repackage each contiguous
			// fetch_info group as a synthetic xorb under its own hash
			// and rewrite the terms that fall inside it. This is what
			// makes dataset/dense-repo handoffs complete offline.
			if perr := s.fillPartialGroups(req, xorbHash, hashHex, slots, infos, entries); perr != nil {
				if errors.Is(perr, errPartialXorbCoverage) {
					slog.Debug("proxycas: file not cacheable, fetch_info does not cover every term",
						"file_id", fileIDHex, "xorb", hashHex)
					return errPartialXorbCoverage
				}
				return fmt.Errorf("cache partial xorb %s referenced by %s: %w", hashHex, fileIDHex, perr)
			}
			return nil
		}
		for _, slot := range slots {
			entries[slot.idx] = shardformat.FileDataSequenceEntry{
				XorbHash:             xorbHash,
				UnpackedSegmentBytes: slot.term.UnpackedLength,
				ChunkIndexStart:      slot.term.Range.Start,
				ChunkIndexEnd:        slot.term.Range.End,
			}
		}
		return nil
	}

	workers := maxXorbPrefetchConcurrency
	if len(order) < workers {
		workers = len(order)
	}
	if workers <= 1 {
		for _, hashHex := range order {
			if err := cacheOne(r, hashHex); err != nil {
				return false, err
			}
		}
	} else {
		workCtx, cancel := context.WithCancel(r.Context())
		defer cancel()
		workerReq := r.WithContext(workCtx)
		jobs := make(chan string, len(order))
		for _, hashHex := range order {
			jobs <- hashHex
		}
		close(jobs)
		var firstErr error
		var errOnce sync.Once
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for hashHex := range jobs {
					if workCtx.Err() != nil {
						return
					}
					if err := cacheOne(workerReq, hashHex); err != nil {
						errOnce.Do(func() {
							firstErr = err
							cancel()
						})
						return
					}
				}
			}()
		}
		wg.Wait()
		if firstErr != nil {
			return false, firstErr
		}
	}

	s.Embedded.IngestFileRecon(fileID, entries)
	return true, nil
}

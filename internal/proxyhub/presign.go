package proxyhub

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/guilt/xet-server/internal/hfclient"
	"github.com/guilt/xet-server/internal/storage"
)

type fillResult struct {
	entry   downloadEntry
	outcome DownloadOutcome
}

// Range belongs to the client's S3 GET. A miss always fills the whole object.
func (s *Server) signedDownload(w http.ResponseWriter, r *http.Request, signer storage.URLPresigner, l lease, e downloadEntry, target string, headers http.Header, a *lfsAction, src DownloadSource) {
	outcome := DownloadOutcomeHit
	var err error
	if e.fresh(a, s.CacheTTL) {
		s.cacheHits.Add(1)
	} else {
		before := e
		res, fillErr, shared := s.downloads.fills.DoContext(r.Context(), l.path, func(ctx context.Context) (fillResult, error) {
			entry, out, err := s.prepareObject(r.WithContext(ctx), l, before, target, headers, a, src)
			return fillResult{entry, out}, err
		})
		e, err, outcome = res.entry, fillErr, res.outcome
		if shared {
			s.singleflightShared.Add(1)
			outcome = DownloadOutcomeHit
		}
	}
	if r.Context().Err() != nil {
		return
	}
	if err == nil && !l.valid() {
		err = &hfclient.StatusError{Status: 403}
	}
	if err != nil {
		s.dlMetrics.requests[src][DownloadModePresign][DownloadOutcomeError].Add(1)
		var status *hfclient.StatusError
		if errors.As(err, &status) {
			w.WriteHeader(status.Status)
		} else {
			http.Error(w, "cannot prepare S3 download", 502)
		}
		return
	}
	location, err := signer.PresignGet(r.Context(), e.objectKey(), 3600)
	if err != nil {
		s.dlMetrics.requests[src][DownloadModePresign][DownloadOutcomeError].Add(1)
		http.Error(w, "cannot sign download", 502)
		return
	}
	s.dlMetrics.requests[src][DownloadModePresign][outcome].Add(1)
	if e.Size > 0 {
		s.dlMetrics.bytesPresignLogical.Add(uint64(e.Size))
	}
	w.Header().Set("Location", location)
	w.Header().Set("Cache-Control", "private, no-store")
	w.WriteHeader(http.StatusTemporaryRedirect)
}

func (s *Server) prepareObject(r *http.Request, l lease, e downloadEntry, target string, headers http.Header, a *lfsAction, src DownloadSource) (downloadEntry, DownloadOutcome, error) {
	if target == "" {
		return downloadEntry{}, DownloadOutcomeError, storage.ErrNotFound
	}
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, target, nil)
	if err != nil {
		return e, DownloadOutcomeError, err
	}
	req.Header = headers
	req.Header.Del("Range")
	req.Header.Set("Accept-Encoding", "identity")
	// Only reuse a digest authorized by this caller's batch or Resolve HEAD.
	var candidate downloadEntry
	if a != nil {
		candidate = downloadEntry{Digest: a.oid, Size: a.size, ETag: strconv.Quote(a.oid)}
	} else {
		head := req.Clone(r.Context())
		head.Method = http.MethodHead
		if e.ETag != "" {
			head.Header.Set("If-None-Match", e.ETag)
		}
		headStart := time.Now()
		resp, err := s.send(head)
		s.observeUpstream("hub_download_head", headStart, err)
		if err != nil {
			if e.Digest != "" {
				s.staleFallbacks.Add(1)
				return e, DownloadOutcomeStale, nil
			}
			return e, DownloadOutcomeError, err
		}
		resp.Body.Close()
		code := resp.StatusCode
		if code >= 500 && e.Digest != "" {
			s.staleFallbacks.Add(1)
			return e, DownloadOutcomeStale, nil
		}
		if code == 401 || code == 403 || code == 404 {
			if s.downloads.invalidate(l.path) {
				s.dlMetrics.invalidations[src].Add(1)
			}
			return e, DownloadOutcomeError, &hfclient.StatusError{Status: code}
		}
		linked := strings.Trim(resp.Header.Get("X-Linked-Etag"), "\"")
		if e.Digest != "" && (e.matches(resp) || code >= 200 && code < 400 && linked == e.Digest) {
			s.cacheHits.Add(1)
			e.Saved = time.Now()
			return e, DownloadOutcomeRevalidated, l.publish(r.Context(), e, false)
		}
		if code >= 200 && code < 400 && validDigest(linked) {
			if size, err := strconv.ParseInt(resp.Header.Get("X-Linked-Size"), 10, 64); err == nil && size >= 0 {
				candidate = downloadEntry{Digest: linked, Size: size, ETag: strconv.Quote(linked), Commit: resp.Header.Get("X-Repo-Commit")}
			}
		}
	}
	// Only the immutable payload is shared. Each path keeps its own authorization and metadata.
	fetch := func(ctx context.Context) (downloadEntry, error) {
		if candidate.Digest != "" {
			ok, err := s.downloads.store.Has(ctx, candidate.objectKey())
			if err != nil {
				return downloadEntry{}, err
			}
			if ok {
				return downloadEntry{Digest: candidate.Digest, Size: candidate.Size}, nil
			}
		}
		release, err := storage.AcquireTransfer(ctx)
		if err != nil {
			return downloadEntry{}, err
		}
		defer release()
		start := time.Now()
		resp, err := s.send(req.WithContext(ctx))
		s.observeUpstream("hub_download", start, err)
		if err != nil {
			return downloadEntry{}, err
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 || resp.Header.Get("Content-Range") != "" {
			if resp.StatusCode >= 400 && resp.StatusCode < 500 {
				return downloadEntry{}, &hfclient.StatusError{Status: resp.StatusCode}
			}
			return downloadEntry{}, storage.ErrNotFound
		}
		if candidate.Digest != "" {
			resp.Header.Set("X-Linked-Etag", candidate.Digest)
		}
		s.cacheMisses.Add(1)
		return s.saveDownload(r.WithContext(ctx), resp, a, nil, candidate.Digest != "")
	}
	var shared bool
	var entry downloadEntry
	if candidate.Digest != "" {
		entry, err, shared = s.downloads.blobs.DoContext(r.Context(), candidate.Digest, fetch)
	} else {
		entry, err = fetch(r.Context())
	}
	if err != nil {
		var status *hfclient.StatusError
		if errors.As(err, &status) && (status.Status == 401 || status.Status == 403 || status.Status == 404) && s.downloads.invalidate(l.path) {
			s.dlMetrics.invalidations[src].Add(1)
		}
		return e, DownloadOutcomeError, err
	}
	out := DownloadOutcomeMiss
	if shared || entry.Saved.IsZero() {
		if entry.Size != candidate.Size {
			return e, DownloadOutcomeError, storage.ErrSizeMismatch
		}
		entry = candidate
		entry.Saved = time.Now()
		out = DownloadOutcomeDedup
		s.cacheHits.Add(1)
	}
	return entry, out, l.publish(r.Context(), entry, true)
}

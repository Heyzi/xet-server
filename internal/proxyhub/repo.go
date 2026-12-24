package proxyhub

// repo.go: POST /api/repos/create (uncached write-through), GET
// /api/{repo_type}s/{repo_id}/revision/{revision} (cached read,
// delegating to Embedded), and POST
// /api/{repo_type}s/{repo_id}/branch/{branch} (uncached write-through).

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/guilt/xet-server/internal/auth"
	"github.com/guilt/xet-server/internal/hfclient"
	"github.com/guilt/xet-server/internal/hubserver"
)

// createRepoRequest is proxyhub's own copy of hubserver.
// createRepoRequest - duplicated (not imported) for the same reason as
// splitRepoPath (see its note in proxyhub.go): decodes the real Hub's
// wire request shape, which this package relays through unmodified
// rather than delegating to Embedded (only the real Hub can accept a
// repo creation).
type createRepoRequest struct {
	Name         string `json:"name"`
	Organization string `json:"organization"`
	Type         string `json:"type"`
}

// handleCreateRepo relays POST /api/repos/create to the real Hub
// unconditionally, then mirrors the effect into Embedded (non-fatal on
// failure - the caller's actual request already succeeded upstream).
func (s *Server) handleCreateRepo(w http.ResponseWriter, r *http.Request) {
	var req createRepoRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpErrorJSON(w, "invalid request body: "+err.Error(), http.StatusBadRequest)
		return
	}
	repoType := req.Type
	if repoType == "" {
		repoType = "model"
	}
	if err := s.Hub.CreateRepo(r.Context(), auth.CredentialFromRequest(r), req.Name, req.Organization, repoType); err != nil {
		writeUpstreamError(w, err)
		return
	}
	repoID := req.Name
	if req.Organization != "" {
		repoID = req.Organization + "/" + req.Name
	}
	if !s.NoCache {
		s.Embedded.IngestRepoInfo(repoType, repoID, "main")
	}
	writeJSON(w, map[string]string{"url": repoID})
}

// writeJSON is proxyhub's own copy of hubserver.writeJSON - duplicated
// (not imported) for the same reason as splitRepoPath (see its note in
// proxyhub.go).
func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(v); err != nil {
		slog.Error("proxyhub: encode response", "error", err)
	}
}

// handleRepoInfo implements GET /api/{repo_type}s/{repo_id}/revision/{revision}:
// serve from Embedded if repoType/repoID/revision is already known and
// fresh; otherwise fetch from upstream, ingest, and delegate. Unlike
// writeTreeJSON/writeResolveHeaders, the -no-cache path below writes
// hfclient.RepoInfo directly rather than a shape matching hubserver's
// own repoInfoResponse ({id, sha} vs {id, sha, private}): hfclient.
// RepoInfo never parses a "private" field off the real Hub's response
// in the first place, so there is no real value to round-trip here -
// inventing one would fabricate data this project explicitly avoids
// (see hubserver.resolve.go's anti-fabrication rationale). A caller
// relying on "private" from this endpoint only gets it via the cached
// path (served from Embedded, whose repoInfoResponse always includes
// it, currently always false - see hubserver.getOrCreateRepo).
func (s *Server) handleRepoInfo(w http.ResponseWriter, r *http.Request, repoType, repoID, revision string) {
	key := cacheKey(repoType, repoID, revision, credentialFingerprint(r))

	if s.NoCache {
		info, err := s.Hub.RepoInfo(r.Context(), auth.CredentialFromRequest(r), repoType, repoID, revision)
		if err != nil {
			writeUpstreamError(w, err)
			return
		}
		writeJSON(w, info)
		return
	}

	if gen, _, fresh := s.repoInfoFreshness.Get(key, s.CacheTTL); fresh {
		if s.serveCachedRepoInfo(w, r, repoType, repoID, revision, gen) {
			s.cacheHits.Add(1)
			return
		}
	}
	s.cacheMisses.Add(1)

	res, err, shared := s.repoInfoFlight.DoContext(r.Context(), key, func(ctx context.Context) (repoInfoFetch, error) {
		return s.fetchRepoInfo(r.WithContext(ctx), key, repoType, repoID, revision)
	})
	if shared {
		s.singleflightShared.Add(1)
	}
	if err != nil {
		// The upstream succeeded but the response was not cached: a
		// database error or a concurrent move to another commit.
		if res.info != nil {
			writeJSON(w, res.info)
			return
		}
		// Stale-fallback only for a credential that has itself fetched this
		// revision before. Embedded's data is global, but authorization is
		// not: serving it to a different caller whose upstream request just
		// failed (including 401/403 for a private repo) would leak another
		// caller's private metadata. The freshness key includes
		// credentialFingerprint, so "present" here means THIS credential
		// previously succeeded. The stale sibling list must still be the
		// one published at that generation.
		if !isAuthFailure(err) {
			if gen, known, _ := s.repoInfoFreshness.Get(key, -1); known {
				if s.serveCachedRepoInfo(w, r, repoType, repoID, revision, gen) {
					s.staleFallbacks.Add(1)
					return
				}
			} else if !s.Embedded.HasMetaStore() && s.Embedded.HasRevision(repoType, repoID, revision) {
				s.staleFallbacks.Add(1)
				s.Embedded.ServeHTTP(w, r)
				return
			}
		}
		writeUpstreamError(w, err)
		return
	}

	if !s.serveCachedRepoInfo(w, r, repoType, repoID, revision, res.generation) {
		// Another commit was published after this response.
		writeJSON(w, res.info)
	}
}

// repoInfoFetch is the shared result of one upstream repo-info fetch.
type repoInfoFetch struct {
	info       *hfclient.RepoInfo
	generation int64
}

// fetchRepoInfo fetches repo info and publishes the sibling list for the
// revision and for its commit. On a publication error it returns the info
// together with the error.
func (s *Server) fetchRepoInfo(r *http.Request, key, repoType, repoID, revision string) (repoInfoFetch, error) {
	ctx := r.Context()
	// Read before the upstream call: a newer commit published by another
	// request meanwhile must not be replaced by this answer.
	base, _, baseErr := s.Embedded.RevisionGeneration(ctx, repoType, repoID, revision)
	callCtx, cancel := s.callContext(r)
	defer cancel()
	start := time.Now()
	res, err := s.Hub.RepoInfo(callCtx, auth.CredentialFromRequest(r), repoType, repoID, revision)
	s.observeUpstream("hub_repo_info", start, err)
	if err != nil {
		return repoInfoFetch{}, err
	}
	if baseErr != nil {
		return repoInfoFetch{info: res}, baseErr
	}
	files := make([]hubserver.FileRef, len(res.Siblings))
	for i, sib := range res.Siblings {
		files[i].Path = sib.RFilename
	}
	gen, err := s.Embedded.PublishRevision(ctx, repoType, repoID, revision, hubserver.RevisionObservation{
		CommitOID:      res.SHA,
		BaseGeneration: base,
		Files:          files,
	})
	if err == nil && res.SHA != "" && res.SHA != revision {
		// A commit revision never moves, so it needs no generation check.
		_, err = s.Embedded.PublishRevision(ctx, repoType, repoID, res.SHA, hubserver.RevisionObservation{
			CommitOID:      res.SHA,
			BaseGeneration: hubserver.AnyGeneration,
			Files:          files,
		})
	}
	if err != nil {
		if !errors.Is(err, hubserver.ErrRevisionConflict) {
			slog.Warn("cache repo info", "error", err)
		}
		return repoInfoFetch{info: res}, err
	}
	s.repoInfoFreshness.Set(key, gen)
	return repoInfoFetch{info: res, generation: gen}, nil
}

// serveCachedRepoInfo serves the embedded repo info only if its sibling
// list is still the one published at generation.
func (s *Server) serveCachedRepoInfo(w http.ResponseWriter, r *http.Request, repoType, repoID, revision string, generation int64) bool {
	ok, err := s.Embedded.ServeRepoInfoAt(w, r, repoType, repoID, revision, generation)
	if err != nil {
		slog.Warn("read cached repo info", "error", err)
	}
	return ok
}

// handleCreateBranch relays POST /api/{repo_type}s/{repo_id}/branch/{branch}
// to the real Hub unconditionally, then mirrors the effect into Embedded.
func (s *Server) handleCreateBranch(w http.ResponseWriter, r *http.Request, repoType, repoID, branch string) {
	if err := s.Hub.CreateBranch(r.Context(), auth.CredentialFromRequest(r), repoType, repoID, branch); err != nil {
		writeUpstreamError(w, err)
		return
	}
	if !s.NoCache {
		s.Embedded.IngestRepoInfo(repoType, repoID, branch)
	}
	w.WriteHeader(http.StatusOK)
}

package proxyhub

// tree.go implements the cached read path for GET
// /api/{repo_type}s/{repo_id}/tree/{revision}[/{path_in_repo}], serving
// from Embedded (a real *hubserver.Server) once the revision's full
// file list is known and fresh - matching internal/hubserver's own
// handleListTree byte-for-byte, since it's the same code.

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
	"github.com/guilt/xet-server/internal/merklehash"
)

// handleListTree implements the endpoint described above.
//
// Consistency: the listing is fetched for one commit SHA, so every page and
// every entry belong to the same commit. The publication carries the
// revision generation read before the upstream request; if another replica
// moved the revision to a different commit in the meantime, the listing is
// served from the upstream response and not cached. The freshness entry
// stores the generation the listing was published at, and the cached path
// serves only a listing read at that generation.
func (s *Server) handleListTree(w http.ResponseWriter, r *http.Request, repoType, repoID, revision, pathInRepo string) {
	key := cacheKey(repoType, repoID, revision, credentialFingerprint(r))
	cred := auth.CredentialFromRequest(r)

	if s.NoCache {
		entries, err := s.Hub.ListTree(r.Context(), cred, repoType, repoID, revision)
		if err != nil {
			writeUpstreamError(w, err)
			return
		}
		writeTreeJSON(w, entries, pathInRepo)
		return
	}

	if gen, _, fresh := s.treeFreshness.Get(key, s.CacheTTL); fresh {
		if s.serveCachedTree(w, r, repoType, repoID, revision, pathInRepo, gen) {
			s.cacheHits.Add(1)
			return
		}
	}
	s.cacheMisses.Add(1)

	res, err, shared := s.treeFlight.DoContext(r.Context(), key, func(ctx context.Context) (treeFetch, error) {
		return s.fetchTree(r.WithContext(ctx), cred, key, repoType, repoID, revision)
	})
	if shared {
		s.singleflightShared.Add(1)
	}
	if err != nil {
		// The upstream succeeded but the listing was not cached: a
		// database error or a concurrent move to another commit.
		if res.entries != nil {
			writeTreeJSON(w, res.entries, pathInRepo)
			return
		}
		// Only this credential's own prior successful fetch may back a
		// stale serve - see handleRepoInfo's identical note. The stale
		// listing must still be the one published at that generation.
		if !isAuthFailure(err) {
			if gen, known, _ := s.treeFreshness.Get(key, -1); known {
				if s.serveCachedTree(w, r, repoType, repoID, revision, pathInRepo, gen) {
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

	if !s.serveCachedTree(w, r, repoType, repoID, revision, pathInRepo, res.generation) {
		// Another commit was published after this listing.
		writeTreeJSON(w, res.entries, pathInRepo)
	}
}

// treeFetch is the shared result of one upstream tree fetch.
type treeFetch struct {
	entries    []hfclient.TreeEntry
	generation int64
}

// fetchTree lists the revision at one commit and publishes the listing. On
// a publication error it returns the entries together with the error.
func (s *Server) fetchTree(r *http.Request, cred auth.CredentialHelper, key, repoType, repoID, revision string) (treeFetch, error) {
	ctx := r.Context()
	base, _, baseErr := s.Embedded.RevisionGeneration(ctx, repoType, repoID, revision)
	start := time.Now()
	commit := revision
	if !isCommitSHA(revision) {
		callCtx, cancel := s.callContext(r)
		sha, err := s.Hub.RevisionSHA(callCtx, cred, repoType, repoID, revision)
		cancel()
		if err != nil {
			s.observeUpstream("hub_tree", start, err)
			return treeFetch{}, err
		}
		commit = sha
	}
	res, err := s.Hub.ListTree(ctx, cred, repoType, repoID, commit)
	s.observeUpstream("hub_tree", start, err)
	if err != nil {
		return treeFetch{}, err
	}
	if res == nil {
		res = []hfclient.TreeEntry{}
	}
	if baseErr != nil {
		return treeFetch{entries: res}, baseErr
	}
	files := make([]hubserver.FileRef, 0, len(res))
	for _, e := range res {
		// The upstream tree interleaves real files with directory
		// entries (type "directory", size 0, a tree OID rather than file
		// content). The embedded hubserver has no folder concept - every
		// IngestFile records ends up served as "type": "file" (see
		// internal/hubserver/tree.go), so recording a directory here
		// would make huggingface_hub's snapshot_download build a
		// RepoFile for it and try to resolve it, which 404s - exactly
		// the bigcode/the-stack-v2 failure (top-level "data" folder).
		if e.Type != "file" {
			continue
		}
		xetHash := parseXetHashHex(e.XetHash)
		s.recordFileSize(xetHash, e.Size)
		files = append(files, hubserver.FileRef{Path: e.Path, SHA256Hex: e.OID, Size: e.Size, XetHash: xetHash})
	}
	gen, err := s.Embedded.PublishRevision(ctx, repoType, repoID, revision, hubserver.RevisionObservation{
		CommitOID:      commit,
		BaseGeneration: base,
		Files:          files,
	})
	if err != nil {
		if !errors.Is(err, hubserver.ErrRevisionConflict) {
			slog.Warn("cache tree", "error", err)
		}
		return treeFetch{entries: res}, err
	}
	s.treeFreshness.Set(key, gen)
	return treeFetch{entries: res, generation: gen}, nil
}

// serveCachedTree serves the embedded listing only if it is still the one
// published at generation.
func (s *Server) serveCachedTree(w http.ResponseWriter, r *http.Request, repoType, repoID, revision, pathInRepo string, generation int64) bool {
	ok, err := s.Embedded.ServeTreeAt(w, r, repoType, repoID, revision, pathInRepo, generation)
	if err != nil {
		slog.Warn("read cached tree", "error", err)
	}
	return ok
}

// isCommitSHA reports whether revision is a full hexadecimal git commit ID.
// Such a revision is immutable and needs no resolution.
func isCommitSHA(revision string) bool {
	if len(revision) != 40 && len(revision) != 64 {
		return false
	}
	for i := 0; i < len(revision); i++ {
		c := revision[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// writeTreeJSON is the -no-cache path's own response writer, matching
// hubserver's exact wire shape (a bare JSON array - see
// internal/hubserver/tree.go's doc comment on why) without needing
// Embedded at all. Non-file entries (directories) are filtered out so the
// -no-cache path can never hand a client a directory masquerading as a
// file either.
func writeTreeJSON(w http.ResponseWriter, entries []hfclient.TreeEntry, pathInRepo string) {
	filtered := make([]hfclient.TreeEntry, 0, len(entries))
	for _, e := range entries {
		if e.Type != "file" {
			continue
		}
		if pathInRepo != "" && !isUnderPath(e.Path, pathInRepo) {
			continue
		}
		filtered = append(filtered, e)
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(filtered); err != nil {
		slog.Error("proxyhub: encode response", "error", err)
	}
}

// parseXetHashHex parses hex (a tree entry's optional XetHash field) into
// a merklehash.Hash, or the zero Hash if hex is empty or malformed -
// this is a best-effort enrichment (letting a subsequent local resolve
// skip its own CAS lookup), never a hard failure: a tree listing without
// this field is still perfectly usable.
func parseXetHashHex(hex string) merklehash.Hash {
	if hex == "" {
		return merklehash.Hash{}
	}
	h, err := merklehash.FromHex(hex)
	if err != nil {
		return merklehash.Hash{}
	}
	return h
}

// isUnderPath is proxyhub's own copy of hubserver.isUnderPath -
// duplicated (not imported) for the same reason as splitRepoPath (see
// its note in proxyhub.go): an unexported helper of a package this one
// only otherwise touches through its exported surface.
func isUnderPath(path, pathInRepo string) bool {
	if path == pathInRepo {
		return true
	}
	return len(path) > len(pathInRepo) && path[:len(pathInRepo)] == pathInRepo && path[len(pathInRepo)] == '/'
}

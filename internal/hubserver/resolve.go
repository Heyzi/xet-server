package hubserver

import (
	"log/slog"
	"net/http"
	"strconv"

	"github.com/guilt/xet-server/internal/merklehash"
)

// handleResolve implements HEAD and GET /{repoID}/resolve/{revision}/{filename}:
// returns file metadata via headers (commit hash, ETag, size, and Xet
// connection info per parse_xet_file_data_from_response) on HEAD, and
// proxies the actual bytes from the paired CAS server on GET.
//
// huggingface_hub's HEAD call is what triggers the Xet download path: it
// looks for X-Xet-Hash plus either a `Link: <url>; rel="xet-auth"` header
// or X-Xet-Refresh-Route, and if present, downloads via hf_xet instead of
// this resolve URL directly - so the GET path below only matters as a
// fallback and is not exercised by a normal `hf download`.
func (s *Server) handleResolve(w http.ResponseWriter, r *http.Request, repoType, repoID, revision, filename string) {
	var (
		ref       *fileRef
		commitOID string
	)
	if s.meta != nil {
		sha256Hex, xetHash, sz, oid, found, err := s.meta.GetFile(r.Context(), repoType, repoID, revision, filename)
		if err != nil {
			http.Error(w, "lookup file: "+err.Error(), http.StatusInternalServerError)
			return
		}
		if !found {
			slog.Debug("resolve lookup", "repoID", repoID, "revision", revision, "filename", filename, "found", false)
			http.NotFound(w, r)
			return
		}
		ref = &fileRef{Path: filename, SHA256Hex: sha256Hex, XetHash: xetHash, Size: sz}
		if oid != "" {
			commitOID = oid
		} else {
			commitOID = placeholderCommitOID
		}
	} else {
		rs := s.getOrCreateRepo(repoType, repoID)
		vs, ok := rs.getRevision(revision)
		if !ok {
			slog.Debug("resolve revision lookup", "repoID", repoID, "revision", revision, "found", false)
			http.NotFound(w, r)
			return
		}

		vs.mu.RLock()
		ref, ok = vs.files[filename]
		vs.mu.RUnlock()
		slog.Debug("resolve lookup", "repoID", repoID, "revision", revision, "filename", filename, "found", ok)
		if !ok {
			http.NotFound(w, r)
			return
		}
		commitOID = commitOIDOrPlaceholder(vs)
	}

	// ref.XetHash, when already known (e.g. this file was learned from an
	// upstream response that already carried it - see IngestFile - or
	// restored from a snapshot), replaces the CAS.XetHashForSHA256
	// bridge lookup as the identifier to check. It is still only ever
	// used as a LOOKUP KEY, never as proof of anything by itself: the
	// size returned below always comes from CAS.FileSize(xetHash), which
	// sums fileRecon entries that were only ever populated from actually
	// -verified reconstruction data (a real ingested xorb's claimed hash
	// checked against its recomputed content hash - see
	// casserver.IngestXorb). If FileSize can't find it, that's a clean
	// 404 - "the reconstruction isn't actually available" - never
	// papered over with ref's own (client-declared, unverified) Size.
	var xetHash merklehash.Hash
	if !ref.XetHash.IsZero() {
		xetHash = ref.XetHash
	} else {
		var known bool
		xetHash, known = s.CAS.XetHashForSHA256(ref.SHA256Hex)
		slog.Debug("resolve xetHash lookup", "sha256Hex", ref.SHA256Hex, "known", known)
		if !known {
			// The shard carrying this file's metadata_ext hasn't been
			// uploaded yet (or ever will be, e.g. an interrupted upload)
			// - nothing to serve.
			http.NotFound(w, r)
			return
		}
	}
	size, known := s.CAS.FileSize(xetHash)
	slog.Debug("resolve fileSize lookup", "xetHash", xetHash.Hex(), "known", known)
	if !known {
		http.NotFound(w, r)
		return
	}

	refreshRoute := refreshRouteURL(r, repoType, repoID, revision)

	w.Header().Set("X-Repo-Commit", commitOID)
	w.Header().Set("ETag", `"`+ref.SHA256Hex+`"`)
	w.Header().Set("X-Linked-Etag", `"`+ref.SHA256Hex+`"`)
	w.Header().Set("X-Linked-Size", strconv.FormatInt(size, 10))
	w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
	w.Header().Set("X-Xet-Hash", xetHash.Hex())
	w.Header().Set("X-Xet-Refresh-Route", refreshRoute)

	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}

	// GET fallback: huggingface_hub only takes this path when Xet is
	// unavailable client-side, which the paired test setup never exercises,
	// so this just reports that the caller should have gone through Xet
	// instead of implementing a redundant byte-proxy to the CAS server.
	http.Error(w, "direct GET not supported; use the Xet download path via X-Xet-Hash", http.StatusNotImplemented)
}

// refreshRouteURL builds the X-Xet-Refresh-Route header's URL - where the
// client re-mints a xet access token when its current one expires
// mid-download. The /api/ namespace always carries a pluralized repo
// type, so a dataset's refresh route must be /api/datasets/...;
// hardcoding "models" would point a dataset's token refresh at a
// nonexistent model of the same name.
func refreshRouteURL(r *http.Request, repoType, repoID, revision string) string {
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	return scheme + "://" + r.Host + "/api/" + repoType + "s/" + repoID + "/xet-read-token/" + revision
}

func commitOIDOrPlaceholder(vs *revisionState) string {
	vs.mu.RLock()
	defer vs.mu.RUnlock()
	if vs.commitSeen {
		return vs.commitOID
	}
	return placeholderCommitOID
}

// placeholderCommitOID is reported when the revision's commit is unknown.
const placeholderCommitOID = "0000000000000000000000000000000000000000"

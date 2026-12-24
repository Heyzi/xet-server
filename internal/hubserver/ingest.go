// ingest.go defines the API a caller embedding this Server as a caching
// layer (internal/proxyhub, wrapping this server instead of rebuilding
// its repoState/revisionState model independently) uses to record a
// repo/revision/file it learned about from an upstream Hub response,
// exactly as if a real client had committed it through the normal write
// path (handleCommit/handleCreateBranch) - so a caching proxy sitting in
// front of the real huggingface.co and this Server end up with identical
// state for anything the proxy has touched, and a plain xetd pointed at
// the same -data directory afterward serves it with zero migration step.
// See internal/casserver's own IngestXorb/IngestShard for the CAS-side
// counterpart to this pattern.
package hubserver

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/guilt/xet-server/internal/merklehash"
)

// IngestRepoInfo ensures repoType/repoID/revision exist locally - the
// same side effect handleRepoInfo's own repo/revision lookups already
// have (getOrCreateRepo always creates on first touch; a revision is
// only created here, not looked up, so this always leaves it present
// afterward, unlike handleRepoInfo's read-only getRevision check). A
// caller that only learned "this repo/revision exists" from an upstream
// repo-info response - with no actual file contents yet - uses this
// alone; IngestFile (below) is for when file contents are also known.
func (s *Server) markDirty() { s.dirty.Add(1) }

// IsDirty reports whether any repo/revision/file changed since the last Snapshot.
func (s *Server) IsDirty() bool { return s.dirty.Load() != s.savedGen.Load() }

func (s *Server) IngestRepoInfo(repoType, repoID, revision string) {
	if s.meta != nil {
		if err := s.meta.EnsureRevision(context.Background(), repoType, repoID, revision); err != nil {
			slog.Warn("hubserver: ingest repo info failed", "repoID", repoID, "revision", revision, "error", err)
		}
		return
	}
	rs := s.getOrCreateRepo(repoType, repoID)
	rs.getOrCreateRevision(revision)
	s.markDirty()
}

// IngestFile records path's existence and metadata within
// repoType/repoID/revision as if it had been committed - for a caller
// that learned about it from an upstream tree-listing or resolve
// response rather than a real commit ndjson payload. xetHash may be the
// zero Hash if not yet known (matching a freshly-committed file before
// resolve.go's lazy CAS backfill runs - see fileRef's own doc comment);
// callers that do already know it (e.g. a tree-listing response's
// xetHash field, or a resolve response's X-Xet-Hash header) should pass
// it so a subsequent local resolve doesn't need its own CAS lookup.
func (s *Server) IngestFile(repoType, repoID, revision, path, sha256Hex string, size int64, xetHash merklehash.Hash) {
	if s.meta != nil {
		if err := s.meta.MergeFile(context.Background(), repoType, repoID, revision, path, sha256Hex, size, xetHash); err != nil {
			slog.Warn("hubserver: ingest file failed", "repoID", repoID, "revision", revision, "path", path, "error", err)
		}
		return
	}
	rs := s.getOrCreateRepo(repoType, repoID)
	vs := rs.getOrCreateRevision(revision)
	vs.mu.Lock()
	mergeFileLocked(vs, path, sha256Hex, size, xetHash)
	vs.mu.Unlock()
	s.markDirty()
}

// mergeFileLocked records one file observation. The caller holds vs.mu.
func mergeFileLocked(vs *revisionState, path, sha256Hex string, size int64, xetHash merklehash.Hash) {
	// Repo-info's sibling list and tree listings can both arrive without a
	// per-file Xet hash (or with size 0). Both are useful for existence/
	// listing, but neither may clobber richer resolve/tree metadata already
	// learned for the same path: a concurrent upstream repo-info response
	// used to overwrite a real XetHash with zero, after which the fast-path
	// resolve 404'd until the next live resolve repaired it. Merge the
	// missing fields instead of replacing them.
	if existing, ok := vs.files[path]; ok {
		// Only fill gaps while both known identifiers still agree.
		changed := (sha256Hex != "" && sha256Hex != existing.SHA256Hex) ||
			(!xetHash.IsZero() && !existing.XetHash.IsZero() && xetHash != existing.XetHash)
		if !changed {
			if sha256Hex == "" {
				sha256Hex = existing.SHA256Hex
			}
			if size == 0 {
				size = existing.Size
			}
			if xetHash.IsZero() {
				xetHash = existing.XetHash
			}
		}
	}
	vs.files[path] = &fileRef{Path: path, SHA256Hex: sha256Hex, Size: size, XetHash: xetHash}
}

// HasResolvableFile reports whether path has a non-zero Xet hash in the
// embedded index. A tree/repo-info entry can exist with only a path (or a
// zero hash) for a non-Xet small file; serving that through the embedded
// resolve handler would 404. The proxy uses this to decide whether its
// tree-metadata fast path is safe, falling through to the live Hub relay
// for non-Xet files instead.
func (s *Server) HasResolvableFile(repoType, repoID, revision, path string) bool {
	if s.meta != nil {
		_, xetHash, _, _, found, err := s.meta.GetFile(context.Background(), repoType, repoID, revision, path)
		if err != nil {
			slog.Warn("hubserver: check resolvable file failed", "repoID", repoID, "revision", revision, "path", path, "error", err)
			return false
		}
		return found && !xetHash.IsZero()
	}
	s.mu.RLock()
	rs := s.repos[repoKey{repoType, repoID}]
	s.mu.RUnlock()
	if rs == nil {
		return false
	}
	rs.mu.RLock()
	vs := rs.revisions[revision]
	rs.mu.RUnlock()
	if vs == nil {
		return false
	}
	vs.mu.RLock()
	ref := vs.files[path]
	vs.mu.RUnlock()
	return ref != nil && !ref.XetHash.IsZero()
}

// FileSizesByXetHash returns every known non-zero file Xet hash paired with
// the size upstream declared for it. A proxy embedding this server uses it
// to rehydrate its in-memory verified-size index after loading a snapshot:
// the snapshot persists file refs (path, size, XetHash) but not the proxy's
// separate size map, so without this a post-restart resolve fallback would
// find the file hash but not its size and 404 a perfectly cacheable file.
func (s *Server) FileSizesByXetHash() map[merklehash.Hash]int64 {
	if s.meta != nil {
		sizes, err := s.meta.FileSizesByXetHash(context.Background())
		if err != nil {
			slog.Warn("hubserver: file sizes lookup failed", "error", err)
			return make(map[merklehash.Hash]int64)
		}
		return sizes
	}
	s.mu.RLock()
	repos := make([]*repoState, 0, len(s.repos))
	for _, rs := range s.repos {
		repos = append(repos, rs)
	}
	s.mu.RUnlock()

	sizes := make(map[merklehash.Hash]int64)
	for _, rs := range repos {
		rs.mu.RLock()
		revs := make([]*revisionState, 0, len(rs.revisions))
		for _, vs := range rs.revisions {
			revs = append(revs, vs)
		}
		rs.mu.RUnlock()
		for _, vs := range revs {
			vs.mu.RLock()
			for _, ref := range vs.files {
				if ref.XetHash.IsZero() || ref.Size <= 0 {
					continue
				}
				if _, ok := sizes[ref.XetHash]; !ok {
					sizes[ref.XetHash] = ref.Size
				}
			}
			vs.mu.RUnlock()
		}
	}
	return sizes
}

// IngestCommit records commitOID as repoType/repoID/revision's current
// commit - for a caller that relayed a real commit write-through to the
// real Hub (which mints the actual commitOID) rather than generating one
// itself. Using the REAL upstream commit OID here, instead of this
// server's own randomCommitOID generator (see commit.go's
// handleCommit), matters: a fabricated OID unrelated to the real repo's
// actual history would make X-Repo-Commit lie about what was actually
// committed upstream.
func (s *Server) IngestCommit(repoType, repoID, revision, commitOID string) {
	if s.meta != nil {
		if err := s.meta.SetCommit(context.Background(), repoType, repoID, revision, commitOID); err != nil {
			slog.Warn("hubserver: ingest commit failed", "repoID", repoID, "revision", revision, "error", err)
		}
		return
	}
	rs := s.getOrCreateRepo(repoType, repoID)
	vs := rs.getOrCreateRevision(revision)
	vs.mu.Lock()
	if !vs.commitSeen || vs.commitOID != commitOID {
		vs.generation++
	}
	vs.commitOID = commitOID
	vs.commitSeen = true
	vs.mu.Unlock()
	s.markDirty()
}

// HasRepo reports whether repoType/repoID has been touched locally
// (created, even with no revisions committed to beyond the implicit
// default). Unlike HasRevision/HasFile, no caller embedding this Server
// currently branches on this in production - proxyhub decides whether a
// request can be served locally via HasRevision/HasFile directly, since
// those already imply the repo exists. Exported for test/diagnostic
// observability (see ingest_test.go and proxyhub_test.go).
func (s *Server) HasRepo(repoType, repoID string) bool {
	if s.meta != nil {
		ok, err := s.meta.HasRepo(context.Background(), repoType, repoID)
		if err != nil {
			slog.Warn("hubserver: has repo check failed", "repoID", repoID, "error", err)
			return false
		}
		return ok
	}
	key := repoKey{repoType: repoType, repoID: repoID}
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.repos[key]
	return ok
}

// HasRevision reports whether repoType/repoID has revision locally,
// without creating it (unlike getOrCreateRevision's own read side,
// getRevision, this is exported and does not require the caller to
// already hold a *repoState).
func (s *Server) HasRevision(repoType, repoID, revision string) bool {
	if s.meta != nil {
		ok, err := s.meta.HasRevision(context.Background(), repoType, repoID, revision)
		if err != nil {
			slog.Warn("hubserver: has revision check failed", "repoID", repoID, "revision", revision, "error", err)
			return false
		}
		return ok
	}
	key := repoKey{repoType: repoType, repoID: repoID}
	s.mu.RLock()
	rs, ok := s.repos[key]
	s.mu.RUnlock()
	if !ok {
		return false
	}
	_, ok = rs.getRevision(revision)
	return ok
}

// HasFile reports whether path has been recorded (via a real commit or
// IngestFile) under repoType/repoID/revision.
func (s *Server) HasFile(repoType, repoID, revision, path string) bool {
	if s.meta != nil {
		_, _, _, _, found, err := s.meta.GetFile(context.Background(), repoType, repoID, revision, path)
		if err != nil {
			slog.Warn("hubserver: has file check failed", "repoID", repoID, "revision", revision, "path", path, "error", err)
			return false
		}
		return found
	}
	key := repoKey{repoType: repoType, repoID: repoID}
	s.mu.RLock()
	rs, ok := s.repos[key]
	s.mu.RUnlock()
	if !ok {
		return false
	}
	vs, ok := rs.getRevision(revision)
	if !ok {
		return false
	}
	vs.mu.RLock()
	defer vs.mu.RUnlock()
	_, ok = vs.files[path]
	return ok
}

// IngestFiles publishes a listing with no known commit. It never replaces
// metadata of a revision whose commit is known; see PublishRevision.
func (s *Server) IngestFiles(ctx context.Context, rt, id, rev string, files []FileRef) error {
	_, err := s.PublishRevision(ctx, rt, id, rev, RevisionObservation{BaseGeneration: AnyGeneration, Files: files})
	return err
}

// IngestRevision records files that belong to commit oid with no
// concurrency check. Callers that fetched the data from upstream should use
// PublishRevision with the generation read before the upstream request.
func (s *Server) IngestRevision(ctx context.Context, rt, id, rev, oid string, files []FileRef) error {
	_, err := s.PublishRevision(ctx, rt, id, rev, RevisionObservation{CommitOID: oid, BaseGeneration: AnyGeneration, Files: files})
	return err
}

// AnyGeneration disables the generation check in RevisionObservation.
const AnyGeneration int64 = -1

// ErrRevisionConflict means that the revision moved to another commit after
// the observation's BaseGeneration was read. The observation was not
// applied; the caller may still serve it, but must not cache it.
var ErrRevisionConflict = errors.New("hubserver: revision changed during the upstream request")

// RevisionObservation is file metadata learned from one upstream response.
//
// Rules applied by PublishRevision, atomically per revision:
//   - CommitOID equals the stored commit: files are merged. The content of
//     one commit is immutable, so the order of observations does not matter.
//   - CommitOID is empty: if the revision has a known commit, files only
//     fill missing fields of existing rows; no row is added or replaced.
//     Such an observation can be late or belong to another commit, and
//     the file set of a commit changes only with its generation. Without
//     a known commit, files are merged.
//   - CommitOID differs from the stored commit: if BaseGeneration is the
//     current generation (or AnyGeneration), the revision moves to
//     CommitOID. All file rows are replaced by Files, because rows of the
//     previous commit are not known to be valid, and the generation
//     increases. Otherwise another observation of a different commit was
//     published after BaseGeneration was read; nothing is changed and
//     ErrRevisionConflict is returned.
type RevisionObservation struct {
	CommitOID string
	// BaseGeneration is the RevisionGeneration value read before the
	// upstream request started, or AnyGeneration.
	BaseGeneration int64
	Files          []FileRef
}

// RevisionGeneration returns the generation of repoType/repoID/revision and
// whether the revision exists. The generation changes each time the
// revision moves to another commit. A caller that remembers it can detect
// that cached data of the revision was replaced.
func (s *Server) RevisionGeneration(ctx context.Context, rt, id, rev string) (int64, bool, error) {
	if s.meta != nil {
		return s.meta.RevisionGeneration(ctx, rt, id, rev)
	}
	s.mu.RLock()
	rs, ok := s.repos[repoKey{repoType: rt, repoID: id}]
	s.mu.RUnlock()
	if !ok {
		return 0, false, nil
	}
	vs, ok := rs.getRevision(rev)
	if !ok {
		return 0, false, nil
	}
	vs.mu.RLock()
	defer vs.mu.RUnlock()
	return vs.generation, true, nil
}

// PublishRevision applies obs; see RevisionObservation for the rules. It
// returns the generation of the revision after the call.
func (s *Server) PublishRevision(ctx context.Context, rt, id, rev string, obs RevisionObservation) (int64, error) {
	for _, f := range obs.Files {
		if f.Size < 0 {
			return 0, fmt.Errorf("hubserver: negative size %d for %q", f.Size, f.Path)
		}
	}
	if s.meta != nil {
		return s.meta.PublishRevision(ctx, rt, id, rev, obs)
	}
	rs := s.getOrCreateRepo(rt, id)
	vs := rs.getOrCreateRevision(rev)
	vs.mu.Lock()
	defer func() {
		vs.mu.Unlock()
		s.markDirty()
	}()
	sameCommit := obs.CommitOID != "" && vs.commitSeen && vs.commitOID == obs.CommitOID
	switch {
	case sameCommit:
		for _, f := range obs.Files {
			mergeFileLocked(vs, f.Path, f.SHA256Hex, f.Size, f.XetHash)
		}
	case obs.CommitOID == "":
		for _, f := range obs.Files {
			if vs.commitSeen {
				fillFileLocked(vs, f)
			} else {
				mergeFileLocked(vs, f.Path, f.SHA256Hex, f.Size, f.XetHash)
			}
		}
	default:
		if obs.BaseGeneration != AnyGeneration && obs.BaseGeneration != vs.generation {
			return vs.generation, ErrRevisionConflict
		}
		vs.files = make(map[string]*fileRef, len(obs.Files))
		for _, f := range obs.Files {
			vs.files[f.Path] = &fileRef{Path: f.Path, SHA256Hex: f.SHA256Hex, Size: f.Size, XetHash: f.XetHash}
		}
		vs.commitOID = obs.CommitOID
		vs.commitSeen = true
		vs.generation++
	}
	return vs.generation, nil
}

// fillFileLocked fills empty fields of an existing file when the known
// identifiers agree. It never adds a file: an observation without a commit
// cannot prove that a path belongs to the known commit. The caller holds
// vs.mu.
func fillFileLocked(vs *revisionState, f FileRef) {
	existing, ok := vs.files[f.Path]
	if !ok {
		return
	}
	if (f.SHA256Hex != "" && existing.SHA256Hex != "" && f.SHA256Hex != existing.SHA256Hex) ||
		(!f.XetHash.IsZero() && !existing.XetHash.IsZero() && f.XetHash != existing.XetHash) {
		return
	}
	merged := *existing
	if merged.SHA256Hex == "" {
		merged.SHA256Hex = f.SHA256Hex
	}
	if merged.XetHash.IsZero() {
		merged.XetHash = f.XetHash
	}
	if merged.Size == 0 {
		merged.Size = f.Size
	}
	vs.files[f.Path] = &merged
}

func (s *Server) SharedFileSize(hash merklehash.Hash) (int64, bool) {
	size, ok, err := s.meta.FileSize(context.Background(), hash)
	if err != nil {
		slog.Warn("lookup shared file size", "error", err)
	}
	return size, ok
}

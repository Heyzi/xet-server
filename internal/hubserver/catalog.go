package hubserver

import (
	"context"
	"log/slog"
	"sort"

	"github.com/guilt/xet-server/internal/merklehash"
)

// CachedFile summarizes public metadata for one indexed file entry.
type CachedFile struct {
	XetHash merklehash.Hash
	Size    int64
}

// CachedRevision summarizes public metadata for one cached repo revision.
// It never includes tokens, credentials, or lock owner details.
type CachedRevision struct {
	RepoType     string
	RepoID       string
	Revision     string
	FileCount    int
	XetFileCount int
	TotalSize    int64
	SizeKnown    bool
	Files        []CachedFile
	CachedFiles  int
	CachedBytes  int64
}

// ListCachedRevisions returns a snapshot of all cached repo/revision metadata
// (including entries restored from a snapshot), sorted by RepoID then Revision.
func (s *Server) ListCachedRevisions() []CachedRevision {
	if s.meta != nil {
		var out []CachedRevision
		err := s.meta.ForEachCachedRevision(context.Background(), func(repoType, repoID, revision string, xetHashes []merklehash.Hash, sizes []int64) {
			files := make([]CachedFile, len(sizes))
			var totalSize int64
			var sizeKnown bool
			var xetCount int
			for i := range sizes {
				files[i] = CachedFile{XetHash: xetHashes[i], Size: sizes[i]}
				if !xetHashes[i].IsZero() {
					xetCount++
				}
				if sizes[i] > 0 {
					totalSize += sizes[i]
					sizeKnown = true
				}
			}
			out = append(out, CachedRevision{
				RepoType:     repoType,
				RepoID:       repoID,
				Revision:     revision,
				FileCount:    len(sizes),
				XetFileCount: xetCount,
				TotalSize:    totalSize,
				SizeKnown:    sizeKnown,
				Files:        files,
			})
		})
		if err != nil {
			slog.Warn("hubserver: list cached revisions failed", "error", err)
			return nil
		}
		return out
	}
	s.mu.RLock()
	keys := make([]repoKey, 0, len(s.repos))
	states := make([]*repoState, 0, len(s.repos))
	for k, rs := range s.repos {
		keys = append(keys, k)
		states = append(states, rs)
	}
	s.mu.RUnlock()

	var out []CachedRevision
	for i, key := range keys {
		rs := states[i]
		rs.mu.RLock()
		revNames := make([]string, 0, len(rs.revisions))
		revStates := make([]*revisionState, 0, len(rs.revisions))
		for name, vs := range rs.revisions {
			revNames = append(revNames, name)
			revStates = append(revStates, vs)
		}
		rs.mu.RUnlock()

		for j, revName := range revNames {
			vs := revStates[j]
			vs.mu.RLock()
			fileCount := len(vs.files)
			files := make([]CachedFile, 0, fileCount)
			var totalSize int64
			var sizeKnown bool
			var xetCount int
			for _, f := range vs.files {
				files = append(files, CachedFile{XetHash: f.XetHash, Size: f.Size})
				if !f.XetHash.IsZero() {
					xetCount++
				}
				if f.Size > 0 {
					totalSize += f.Size
					sizeKnown = true
				}
			}
			vs.mu.RUnlock()

			out = append(out, CachedRevision{
				RepoType:     key.repoType,
				RepoID:       key.repoID,
				Revision:     revName,
				FileCount:    fileCount,
				XetFileCount: xetCount,
				TotalSize:    totalSize,
				SizeKnown:    sizeKnown,
				Files:        files,
			})
		}
	}

	sort.Slice(out, func(i, j int) bool {
		if out[i].RepoID != out[j].RepoID {
			return out[i].RepoID < out[j].RepoID
		}
		if out[i].Revision != out[j].Revision {
			return out[i].Revision < out[j].Revision
		}
		return out[i].RepoType < out[j].RepoType
	})
	return out
}

// RevisionStats avoids materializing individual paths for the shared catalog.
func (s *Server) RevisionStats(ctx context.Context) ([]CachedRevision, error) {
	if s.meta != nil {
		return s.meta.RevisionStats(ctx)
	}
	return s.ListCachedRevisions(), nil
}

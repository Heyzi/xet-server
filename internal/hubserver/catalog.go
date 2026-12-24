package hubserver

import "sort"

// CachedRevision summarizes public metadata for one cached repo revision.
// It never includes tokens, credentials, or lock owner details.
type CachedRevision struct {
	RepoType  string
	RepoID    string
	Revision  string
	FileCount int
	TotalSize int64
	SizeKnown bool
}

// ListCachedRevisions returns a snapshot of all cached repo/revision metadata
// (including entries restored from a snapshot), sorted by RepoID then Revision.
func (s *Server) ListCachedRevisions() []CachedRevision {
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
			var totalSize int64
			var sizeKnown bool
			for _, f := range vs.files {
				if f.Size > 0 {
					totalSize += f.Size
					sizeKnown = true
				}
			}
			vs.mu.RUnlock()

			out = append(out, CachedRevision{
				RepoType:  key.repoType,
				RepoID:    key.repoID,
				Revision:  revName,
				FileCount: fileCount,
				TotalSize: totalSize,
				SizeKnown: sizeKnown,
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

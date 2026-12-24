package hubserver

import (
	"context"
	"time"

	"github.com/guilt/xet-server/internal/merklehash"
)

// MetaStore is the optional shared metadata backend (e.g. pgstore.HubStore)
// that lets multiple Hub replicas share repos, revisions, files, and
// linearizable git-lfs locks without local snapshot files.
type MetaStore interface {
	EnsureRepo(ctx context.Context, repoType, repoID string) error
	HasRepo(ctx context.Context, repoType, repoID string) (bool, error)
	EnsureRevision(ctx context.Context, repoType, repoID, revision string) error
	HasRevision(ctx context.Context, repoType, repoID, revision string) (bool, error)
	GetCommitOID(ctx context.Context, repoType, repoID, revision string) (oid string, seen bool, exists bool, err error)
	SetCommit(ctx context.Context, repoType, repoID, revision, commitOID string) error
	CommitFiles(ctx context.Context, repoType, repoID, revision, commitOID string, paths, sha256Hexes []string, sizes []int64) error
	// RevisionGeneration returns the revision's commit generation; see
	// RevisionObservation.
	RevisionGeneration(ctx context.Context, repoType, repoID, revision string) (generation int64, exists bool, err error)
	// PublishRevision applies obs atomically and returns the resulting
	// generation. It returns ErrRevisionConflict when obs names another
	// commit and the generation is no longer obs.BaseGeneration.
	PublishRevision(ctx context.Context, repoType, repoID, revision string, obs RevisionObservation) (int64, error)
	FileSize(ctx context.Context, hash merklehash.Hash) (int64, bool, error)
	RevisionStats(ctx context.Context) ([]CachedRevision, error)
	MergeFile(ctx context.Context, repoType, repoID, revision, path, sha256Hex string, size int64, xetHash merklehash.Hash) error
	GetFile(ctx context.Context, repoType, repoID, revision, path string) (sha256Hex string, xetHash merklehash.Hash, size int64, commitOID string, found bool, err error)
	// ListPaths reads the file names and the generation of a revision in one
	// consistent snapshot.
	ListPaths(ctx context.Context, repoType, repoID, revision string) (paths []string, generation int64, exists bool, err error)
	// ListFiles reads the files and the generation of a revision in one
	// consistent snapshot.
	ListFiles(ctx context.Context, repoType, repoID, revision, pathInRepo string) (files []FileRef, generation int64, exists bool, err error)
	FileSHA256s(ctx context.Context) ([]string, error)
	FileSizesByXetHash(ctx context.Context) (map[merklehash.Hash]int64, error)
	ForEachCachedRevision(ctx context.Context, fn func(repoType, repoID, revision string, xetHashes []merklehash.Hash, sizes []int64)) error

	CreateLock(ctx context.Context, repoType, repoID, id, path, owner string, lockedAt time.Time) (conflict bool, exID, exPath, exOwner string, exLockedAt time.Time, err error)
	ListLocks(ctx context.Context, repoType, repoID string, fn func(id, path, owner string, lockedAt time.Time)) error
	LookupLock(ctx context.Context, repoType, repoID, id string) (path, owner string, lockedAt time.Time, found bool, err error)
	RemoveLock(ctx context.Context, repoType, repoID, id string) error
}

// SetMetaStore configures an external shared metadata store (such as
// PostgreSQL) for repos, revisions, files, and git-lfs locks. Must be called
// before serving traffic.
func (s *Server) SetMetaStore(m MetaStore) {
	s.meta = m
	if m != nil {
		s.locks = pgLockStore{meta: m}
	}
}

// HasMetaStore reports whether an external shared metadata store is active.
func (s *Server) HasMetaStore() bool {
	return s.meta != nil
}

// pgLockStore implements lockStore using MetaStore's atomic UNIQUE constraint
// on (repo_type, repo_id, path), giving linearizable lock ownership across
// any number of replicas.
type pgLockStore struct {
	meta MetaStore
}

func (p pgLockStore) Create(repoID string, lock lfsLock) (*lfsLock, *lfsLock, error) {
	lockedAt, err := time.Parse(time.RFC3339, lock.LockedAt)
	if err != nil {
		lockedAt = time.Now().UTC()
	}
	owner := lock.Owner.Name
	conflict, exID, exPath, exOwner, exLockedAt, err := p.meta.CreateLock(context.Background(), "model", repoID, lock.ID, lock.Path, owner, lockedAt)
	if err != nil {
		return nil, nil, err
	}
	if conflict {
		return nil, &lfsLock{
			ID:       exID,
			Path:     exPath,
			LockedAt: exLockedAt.UTC().Format(time.RFC3339),
			Owner:    lfsLockOwner{Name: exOwner},
		}, nil
	}
	l := lock
	return &l, nil, nil
}

func (p pgLockStore) List(repoID string) ([]*lfsLock, error) {
	var out []*lfsLock
	err := p.meta.ListLocks(context.Background(), "model", repoID, func(id, path, owner string, lockedAt time.Time) {
		out = append(out, &lfsLock{
			ID:       id,
			Path:     path,
			LockedAt: lockedAt.UTC().Format(time.RFC3339),
			Owner:    lfsLockOwner{Name: owner},
		})
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (p pgLockStore) Lookup(repoID, id string) (*lfsLock, error) {
	path, owner, lockedAt, found, err := p.meta.LookupLock(context.Background(), "model", repoID, id)
	if err != nil || !found {
		return nil, err
	}
	return &lfsLock{
		ID:       id,
		Path:     path,
		LockedAt: lockedAt.UTC().Format(time.RFC3339),
		Owner:    lfsLockOwner{Name: owner},
	}, nil
}

func (p pgLockStore) Remove(repoID, id string) error {
	return p.meta.RemoveLock(context.Background(), "model", repoID, id)
}

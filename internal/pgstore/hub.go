package pgstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/guilt/xet-server/internal/hubserver"
	"github.com/guilt/xet-server/internal/merklehash"
)

const defaultRevision = "main"
const fileBatchSize = 2048

// HubStore implements hubserver.MetaStore and hubserver's lockStore backend on
// top of PostgreSQL so multiple replicas share repos, revisions, files, and
// linearizable git-lfs locks.
type HubStore struct {
	db *DB
}

// NewHubStore returns a HubStore backed by db.
func NewHubStore(db *DB) *HubStore {
	return &HubStore{db: db}
}

func (s *HubStore) EnsureRepo(ctx context.Context, repoType, repoID string) error {
	tx, err := s.db.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background())
	if err := ensureRepo(ctx, tx, repoType, repoID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func ensureRepo(ctx context.Context, tx pgx.Tx, repoType, repoID string) error {
	if _, err := tx.Exec(ctx, `
INSERT INTO hub_repos (repo_type, repo_id)
VALUES ($1, $2)
ON CONFLICT (repo_type, repo_id) DO NOTHING`, repoType, repoID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
INSERT INTO hub_revisions (repo_type, repo_id, revision)
VALUES ($1, $2, $3)
ON CONFLICT (repo_type, repo_id, revision) DO NOTHING`, repoType, repoID, defaultRevision); err != nil {
		return err
	}
	return nil
}

func (s *HubStore) HasRepo(ctx context.Context, repoType, repoID string) (bool, error) {
	var ok bool
	err := s.db.pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM hub_repos WHERE repo_type = $1 AND repo_id = $2)", repoType, repoID).Scan(&ok)
	return ok, err
}

func (s *HubStore) EnsureRevision(ctx context.Context, repoType, repoID, revision string) error {
	if err := s.EnsureRepo(ctx, repoType, repoID); err != nil {
		return err
	}
	_, err := s.db.pool.Exec(ctx, `
INSERT INTO hub_revisions (repo_type, repo_id, revision)
VALUES ($1, $2, $3)
ON CONFLICT (repo_type, repo_id, revision) DO NOTHING`, repoType, repoID, revision)
	return err
}

func (s *HubStore) HasRevision(ctx context.Context, repoType, repoID, revision string) (bool, error) {
	var ok bool
	err := s.db.pool.QueryRow(ctx, `
SELECT EXISTS (
	SELECT 1 FROM hub_revisions
	WHERE repo_type = $1 AND repo_id = $2 AND revision = $3
)`, repoType, repoID, revision).Scan(&ok)
	return ok, err
}

func (s *HubStore) GetCommitOID(ctx context.Context, repoType, repoID, revision string) (string, bool, bool, error) {
	var oid string
	var seen bool
	err := s.db.pool.QueryRow(ctx, `
SELECT commit_oid, commit_seen
FROM hub_revisions
WHERE repo_type = $1 AND repo_id = $2 AND revision = $3`, repoType, repoID, revision).Scan(&oid, &seen)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, false, nil
	}
	if err != nil {
		return "", false, false, err
	}
	return oid, seen, true, nil
}

func (s *HubStore) SetCommit(ctx context.Context, repoType, repoID, revision, commitOID string) error {
	if err := s.EnsureRevision(ctx, repoType, repoID, revision); err != nil {
		return err
	}
	_, err := s.db.pool.Exec(ctx, `
UPDATE hub_revisions
SET commit_oid = $4, commit_seen = TRUE, updated_at = now(),
	generation = generation + CASE WHEN commit_seen AND commit_oid = $4 THEN 0 ELSE 1 END
WHERE repo_type = $1 AND repo_id = $2 AND revision = $3`, repoType, repoID, revision, commitOID)
	return err
}

func (s *HubStore) RevisionGeneration(ctx context.Context, repoType, repoID, revision string) (int64, bool, error) {
	var gen int64
	err := s.db.pool.QueryRow(ctx, `
SELECT generation FROM hub_revisions
WHERE repo_type = $1 AND repo_id = $2 AND revision = $3`, repoType, repoID, revision).Scan(&gen)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return gen, true, nil
}

func (s *HubStore) CommitFiles(ctx context.Context, repoType, repoID, revision, commitOID string, paths, sha256Hexes []string, sizes []int64) error {
	tx, err := s.db.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := ensureRepo(ctx, tx, repoType, repoID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
INSERT INTO hub_revisions (repo_type, repo_id, revision, commit_oid, commit_seen, updated_at)
VALUES ($1, $2, $3, $4, TRUE, now())
ON CONFLICT (repo_type, repo_id, revision) DO UPDATE SET
	commit_oid  = EXCLUDED.commit_oid,
	commit_seen = TRUE,
	generation  = hub_revisions.generation +
		CASE WHEN hub_revisions.commit_seen AND hub_revisions.commit_oid = EXCLUDED.commit_oid THEN 0 ELSE 1 END,
	updated_at  = now()`, repoType, repoID, revision, commitOID); err != nil {
		return err
	}

	if len(paths) != len(sha256Hexes) || len(paths) != len(sizes) {
		return errors.New("inconsistent commit arrays")
	}
	for len(paths) > 0 {
		n := min(len(paths), fileBatchSize)
		if _, err := tx.Exec(ctx, `
INSERT INTO hub_files (repo_type, repo_id, revision, path, sha256_hex, xet_hash, size, updated_at)
SELECT DISTINCT ON (p COLLATE "C") $1, $2, $3, p, sha, NULL, sz, now()
FROM unnest($4::text[], $5::text[], $6::bigint[]) WITH ORDINALITY AS t(p, sha, sz, ord) ORDER BY p COLLATE "C", ord DESC
ON CONFLICT (repo_type, repo_id, revision, path) DO UPDATE SET
	sha256_hex = EXCLUDED.sha256_hex,
	xet_hash   = NULL,
	size       = EXCLUDED.size,
	updated_at = now()`,
			repoType, repoID, revision, paths[:n], sha256Hexes[:n], sizes[:n]); err != nil {
			return err
		}
		paths, sha256Hexes, sizes = paths[n:], sha256Hexes[n:], sizes[n:]
	}
	return tx.Commit(ctx)
}

func (s *HubStore) MergeFile(ctx context.Context, repoType, repoID, revision, path, sha256Hex string, size int64, xetHash merklehash.Hash) error {
	return s.MergeFiles(ctx, repoType, repoID, revision, []hubserver.FileRef{{Path: path, SHA256Hex: sha256Hex, Size: size, XetHash: xetHash}})
}

func (s *HubStore) MergeFiles(ctx context.Context, rt, id, rev string, files []hubserver.FileRef) error {
	return s.MergeRevision(ctx, rt, id, rev, "", files)
}

// MergeRevision publishes files of commit oid with no generation check.
func (s *HubStore) MergeRevision(ctx context.Context, rt, id, rev, oid string, files []hubserver.FileRef) error {
	_, err := s.PublishRevision(ctx, rt, id, rev, hubserver.RevisionObservation{CommitOID: oid, BaseGeneration: hubserver.AnyGeneration, Files: files})
	return err
}

// PublishRevision applies one observation in one transaction; see
// hubserver.RevisionObservation for the rules. The revision row is locked
// first, so concurrent publications of one revision are serialized, also
// when they are split into several file batches.
func (s *HubStore) PublishRevision(ctx context.Context, rt, id, rev string, obs hubserver.RevisionObservation) (int64, error) {
	for _, f := range obs.Files {
		if f.Size < 0 {
			return 0, fmt.Errorf("pgstore: negative size %d for %q", f.Size, f.Path)
		}
	}
	tx, err := s.db.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(context.Background())
	if err := ensureRepo(ctx, tx, rt, id); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(ctx, `
INSERT INTO hub_revisions (repo_type, repo_id, revision)
VALUES ($1, $2, $3)
ON CONFLICT (repo_type, repo_id, revision) DO NOTHING`, rt, id, rev); err != nil {
		return 0, err
	}
	var curOID string
	var seen bool
	var gen int64
	if err := tx.QueryRow(ctx, `
SELECT commit_oid, commit_seen, generation FROM hub_revisions
WHERE repo_type = $1 AND repo_id = $2 AND revision = $3
FOR UPDATE`, rt, id, rev).Scan(&curOID, &seen, &gen); err != nil {
		return 0, err
	}

	files := obs.Files
	mode := mergeReplace
	switch {
	case obs.CommitOID != "" && seen && curOID == obs.CommitOID:
		// Same immutable commit: merge in any order.
	case obs.CommitOID == "":
		if seen {
			mode = mergeFillOnly
		}
	default:
		if obs.BaseGeneration != hubserver.AnyGeneration && obs.BaseGeneration != gen {
			return gen, hubserver.ErrRevisionConflict
		}
		// Rows of the previous commit are not known to be valid at the new
		// commit. Publish the observation as the complete new state.
		if _, err := tx.Exec(ctx, `
DELETE FROM hub_files WHERE repo_type = $1 AND repo_id = $2 AND revision = $3`, rt, id, rev); err != nil {
			return 0, err
		}
		gen++
		if _, err := tx.Exec(ctx, `
UPDATE hub_revisions
SET commit_oid = $4, commit_seen = TRUE, generation = $5, updated_at = now()
WHERE repo_type = $1 AND repo_id = $2 AND revision = $3`, rt, id, rev, obs.CommitOID, gen); err != nil {
			return 0, err
		}
	}
	for len(files) > 0 {
		n := min(fileBatchSize, len(files))
		if err := mergeBatch(ctx, tx, rt, id, rev, files[:n], mode); err != nil {
			return 0, err
		}
		files = files[n:]
	}
	return gen, tx.Commit(ctx)
}

type mergeMode int

const (
	// mergeReplace lets non-empty observed fields replace stored ones.
	mergeReplace mergeMode = iota
	// mergeFillOnly adds missing rows and fills empty fields when the known
	// identifiers agree. It never replaces a stored value.
	mergeFillOnly
)

func mergeBatch(ctx context.Context, tx pgx.Tx, rt, id, rev string, files []hubserver.FileRef, mode mergeMode) error {
	paths := make([]string, len(files))
	shas := make([]string, len(files))
	hashes := make([][]byte, len(files))
	sizes := make([]int64, len(files))
	for i, f := range files {
		paths[i], shas[i], sizes[i] = f.Path, f.SHA256Hex, f.Size
		if !f.XetHash.IsZero() {
			hashes[i] = files[i].XetHash[:]
		}
	}
	if mode == mergeFillOnly {
		// An observation without a commit arrived for a revision whose
		// commit is known. It cannot prove that a path belongs to that
		// commit, so it never adds a row; it only fills missing fields of
		// existing rows when the content identifiers agree. The file set of
		// a known commit changes only together with its generation.
		_, err := tx.Exec(ctx, `
UPDATE hub_files f SET
	sha256_hex = CASE WHEN f.sha256_hex = '' THEN o.sha ELSE f.sha256_hex END,
	xet_hash   = COALESCE(f.xet_hash, o.x),
	size       = CASE WHEN f.size = 0 THEN o.sz ELSE f.size END,
	updated_at = now()
FROM (
	SELECT DISTINCT ON (p COLLATE "C") p, sha, x, sz
	FROM unnest($4::text[],$5::text[],$6::bytea[],$7::bigint[]) WITH ORDINALITY AS t(p,sha,x,sz,ord)
	ORDER BY p COLLATE "C", ord DESC
) o
WHERE f.repo_type = $1 AND f.repo_id = $2 AND f.revision = $3 AND f.path = o.p COLLATE "C"
  AND (o.sha = '' OR f.sha256_hex = '' OR o.sha = f.sha256_hex)
  AND (o.x IS NULL OR f.xet_hash IS NULL OR o.x = f.xet_hash)
  AND ((f.sha256_hex = '' AND o.sha <> '')
    OR (f.xet_hash IS NULL AND o.x IS NOT NULL)
    OR (f.size = 0 AND o.sz > 0))`, rt, id, rev, paths, shas, hashes, sizes)
		return err
	}
	_, err := tx.Exec(ctx, `
INSERT INTO hub_files (repo_type,repo_id,revision,path,sha256_hex,xet_hash,size,updated_at)
SELECT DISTINCT ON (p COLLATE "C") $1,$2,$3,p,sha,x,sz,now()
FROM unnest($4::text[],$5::text[],$6::bytea[],$7::bigint[]) WITH ORDINALITY AS t(p,sha,x,sz,ord)
ORDER BY p COLLATE "C",ord DESC
ON CONFLICT (repo_type, repo_id, revision, path) DO UPDATE SET
	sha256_hex = CASE WHEN EXCLUDED.sha256_hex <> '' OR (EXCLUDED.xet_hash IS NOT NULL AND hub_files.xet_hash IS NOT NULL AND EXCLUDED.xet_hash <> hub_files.xet_hash)
		THEN EXCLUDED.sha256_hex ELSE hub_files.sha256_hex END,
	xet_hash = CASE WHEN EXCLUDED.sha256_hex <> '' AND EXCLUDED.sha256_hex <> hub_files.sha256_hex
		THEN EXCLUDED.xet_hash ELSE COALESCE(EXCLUDED.xet_hash, hub_files.xet_hash) END,
	size = CASE WHEN EXCLUDED.size <> 0 OR (EXCLUDED.xet_hash IS NOT NULL AND hub_files.xet_hash IS NOT NULL AND EXCLUDED.xet_hash <> hub_files.xet_hash)
		OR (EXCLUDED.sha256_hex <> '' AND EXCLUDED.sha256_hex <> hub_files.sha256_hex)
		THEN EXCLUDED.size ELSE hub_files.size END,
	updated_at = now()
WHERE (EXCLUDED.sha256_hex <> '' AND EXCLUDED.sha256_hex <> hub_files.sha256_hex)
 OR (EXCLUDED.xet_hash IS NOT NULL AND EXCLUDED.xet_hash IS DISTINCT FROM hub_files.xet_hash)
 OR (EXCLUDED.size <> 0 AND EXCLUDED.size <> hub_files.size)`, rt, id, rev, paths, shas, hashes, sizes)
	return err
}

func (s *HubStore) GetFile(ctx context.Context, repoType, repoID, revision, path string) (string, merklehash.Hash, int64, string, bool, error) {
	var sha256Hex, oid string
	var xetRaw []byte
	var size int64
	err := s.db.pool.QueryRow(ctx, `
SELECT sha256_hex, xet_hash, size, CASE WHEN commit_seen THEN commit_oid ELSE '' END
FROM hub_files JOIN hub_revisions USING (repo_type, repo_id, revision)
WHERE repo_type = $1 AND repo_id = $2 AND revision = $3 AND path = $4`,
		repoType, repoID, revision, path).Scan(&sha256Hex, &xetRaw, &size, &oid)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", merklehash.Hash{}, 0, "", false, nil
	}
	if err != nil {
		return "", merklehash.Hash{}, 0, "", false, err
	}
	var xetHash merklehash.Hash
	if len(xetRaw) > 0 {
		if h, err := merklehash.FromRawBytes(xetRaw); err == nil {
			xetHash = h
		}
	}
	return sha256Hex, xetHash, size, oid, true, nil
}

// ListPaths reads only the sibling names used by repo-info, together with
// the generation, in one REPEATABLE READ snapshot.
func (s *HubStore) ListPaths(ctx context.Context, repoType, repoID, revision string) ([]string, int64, bool, error) {
	tx, err := s.db.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, 0, false, err
	}
	defer tx.Rollback(context.Background())
	var gen int64
	err = tx.QueryRow(ctx, `
SELECT generation FROM hub_revisions
WHERE repo_type = $1 AND repo_id = $2 AND revision = $3`, repoType, repoID, revision).Scan(&gen)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, 0, false, nil
	}
	if err != nil {
		return nil, 0, false, err
	}
	rows, err := tx.Query(ctx, `
SELECT path FROM hub_files
WHERE repo_type=$1 AND repo_id=$2 AND revision=$3
ORDER BY path`, repoType, repoID, revision)
	if err != nil {
		return nil, 0, true, err
	}
	paths, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, 0, true, err
	}
	return paths, gen, true, nil
}

// ListFiles reads the generation and the files in one REPEATABLE READ
// snapshot, so the files always belong to the returned generation.
func (s *HubStore) ListFiles(ctx context.Context, repoType, repoID, revision, pathInRepo string) (files []hubserver.FileRef, generation int64, exists bool, err error) {
	tx, err := s.db.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, 0, false, err
	}
	defer tx.Rollback(context.Background())
	err = tx.QueryRow(ctx, `
SELECT generation FROM hub_revisions
WHERE repo_type = $1 AND repo_id = $2 AND revision = $3`, repoType, repoID, revision).Scan(&generation)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, 0, false, nil
	}
	if err != nil {
		return nil, 0, false, err
	}
	var rows pgx.Rows
	if pathInRepo == "" {
		rows, err = tx.Query(ctx, `
SELECT path, sha256_hex, xet_hash, size
FROM hub_files
WHERE repo_type = $1 AND repo_id = $2 AND revision = $3
ORDER BY path`, repoType, repoID, revision)
	} else {
		// In C collation '0' immediately follows '/'. The half-open range
		// includes descendants and treats SQL wildcard characters literally.
		rows, err = tx.Query(ctx, `
SELECT path, sha256_hex, xet_hash, size
FROM hub_files
WHERE repo_type = $1 AND repo_id = $2 AND revision = $3
  AND (path = $4 OR (path >= $4 || '/' AND path < $4 || '0'))
ORDER BY path`, repoType, repoID, revision, pathInRepo)
	}
	if err != nil {
		return nil, 0, true, err
	}
	defer rows.Close()
	for rows.Next() {
		var f hubserver.FileRef
		var xetRaw []byte
		if err := rows.Scan(&f.Path, &f.SHA256Hex, &xetRaw, &f.Size); err != nil {
			return nil, 0, true, err
		}
		if len(xetRaw) > 0 {
			if h, err := merklehash.FromRawBytes(xetRaw); err == nil {
				f.XetHash = h
			}
		}
		files = append(files, f)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, true, err
	}
	return files, generation, true, nil
}

func (s *HubStore) FileSHA256s(ctx context.Context) ([]string, error) {
	rows, err := s.db.pool.Query(ctx, "SELECT DISTINCT sha256_hex FROM hub_files WHERE sha256_hex <> ''")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var sha string
		if err := rows.Scan(&sha); err != nil {
			return nil, err
		}
		out = append(out, sha)
	}
	return out, rows.Err()
}

func (s *HubStore) FileSizesByXetHash(ctx context.Context) (map[merklehash.Hash]int64, error) {
	rows, err := s.db.pool.Query(ctx, `
SELECT xet_hash, MAX(size)
FROM hub_files
WHERE xet_hash IS NOT NULL AND size > 0
GROUP BY xet_hash`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[merklehash.Hash]int64)
	for rows.Next() {
		var raw []byte
		var sz int64
		if err := rows.Scan(&raw, &sz); err != nil {
			return nil, err
		}
		if h, err := merklehash.FromRawBytes(raw); err == nil {
			out[h] = sz
		}
	}
	return out, rows.Err()
}

func (s *HubStore) ForEachCachedRevision(ctx context.Context, fn func(repoType, repoID, revision string, xetHashes []merklehash.Hash, sizes []int64)) error {
	rows, err := s.db.pool.Query(ctx, `
SELECT r.repo_type, r.repo_id, r.revision, f.xet_hash, f.size
FROM hub_revisions r
LEFT JOIN hub_files f
  ON f.repo_type = r.repo_type AND f.repo_id = r.repo_id AND f.revision = r.revision
ORDER BY r.repo_id, r.revision, r.repo_type`)
	if err != nil {
		return err
	}
	defer rows.Close()

	type revKey struct{ repoType, repoID, revision string }
	var cur revKey
	var hasCur bool
	var hashes []merklehash.Hash
	var sizes []int64
	flush := func() {
		if hasCur {
			fn(cur.repoType, cur.repoID, cur.revision, hashes, sizes)
			hashes = nil
			sizes = nil
		}
	}
	for rows.Next() {
		var rt, rid, rev string
		var xetRaw []byte
		var sz *int64
		if err := rows.Scan(&rt, &rid, &rev, &xetRaw, &sz); err != nil {
			return err
		}
		k := revKey{rt, rid, rev}
		if !hasCur || k != cur {
			flush()
			cur = k
			hasCur = true
		}
		if sz != nil {
			var xh merklehash.Hash
			if len(xetRaw) > 0 {
				if h, err := merklehash.FromRawBytes(xetRaw); err == nil {
					xh = h
				}
			}
			hashes = append(hashes, xh)
			sizes = append(sizes, *sz)
		}
	}
	flush()
	return rows.Err()
}

// CreateLock atomically acquires a git-lfs lock on (repoType, repoID, path).
// If the path is already locked by another replica, conflict=true and the
// existing lock fields are returned.
func (s *HubStore) CreateLock(ctx context.Context, repoType, repoID, id, path, owner string, lockedAt time.Time) (conflict bool, exID, exPath, exOwner string, exLockedAt time.Time, err error) {
	if err := s.EnsureRepo(ctx, repoType, repoID); err != nil {
		return false, "", "", "", time.Time{}, err
	}
	for {
		tag, err := s.db.pool.Exec(ctx, `
INSERT INTO hub_lfs_locks (repo_type, repo_id, lock_id, path, owner_name, locked_at)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (repo_type,repo_id,path) DO NOTHING`, repoType, repoID, id, path, owner, lockedAt.UTC())
		if err != nil || tag.RowsAffected() == 1 {
			return false, "", "", "", time.Time{}, err
		}
		err = s.db.pool.QueryRow(ctx, `
SELECT lock_id,path,owner_name,locked_at FROM hub_lfs_locks
WHERE repo_type=$1 AND repo_id=$2 AND path=$3`, repoType, repoID, path).Scan(&exID, &exPath, &exOwner, &exLockedAt)
		// A concurrent unlock can remove the conflict before the SELECT.
		if errors.Is(err, pgx.ErrNoRows) {
			continue
		}
		return err == nil, exID, exPath, exOwner, exLockedAt, err
	}
}

func (s *HubStore) ListLocks(ctx context.Context, repoType, repoID string, fn func(id, path, owner string, lockedAt time.Time)) error {
	rows, err := s.db.pool.Query(ctx, `
SELECT lock_id, path, owner_name, locked_at
FROM hub_lfs_locks
WHERE repo_type = $1 AND repo_id = $2
ORDER BY locked_at, lock_id`, repoType, repoID)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, path, owner string
		var lockedAt time.Time
		if err := rows.Scan(&id, &path, &owner, &lockedAt); err != nil {
			return err
		}
		fn(id, path, owner, lockedAt)
	}
	return rows.Err()
}

func (s *HubStore) LookupLock(ctx context.Context, repoType, repoID, id string) (path, owner string, lockedAt time.Time, found bool, err error) {
	err = s.db.pool.QueryRow(ctx, `
SELECT path, owner_name, locked_at
FROM hub_lfs_locks
WHERE repo_type = $1 AND repo_id = $2 AND lock_id = $3`, repoType, repoID, id).
		Scan(&path, &owner, &lockedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", "", time.Time{}, false, nil
	}
	if err != nil {
		return "", "", time.Time{}, false, err
	}
	return path, owner, lockedAt, true, nil
}

func (s *HubStore) RemoveLock(ctx context.Context, repoType, repoID, id string) error {
	tag, err := s.db.pool.Exec(ctx, `
DELETE FROM hub_lfs_locks
WHERE repo_type = $1 AND repo_id = $2 AND lock_id = $3`, repoType, repoID, id)
	if err == nil && tag.RowsAffected() == 0 {
		return hubserver.ErrLockNotFound
	}
	return err
}

func (s *HubStore) FileSize(ctx context.Context, hash merklehash.Hash) (int64, bool, error) {
	var size int64
	err := s.db.pool.QueryRow(ctx, "SELECT size FROM hub_files WHERE xet_hash=$1 AND size > 0 ORDER BY size DESC LIMIT 1", hash[:]).Scan(&size)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	return size, err == nil, err
}

func (s *HubStore) RevisionStats(ctx context.Context) ([]hubserver.CachedRevision, error) {
	rows, err := s.db.pool.Query(ctx, `
WITH totals AS (
 SELECT repo_type,repo_id,revision,
        count(*) AS paths,
        count(*) FILTER (WHERE xet_hash IS NOT NULL) AS xet_paths,
        sum(size) AS bytes
 FROM hub_files GROUP BY repo_type,repo_id,revision
), hits AS (
 SELECT repo_type,repo_id,revision,xet_hash,count(*) AS paths,max(size) AS bytes
 FROM hub_files JOIN cas_file_recon ON file_hash=xet_hash
 WHERE xet_hash IS NOT NULL
 GROUP BY xet_hash,repo_type,repo_id,revision
), cached AS (
 SELECT repo_type,repo_id,revision,sum(paths) AS cached_paths,sum(bytes) AS cached_bytes
 FROM hits GROUP BY repo_type,repo_id,revision
)
SELECT r.repo_type,r.repo_id,r.revision,coalesce(paths,0),coalesce(xet_paths,0),coalesce(bytes,0)::bigint,
       coalesce(cached_paths,0)::bigint,coalesce(cached_bytes,0)::bigint
FROM hub_revisions r
LEFT JOIN totals USING(repo_type,repo_id,revision)
LEFT JOIN cached USING(repo_type,repo_id,revision)
ORDER BY r.repo_id,r.revision,r.repo_type`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []hubserver.CachedRevision
	for rows.Next() {
		var r hubserver.CachedRevision
		if err := rows.Scan(&r.RepoType, &r.RepoID, &r.Revision, &r.FileCount, &r.XetFileCount, &r.TotalSize, &r.CachedFiles, &r.CachedBytes); err != nil {
			return nil, err
		}
		r.SizeKnown = r.TotalSize > 0
		out = append(out, r)
	}
	return out, rows.Err()
}

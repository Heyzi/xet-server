package pgstore

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/guilt/xet-server/internal/casserver"
	"github.com/guilt/xet-server/internal/eviction"
	"github.com/guilt/xet-server/internal/merklehash"
	"github.com/guilt/xet-server/internal/shardformat"
	"github.com/guilt/xet-server/internal/storage"
	"github.com/guilt/xet-server/internal/xorbformat"
)

const (
	gcAdvisoryLockID int64 = 0x5845545f43415347 // "XET_CASG"
	reconEntrySize         = 32 + 4*4           // 32B XorbHash + 4x uint32 LE = 48 bytes
)

// CASStore implements casserver.MetaStore on top of PostgreSQL.
// When shardStore is non-nil (for example S3/OBS), shard bodies are persisted
// there under "shards/<hex>" and cas_shards stores only storage_key. When
// shardStore is nil, shard bodies are stored inline in cas_shards.body.
type CASStore struct {
	db         *DB
	shardStore storage.Store
}

// NewCASStore returns a CASStore backed by db and optional shardStore.
func NewCASStore(db *DB, shardStore storage.Store) *CASStore {
	return &CASStore{db: db, shardStore: shardStore}
}

func (s *CASStore) GetFileRecon(ctx context.Context, fileHash merklehash.Hash) ([]shardformat.FileDataSequenceEntry, bool, error) {
	var raw []byte
	err := s.db.pool.QueryRow(ctx, "SELECT entries FROM cas_file_recon WHERE file_hash = $1", fileHash[:]).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	entries, err := decodeFileReconEntries(raw)
	if err != nil {
		return nil, false, err
	}
	return entries, true, nil
}

func retryTx(ctx context.Context, fn func() error) error {
	for attempt := 0; ; attempt++ {
		err := fn()
		var pgErr *pgconn.PgError
		if attempt >= 2 || !errors.As(err, &pgErr) || (pgErr.Code != "40P01" && pgErr.Code != "40001") {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(10<<attempt) * time.Millisecond):
		}
	}
}

func (s *CASStore) PutFileRecon(ctx context.Context, fileHash merklehash.Hash, entries []shardformat.FileDataSequenceEntry) error {
	raw := encodeFileReconEntries(entries)
	var xorbKeys [][]byte
	if len(entries) > 0 {
		xorbKeys = uniqueXorbKeys(entries)
	}
	return retryTx(ctx, func() error {
		return s.putFileReconTx(ctx, fileHash, raw, xorbKeys)
	})
}

func (s *CASStore) putFileReconTx(ctx context.Context, fileHash merklehash.Hash, raw []byte, xorbKeys [][]byte) error {
	tx, err := s.db.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `
INSERT INTO cas_file_recon (file_hash, entries, updated_at)
VALUES ($1, $2, now())
ON CONFLICT (file_hash) DO UPDATE SET entries = EXCLUDED.entries, updated_at = now()`,
		fileHash[:], raw); err != nil {
		return err
	}

	if _, err := tx.Exec(ctx, "DELETE FROM cas_xorb_to_file WHERE file_hash = $1", fileHash[:]); err != nil {
		return err
	}

	if len(xorbKeys) > 0 {
		if _, err := tx.Exec(ctx, `
INSERT INTO cas_xorb_to_file (xorb_hash, file_hash)
SELECT x, $2 FROM unnest($1::bytea[]) AS x ORDER BY x
ON CONFLICT (xorb_hash, file_hash) DO NOTHING`, xorbKeys, fileHash[:]); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func (s *CASStore) DeleteFileRecon(ctx context.Context, fileHash merklehash.Hash) error {
	// cas_xorb_to_file rows are removed via ON DELETE CASCADE.
	_, err := s.db.pool.Exec(ctx, "DELETE FROM cas_file_recon WHERE file_hash = $1", fileHash[:])
	return err
}

func (s *CASStore) CachedFileRecon(ctx context.Context, hashes []merklehash.Hash) (map[merklehash.Hash]bool, error) {
	out := make(map[merklehash.Hash]bool)
	if len(hashes) == 0 {
		return out, nil
	}
	keys := hashSliceBytes(hashes)
	rows, err := s.db.pool.Query(ctx, "SELECT file_hash FROM cas_file_recon WHERE file_hash = ANY($1)", keys)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		if h, err := merklehash.FromRawBytes(raw); err == nil {
			out[h] = true
		}
	}
	return out, rows.Err()
}

func (s *CASStore) FileHashesReferencingXorb(ctx context.Context, xorbHash merklehash.Hash) ([]merklehash.Hash, error) {
	rows, err := s.db.pool.Query(ctx, `
SELECT file_hash
FROM cas_xorb_to_file
WHERE xorb_hash = $1
ORDER BY file_hash`, xorbHash[:])
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []merklehash.Hash
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		h, err := merklehash.FromRawBytes(raw)
		if err != nil {
			continue
		}
		out = append(out, h)
	}
	return out, rows.Err()
}

func (s *CASStore) GetXorbMeta(ctx context.Context, xorbHash merklehash.Hash) (xorbformat.FooterV1, int64, bool, bool, error) {
	var numChunks int32
	var boundRaw, unpackedRaw []byte
	var rawLength int64
	err := s.db.pool.QueryRow(ctx, `
SELECT num_chunks, chunk_boundary_offsets, unpacked_chunk_offsets, raw_length
FROM cas_xorb_meta
WHERE xorb_hash = $1`, xorbHash[:]).Scan(&numChunks, &boundRaw, &unpackedRaw, &rawLength)
	if errors.Is(err, pgx.ErrNoRows) {
		return xorbformat.FooterV1{}, 0, false, false, nil
	}
	if err != nil {
		return xorbformat.FooterV1{}, 0, false, false, err
	}
	if numChunks == 0 && len(boundRaw) == 0 && len(unpackedRaw) == 0 {
		// Footer was invalidated by reconciliation; raw length is still known.
		return xorbformat.FooterV1{}, rawLength, false, true, nil
	}
	bounds, err := decodeUint32Slice(boundRaw)
	if err != nil {
		return xorbformat.FooterV1{}, 0, false, false, err
	}
	unpacked, err := decodeUint32Slice(unpackedRaw)
	if err != nil {
		return xorbformat.FooterV1{}, 0, false, false, err
	}
	ft := xorbformat.FooterV1{
		XorbHash:             xorbHash,
		NumChunks:            uint32(numChunks),
		ChunkBoundaryOffsets: bounds,
		UnpackedChunkOffsets: unpacked,
	}
	return ft, rawLength, true, true, nil
}

func (s *CASStore) PutXorbMeta(ctx context.Context, xorbHash merklehash.Hash, footer xorbformat.FooterV1, rawLength int64, lastAccess time.Time) error {
	return s.PublishXorb(ctx, xorbHash, footer, rawLength, lastAccess, nil)
}

// ErrShardCorrupt is returned when a shard body read from PostgreSQL or an
// external shard store does not match the expected size or content hash.
var ErrShardCorrupt = casserver.ErrShardCorrupt

// PublishXorb separates external object storage I/O from PostgreSQL
// transactions so a slow S3 PUT never holds a database connection or row lock.
//
// Eviction safety: before put runs, PublishXorb takes an upload lease (a
// cas_xorb_uploads row owned by this call) and, in the same transaction,
// moves last_access of an existing row to the database clock. EvictXorb
// skips xorbs with an unexpired lease, and its row-level recheck of
// last_access serializes it against the lease transaction. A heartbeat
// extends the lease while put runs, so the protection does not depend on
// how long the upload takes. Metadata is committed in the same transaction
// that releases the lease, and only if the lease did not expire; otherwise
// ErrUploadLeaseLost is returned and the caller must upload again.
func (s *CASStore) PublishXorb(ctx context.Context, xorbHash merklehash.Hash, footer xorbformat.FooterV1, rawLength int64, lastAccess time.Time, put func() error) error {
	if len(footer.ChunkBoundaryOffsets) != int(footer.NumChunks) || len(footer.UnpackedChunkOffsets) != int(footer.NumChunks) {
		return fmt.Errorf("pgstore: xorb footer offsets mismatch for %s: numChunks=%d bounds=%d unpacked=%d",
			xorbHash.Hex(), footer.NumChunks, len(footer.ChunkBoundaryOffsets), len(footer.UnpackedChunkOffsets))
	}
	if lastAccess.IsZero() {
		lastAccess = time.Now()
	}
	if put == nil {
		return upsertXorbMeta(ctx, s.db.pool, xorbHash, footer, rawLength, lastAccess)
	}

	owner, err := newLeaseOwner()
	if err != nil {
		return err
	}
	if err := s.acquireUploadLease(ctx, xorbHash, owner, lastAccess); err != nil {
		return err
	}
	released := false
	defer func() {
		if !released {
			relCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			_, _ = s.db.pool.Exec(relCtx, "DELETE FROM cas_xorb_uploads WHERE xorb_hash = $1 AND owner = $2", xorbHash[:], owner)
		}
	}()
	stop := s.keepUploadLease(ctx, xorbHash, owner)
	putErr := put()
	stop()
	if putErr != nil {
		return putErr
	}

	tx, err := s.db.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background())
	var valid bool
	err = tx.QueryRow(ctx, `
DELETE FROM cas_xorb_uploads WHERE xorb_hash = $1 AND owner = $2
RETURNING expires_at > now()`, xorbHash[:], owner).Scan(&valid)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && !valid) {
		return fmt.Errorf("%w: %s", ErrUploadLeaseLost, xorbHash.Hex())
	}
	if err != nil {
		return err
	}
	if err := upsertXorbMeta(ctx, tx, xorbHash, footer, rawLength, lastAccess); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	released = true
	return nil
}

// ErrUploadLeaseLost is returned by PublishXorb when its upload lease
// expired before the metadata was published. Eviction may have removed the
// object in that interval, so the upload must be repeated.
var ErrUploadLeaseLost = errors.New("pgstore: xorb upload lease expired before publication")

// The lease outlives several missed heartbeats.
const (
	uploadLeaseTTL       = 2 * time.Minute
	uploadLeaseHeartbeat = 20 * time.Second
)

// uploadLeaseHeartbeatInterval is a variable so tests can shorten it.
var uploadLeaseHeartbeatInterval = uploadLeaseHeartbeat

func newLeaseOwner() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("pgstore: lease owner: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

// acquireUploadLease inserts this upload's lease and touches an existing
// metadata row in one transaction. Setting last_access from the database
// clock always changes the row of an eviction candidate, whose last_access
// is older than the eviction age, so a concurrent EvictXorb that waits for
// this row lock fails its last_access recheck.
func (s *CASStore) acquireUploadLease(ctx context.Context, xorbHash merklehash.Hash, owner string, lastAccess time.Time) error {
	tx, err := s.db.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background())
	// Leases of crashed uploads expire; drop them for this xorb.
	if _, err := tx.Exec(ctx, "DELETE FROM cas_xorb_uploads WHERE xorb_hash = $1 AND expires_at <= now()", xorbHash[:]); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
INSERT INTO cas_xorb_uploads (xorb_hash, owner, expires_at)
VALUES ($1, $2, now() + make_interval(secs => $3))`, xorbHash[:], owner, uploadLeaseTTL.Seconds()); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
UPDATE cas_xorb_meta
SET last_access = GREATEST(last_access, now(), $2), updated_at = now()
WHERE xorb_hash = $1`, xorbHash[:], lastAccess.UTC()); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// keepUploadLease extends the lease until the returned stop function is
// called. An expired lease is never extended: eviction may already have
// acted on it, and PublishXorb then reports ErrUploadLeaseLost.
func (s *CASStore) keepUploadLease(ctx context.Context, xorbHash merklehash.Hash, owner string) (stop func()) {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(uploadLeaseHeartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			tag, err := s.db.pool.Exec(ctx, `
UPDATE cas_xorb_uploads SET expires_at = now() + make_interval(secs => $3)
WHERE xorb_hash = $1 AND owner = $2 AND expires_at > now()`, xorbHash[:], owner, uploadLeaseTTL.Seconds())
			if err != nil && ctx.Err() == nil {
				slog.Warn("pgstore: extend xorb upload lease", "xorb", xorbHash.Hex(), "error", err)
			}
			if err == nil && tag.RowsAffected() == 0 {
				return // lease lost
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

type execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

func upsertXorbMeta(ctx context.Context, db execer, xorbHash merklehash.Hash, footer xorbformat.FooterV1, rawLength int64, lastAccess time.Time) error {
	_, err := db.Exec(ctx, `
INSERT INTO cas_xorb_meta (
	xorb_hash, num_chunks, chunk_boundary_offsets, unpacked_chunk_offsets, raw_length, last_access, updated_at
) VALUES ($1, $2, $3, $4, $5, $6, now())
ON CONFLICT (xorb_hash) DO UPDATE SET
	num_chunks             = EXCLUDED.num_chunks,
	chunk_boundary_offsets = EXCLUDED.chunk_boundary_offsets,
	unpacked_chunk_offsets = EXCLUDED.unpacked_chunk_offsets,
	raw_length             = EXCLUDED.raw_length,
	last_access            = GREATEST(cas_xorb_meta.last_access, EXCLUDED.last_access),
	updated_at             = now()`,
		xorbHash[:],
		int32(footer.NumChunks),
		encodeUint32Slice(footer.ChunkBoundaryOffsets),
		encodeUint32Slice(footer.UnpackedChunkOffsets),
		rawLength,
		lastAccess.UTC(),
	)
	return err
}

// TouchXorbAccess ignores the caller's timestamp; see the comment below.
func (s *CASStore) TouchXorbAccess(ctx context.Context, hashes []merklehash.Hash, _ time.Time) error {
	if len(hashes) == 0 {
		return nil
	}
	keys := hashSliceBytes(hashes)
	// last_access uses the database clock, as eviction does, so a replica
	// with a skewed clock can neither age a xorb early nor pin it. Skip
	// writes when another replica already refreshed last_access recently,
	// avoiding redundant WAL and LRU index writes.
	_, err := s.db.pool.Exec(ctx, `
UPDATE cas_xorb_meta
SET last_access = now()
WHERE xorb_hash = ANY($1)
  AND last_access < now() - interval '60 seconds'`, keys)
	return err
}

func (s *CASStore) DeleteXorbMeta(ctx context.Context, xorbHash merklehash.Hash) error {
	_, err := s.db.pool.Exec(ctx, "DELETE FROM cas_xorb_meta WHERE xorb_hash = $1", xorbHash[:])
	return err
}

// Allow for 60s of SQL throttling, 30s of process throttling and the
// 20s refresh interval of ongoing reads. A xorb with an unexpired upload
// lease is never a candidate.
const evictionAge = `last_access < statement_timestamp()-interval '2 minutes'
 AND NOT EXISTS (SELECT 1 FROM cas_xorb_uploads u
  WHERE u.xorb_hash = cas_xorb_meta.xorb_hash AND u.expires_at > statement_timestamp())`

// EvictXorb rechecks the exact observation under a row lock. The grace
// interval covers reads suppressed by the access write throttle.
func (s *CASStore) EvictXorb(ctx context.Context, c eviction.Candidate, remove func() error) (bool, error) {
	h, err := merklehash.FromHex(c.Key)
	if err != nil {
		return false, err
	}
	tx, err := s.db.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(context.Background())
	tag, err := tx.Exec(ctx, `
DELETE FROM cas_xorb_meta
WHERE xorb_hash=$1 AND last_access=$2 AND raw_length=$3
 AND `+evictionAge, h[:], c.LastAccess, c.Size)
	if err != nil || tag.RowsAffected() == 0 {
		return false, err
	}
	if err := remove(); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

// ReconcileLengths updates only observed blobs. A local scan cannot
// establish absence across replicas.
func (s *CASStore) ReconcileLengths(ctx context.Context, hashes []merklehash.Hash, sizes []int64) (int64, error) {
	if len(hashes) != len(sizes) {
		return 0, errors.New("mismatched xorb lengths")
	}
	tag, err := s.db.pool.Exec(ctx, `
UPDATE cas_xorb_meta m
SET num_chunks=0,chunk_boundary_offsets=''::bytea,unpacked_chunk_offsets=''::bytea,
    raw_length=b.size, updated_at=now()
FROM unnest($1::bytea[],$2::bigint[]) AS b(hash,size)
WHERE m.xorb_hash=b.hash AND m.raw_length<>b.size`, hashSliceBytes(hashes), sizes)
	return tag.RowsAffected(), err
}

func (s *CASStore) ListXorbCandidates(ctx context.Context, after *eviction.Candidate) ([]eviction.Candidate, error) {
	const query = "SELECT xorb_hash,raw_length,last_access FROM cas_xorb_meta WHERE " + evictionAge
	const order = " ORDER BY last_access,xorb_hash LIMIT 1024"
	var rows pgx.Rows
	var err error
	if after == nil {
		rows, err = s.db.pool.Query(ctx, query+order)
	} else {
		h, parseErr := merklehash.FromHex(after.Key)
		if parseErr != nil {
			return nil, parseErr
		}
		rows, err = s.db.pool.Query(ctx, query+" AND (last_access,xorb_hash)>($1,$2)"+order, after.LastAccess, h[:])
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []eviction.Candidate
	for rows.Next() {
		var raw []byte
		var size int64
		var lastAccess time.Time
		if err := rows.Scan(&raw, &size, &lastAccess); err != nil {
			return nil, err
		}
		h, err := merklehash.FromRawBytes(raw)
		if err != nil {
			continue
		}
		out = append(out, eviction.Candidate{
			Key:        h.Hex(),
			LastAccess: lastAccess,
			Size:       size,
		})
	}
	return out, rows.Err()
}

func (s *CASStore) XorbStorageStats(ctx context.Context) (int, int64, error) {
	var count int64
	var rawBytes int64
	err := s.db.pool.QueryRow(ctx, "SELECT COUNT(*), COALESCE(SUM(raw_length), 0) FROM cas_xorb_meta").Scan(&count, &rawBytes)
	return int(count), rawBytes, err
}

func (s *CASStore) GetSHA256ToXet(ctx context.Context, sha256Hex string) (merklehash.Hash, bool, error) {
	key, err := decodeSHA256Hex(sha256Hex)
	if err != nil {
		return merklehash.Hash{}, false, nil
	}
	var raw []byte
	err = s.db.pool.QueryRow(ctx, "SELECT xet_hash FROM cas_sha256_to_xet WHERE sha256 = $1", key).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return merklehash.Hash{}, false, nil
	}
	if err != nil {
		return merklehash.Hash{}, false, err
	}
	h, err := merklehash.FromRawBytes(raw)
	if err != nil {
		return merklehash.Hash{}, false, err
	}
	return h, true, nil
}

func (s *CASStore) PutSHA256ToXet(ctx context.Context, sha256Hex string, xetHash merklehash.Hash) error {
	key, err := decodeSHA256Hex(sha256Hex)
	if err != nil {
		return err
	}
	_, err = s.db.pool.Exec(ctx, `
INSERT INTO cas_sha256_to_xet (sha256, xet_hash, updated_at)
VALUES ($1, $2, now())
ON CONFLICT (sha256) DO UPDATE SET xet_hash = EXCLUDED.xet_hash, updated_at = now()`,
		key, xetHash[:])
	return err
}

func (s *CASStore) IndexShard(
	ctx context.Context,
	shardHash merklehash.Hash,
	body []byte,
	files []shardformat.FileEntry,
	xorbs []shardformat.XorbEntry,
	now time.Time,
) (int, error) {
	if now.IsZero() {
		now = time.Now()
	}
	var storageKey *string
	var inlineBody []byte
	if s.shardStore != nil {
		key := "shards/" + shardHash.Hex()
		if _, err := s.shardStore.Put(ctx, key, bytes.NewReader(body), int64(len(body))); err != nil {
			return 0, fmt.Errorf("pgstore: store shard body: %w", err)
		}
		storageKey = &key
	} else {
		inlineBody = body
	}

	// The external body is content addressed. Retry only the database
	// transaction and only after PostgreSQL confirms it was aborted.
	var chunkCount int
	err := retryTx(ctx, func() error {
		var txErr error
		chunkCount, txErr = s.indexShardTx(ctx, shardHash, storageKey, inlineBody, int64(len(body)), files, xorbs, now)
		return txErr
	})
	if err != nil {
		return 0, err
	}
	return chunkCount, nil
}

func (s *CASStore) indexShardTx(ctx context.Context, shardHash merklehash.Hash, storageKey *string, inlineBody []byte, size int64, files []shardformat.FileEntry, xorbs []shardformat.XorbEntry, now time.Time) (int, error) {
	tx, err := s.db.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `
INSERT INTO cas_shards (shard_hash, storage_key, body, size, indexed_at)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (shard_hash) DO UPDATE SET
	storage_key = EXCLUDED.storage_key,
	body        = EXCLUDED.body,
	size        = EXCLUDED.size
-- The caller hashed body, so a re-upload repairs a damaged inline row.
-- An external object was already overwritten by Put above.
WHERE cas_shards.size <> EXCLUDED.size
   OR cas_shards.storage_key IS DISTINCT FROM EXCLUDED.storage_key
   OR (EXCLUDED.body IS NOT NULL AND cas_shards.body IS DISTINCT FROM EXCLUDED.body)`,
		shardHash[:], storageKey, inlineBody, size, now.UTC()); err != nil {
		return 0, fmt.Errorf("pgstore: insert shard: %w", err)
	}

	// Bulk-upsert all file reconstructions in one UNNEST statement.
	if len(files) > 0 {
		fileHashes := make([][]byte, 0, len(files))
		fileEntries := make([][]byte, 0, len(files))
		var shaKeys, shaXetHashes [][]byte
		var edgeXorbs, edgeFiles [][]byte

		last := make(map[merklehash.Hash]int, len(files))
		for i, f := range files {
			last[f.Header.FileHash] = i
		}
		for i, f := range files {
			fh := files[i].Header.FileHash[:]
			if f.MetadataExt != nil {
				if key, err := decodeSHA256Hex(f.MetadataExt.SHA256.Hex()); err == nil {
					shaKeys = append(shaKeys, key)
					shaXetHashes = append(shaXetHashes, fh)
				}
			}
			if last[f.Header.FileHash] != i {
				continue
			}
			fileHashes = append(fileHashes, fh)
			fileEntries = append(fileEntries, encodeFileReconEntries(f.Entries))
			for j := range f.Entries {
				edgeXorbs = append(edgeXorbs, f.Entries[j].XorbHash[:])
				edgeFiles = append(edgeFiles, fh)
			}
		}

		if _, err := tx.Exec(ctx, `
INSERT INTO cas_file_recon (file_hash, entries, updated_at)
SELECT fh, ent, now()
FROM unnest($1::bytea[], $2::bytea[]) AS t(fh, ent) ORDER BY fh
ON CONFLICT (file_hash) DO UPDATE SET entries = EXCLUDED.entries, updated_at = now()`,
			fileHashes, fileEntries); err != nil {
			return 0, fmt.Errorf("pgstore: bulk upsert file_recon: %w", err)
		}

		if _, err := tx.Exec(ctx, "DELETE FROM cas_xorb_to_file WHERE file_hash = ANY($1)", fileHashes); err != nil {
			return 0, fmt.Errorf("pgstore: clear stale xorb_to_file edges: %w", err)
		}
		if len(edgeXorbs) > 0 {
			if _, err := tx.Exec(ctx, `
INSERT INTO cas_xorb_to_file (xorb_hash, file_hash)
SELECT xh, fh
FROM unnest($1::bytea[], $2::bytea[]) AS t(xh, fh)
ORDER BY xh, fh
ON CONFLICT (xorb_hash, file_hash) DO NOTHING`,
				edgeXorbs, edgeFiles); err != nil {
				return 0, fmt.Errorf("pgstore: bulk insert xorb_to_file: %w", err)
			}
		}

		if len(shaKeys) > 0 {
			if _, err := tx.Exec(ctx, `
INSERT INTO cas_sha256_to_xet (sha256, xet_hash, updated_at)
SELECT DISTINCT ON (s) s, x, now()
FROM unnest($1::bytea[], $2::bytea[]) WITH ORDINALITY AS t(s, x, ord) ORDER BY s, ord DESC
ON CONFLICT (sha256) DO UPDATE SET xet_hash = EXCLUDED.xet_hash, updated_at = now()`,
				shaKeys, shaXetHashes); err != nil {
				return 0, fmt.Errorf("pgstore: bulk upsert sha256_to_xet: %w", err)
			}
		}

		if len(edgeXorbs) > 0 {
			if _, err := tx.Exec(ctx, `
UPDATE cas_xorb_meta
SET last_access = now()
WHERE xorb_hash = ANY($1)
  AND last_access < now() - interval '60 seconds'`,
				edgeXorbs); err != nil {
				return 0, fmt.Errorf("pgstore: touch referenced xorbs: %w", err)
			}
		}
	}

	// Bulk-insert xorb->shard mappings in one UNNEST statement.
	if len(xorbs) > 0 {
		xorbKeys := make([][]byte, len(xorbs))
		for i := range xorbs {
			xorbKeys[i] = xorbs[i].Header.XorbHash[:]
		}
		if _, err := tx.Exec(ctx, `
INSERT INTO cas_xorb_to_shard (xorb_hash, shard_hash)
SELECT x, $2 FROM unnest($1::bytea[]) AS x ORDER BY x
ON CONFLICT (xorb_hash) DO NOTHING`,
			xorbKeys, shardHash[:]); err != nil {
			return 0, fmt.Errorf("pgstore: bulk insert xorb_to_shard: %w", err)
		}
	}

	// Bulk-insert chunk->shard mappings in one UNNEST statement.
	var chunkCount int
	var totalChunks int
	for _, x := range xorbs {
		totalChunks += len(x.Chunks)
	}
	if totalChunks > 0 {
		chunkKeys := make([][]byte, 0, totalChunks)
		for _, x := range xorbs {
			for i := range x.Chunks {
				chunkKeys = append(chunkKeys, x.Chunks[i].ChunkHash[:])
			}
		}
		ct, err := tx.Exec(ctx, `
INSERT INTO cas_chunk_to_shard (chunk_hash, shard_hash)
SELECT c, $2 FROM unnest($1::bytea[]) AS c ORDER BY c
ON CONFLICT (chunk_hash) DO NOTHING`,
			chunkKeys, shardHash[:])
		if err != nil {
			return 0, fmt.Errorf("pgstore: bulk insert chunk_to_shard: %w", err)
		}
		chunkCount = int(ct.RowsAffected())
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return chunkCount, nil
}

func (s *CASStore) GetShardByChunk(ctx context.Context, chunkHash merklehash.Hash) (merklehash.Hash, []byte, bool, error) {
	return s.getShardByLookup(ctx, `
SELECT cs.shard_hash, cs.size, cs.storage_key, cs.body
FROM cas_chunk_to_shard c
JOIN cas_shards cs ON cs.shard_hash = c.shard_hash
WHERE c.chunk_hash = $1`, chunkHash[:])
}

func (s *CASStore) GetShardByXorb(ctx context.Context, xorbHash merklehash.Hash) (merklehash.Hash, []byte, bool, error) {
	return s.getShardByLookup(ctx, `
SELECT cs.shard_hash, cs.size, cs.storage_key, cs.body
FROM cas_xorb_to_shard x
JOIN cas_shards cs ON cs.shard_hash = x.shard_hash
WHERE x.xorb_hash = $1`, xorbHash[:])
}

func (s *CASStore) getShardByLookup(ctx context.Context, query string, key []byte) (merklehash.Hash, []byte, bool, error) {
	var rawHash []byte
	var expectedSize int64
	var storageKey *string
	var body []byte
	err := s.db.pool.QueryRow(ctx, query, key).Scan(&rawHash, &expectedSize, &storageKey, &body)
	if errors.Is(err, pgx.ErrNoRows) {
		return merklehash.Hash{}, nil, false, nil
	}
	if err != nil {
		return merklehash.Hash{}, nil, false, err
	}
	h, err := merklehash.FromRawBytes(rawHash)
	if err != nil {
		return merklehash.Hash{}, nil, false, err
	}
	body, err = s.shardBody(ctx, h, expectedSize, storageKey, body)
	return h, body, err == nil, err
}

func (s *CASStore) shardBody(ctx context.Context, h merklehash.Hash, expectedSize int64, storageKey *string, body []byte) ([]byte, error) {
	if storageKey != nil && *storageKey != "" {
		if s.shardStore == nil {
			return nil, fmt.Errorf("pgstore: shard %s stored externally at %s, but no shard store configured", h.Hex(), *storageKey)
		}
		rc, err := s.shardStore.Get(ctx, *storageKey)
		if err != nil {
			return nil, err
		}
		defer rc.Close()
		body, err = io.ReadAll(io.LimitReader(rc, expectedSize+1))
		if err != nil {
			return nil, err
		}
	}
	if int64(len(body)) != expectedSize {
		return nil, fmt.Errorf("%w: shard %s size %d != expected %d", ErrShardCorrupt, h.Hex(), len(body), expectedSize)
	}
	if actual := merklehash.ComputeDataHash(body); actual != h {
		return nil, fmt.Errorf("%w: shard %s content hash %s != expected", ErrShardCorrupt, h.Hex(), actual.Hex())
	}
	return body, nil
}

// WithGCLock acquires a non-blocking cluster-wide session-level advisory lock
// for GC so only one replica runs garbage collection at a time. Using a
// session lock (without an open transaction) prevents
// idle_in_transaction_session_timeout from silently releasing the lock during
// long object-storage sweeps.
func (s *CASStore) WithGCLock(ctx context.Context, fn func() error) error {
	// The callback uses the pool itself. A separate connection keeps a
	// one-connection pool usable and releases the lock on disconnect.
	conn, err := pgx.ConnectConfig(ctx, s.db.pool.Config().ConnConfig)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	var locked bool
	if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", gcAdvisoryLockID).Scan(&locked); err != nil {
		return err
	}
	if !locked {
		return errors.New("storage sweep already running on another replica")
	}
	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = conn.Exec(unlockCtx, "SELECT pg_advisory_unlock($1)", gcAdvisoryLockID)
	}()
	return fn()
}

func hashSliceBytes(hashes []merklehash.Hash) [][]byte {
	keys := make([][]byte, len(hashes))
	for i := range hashes {
		keys[i] = hashes[i][:]
	}
	return keys
}

func uniqueXorbKeys(entries []shardformat.FileDataSequenceEntry) [][]byte {
	seen := make(map[merklehash.Hash]struct{}, len(entries))
	out := make([][]byte, 0, len(entries))
	for _, e := range entries {
		if _, ok := seen[e.XorbHash]; ok {
			continue
		}
		seen[e.XorbHash] = struct{}{}
		b := make([]byte, len(e.XorbHash))
		copy(b, e.XorbHash[:])
		out = append(out, b)
	}
	return out
}

func decodeSHA256Hex(sha256Hex string) ([]byte, error) {
	b, err := hex.DecodeString(sha256Hex)
	if err != nil {
		return nil, fmt.Errorf("pgstore: invalid sha256 hex: %w", err)
	}
	if len(b) != 32 {
		return nil, fmt.Errorf("pgstore: invalid sha256 length %d (want 32 bytes)", len(b))
	}
	return b, nil
}

func encodeFileReconEntries(entries []shardformat.FileDataSequenceEntry) []byte {
	if len(entries) == 0 {
		return []byte{}
	}
	buf := make([]byte, len(entries)*reconEntrySize)
	for i, e := range entries {
		off := i * reconEntrySize
		copy(buf[off:off+32], e.XorbHash[:])
		binary.LittleEndian.PutUint32(buf[off+32:], e.XorbFlags)
		binary.LittleEndian.PutUint32(buf[off+36:], e.UnpackedSegmentBytes)
		binary.LittleEndian.PutUint32(buf[off+40:], e.ChunkIndexStart)
		binary.LittleEndian.PutUint32(buf[off+44:], e.ChunkIndexEnd)
	}
	return buf
}

func decodeFileReconEntries(raw []byte) ([]shardformat.FileDataSequenceEntry, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	if len(raw)%reconEntrySize != 0 {
		return nil, fmt.Errorf("pgstore: corrupt file_recon byte length %d", len(raw))
	}
	n := len(raw) / reconEntrySize
	out := make([]shardformat.FileDataSequenceEntry, n)
	for i := 0; i < n; i++ {
		off := i * reconEntrySize
		h, err := merklehash.FromRawBytes(raw[off : off+32])
		if err != nil {
			return nil, fmt.Errorf("pgstore: decode file_recon hash: %w", err)
		}
		out[i] = shardformat.FileDataSequenceEntry{
			XorbHash:             h,
			XorbFlags:            binary.LittleEndian.Uint32(raw[off+32:]),
			UnpackedSegmentBytes: binary.LittleEndian.Uint32(raw[off+36:]),
			ChunkIndexStart:      binary.LittleEndian.Uint32(raw[off+40:]),
			ChunkIndexEnd:        binary.LittleEndian.Uint32(raw[off+44:]),
		}
	}
	return out, nil
}

func encodeUint32Slice(vals []uint32) []byte {
	if len(vals) == 0 {
		return []byte{}
	}
	buf := make([]byte, len(vals)*4)
	for i, v := range vals {
		binary.LittleEndian.PutUint32(buf[i*4:], v)
	}
	return buf
}

func decodeUint32Slice(buf []byte) ([]uint32, error) {
	if len(buf) == 0 {
		return nil, nil
	}
	if len(buf)%4 != 0 {
		return nil, fmt.Errorf("pgstore: corrupt uint32 offset array length %d", len(buf))
	}
	out := make([]uint32, len(buf)/4)
	for i := range out {
		out[i] = binary.LittleEndian.Uint32(buf[i*4:])
	}
	return out, nil
}

// RelatedXorbs reads ordered reconstruction terms in one statement. Files
// with just the home xorb cannot contribute another chunk to the answer.
func (s *CASStore) RelatedXorbs(ctx context.Context, home merklehash.Hash, limit int) ([]merklehash.Hash, error) {
	if limit <= 0 {
		return nil, nil
	}
	rows, err := s.db.pool.Query(ctx, `
SELECT r.entries FROM cas_xorb_to_file e
JOIN cas_file_recon r USING(file_hash)
WHERE e.xorb_hash=$1 AND octet_length(r.entries)>$2
ORDER BY e.file_hash`, home[:], reconEntrySize)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	seen := map[merklehash.Hash]bool{home: true}
	var out []merklehash.Hash
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		if len(raw)%reconEntrySize != 0 {
			return nil, errors.New("invalid reconstruction length")
		}
		for len(raw) > 0 {
			h := merklehash.Hash(raw[:32])
			raw = raw[reconEntrySize:]
			if !seen[h] {
				seen[h] = true
				out = append(out, h)
				if len(out) >= limit {
					return out, nil
				}
			}
		}
	}
	return out, rows.Err()
}

// walkShardBatchBytes bounds the inline shard bodies held in memory at once.
const (
	walkShardBatchBytes = 32 << 20
	walkShardBatchMax   = 64
)

// WalkShards reads each body once, in order of the first matching term.
// It first reads only metadata (no bodies). Inline bodies are then fetched
// in bounded batches just ahead of visit, so memory stays bounded and an
// early stop skips the remaining reads. No database connection is held
// while external bodies are fetched or visit runs.
func (s *CASStore) WalkShards(ctx context.Context, hashes []merklehash.Hash, skip merklehash.Hash, visit func(merklehash.Hash, []byte) bool) error {
	if len(hashes) == 0 {
		return nil
	}
	rows, err := s.db.pool.Query(ctx, `
SELECT s.shard_hash,s.size,s.storage_key FROM (
 SELECT m.shard_hash,min(ord) AS first_term
 FROM unnest($1::bytea[]) WITH ORDINALITY AS t(xorb_hash,ord)
 JOIN cas_xorb_to_shard m USING(xorb_hash)
 WHERE m.shard_hash<>$2
 GROUP BY m.shard_hash
) wanted JOIN cas_shards s USING(shard_hash) ORDER BY first_term`, hashSliceBytes(hashes), skip[:])
	if err != nil {
		return err
	}
	type shardMeta struct {
		hash       merklehash.Hash
		size       int64
		storageKey *string
	}
	var metas []shardMeta
	for rows.Next() {
		var raw []byte
		var m shardMeta
		if err := rows.Scan(&raw, &m.size, &m.storageKey); err != nil {
			rows.Close()
			return err
		}
		if m.hash, err = merklehash.FromRawBytes(raw); err != nil {
			rows.Close()
			return err
		}
		metas = append(metas, m)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}

	inline := func(m shardMeta) bool { return m.storageKey == nil || *m.storageKey == "" }
	loaded := make(map[merklehash.Hash][]byte)
	for i, m := range metas {
		var body []byte
		if inline(m) {
			if _, ok := loaded[m.hash]; !ok {
				var batch [][]byte
				var bytes int64
				for _, n := range metas[i:] {
					if !inline(n) {
						continue
					}
					if len(batch) > 0 && (len(batch) >= walkShardBatchMax || bytes+n.size > walkShardBatchBytes) {
						break
					}
					batch = append(batch, n.hash[:])
					bytes += n.size
				}
				if err := s.loadInlineShards(ctx, batch, loaded); err != nil {
					return err
				}
			}
			body = loaded[m.hash]
			delete(loaded, m.hash)
		}
		body, err := s.shardBody(ctx, m.hash, m.size, m.storageKey, body)
		if err != nil {
			return err
		}
		if !visit(m.hash, body) {
			break
		}
	}
	return nil
}

func (s *CASStore) loadInlineShards(ctx context.Context, keys [][]byte, into map[merklehash.Hash][]byte) error {
	rows, err := s.db.pool.Query(ctx, "SELECT shard_hash, body FROM cas_shards WHERE shard_hash = ANY($1)", keys)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var raw, body []byte
		if err := rows.Scan(&raw, &body); err != nil {
			return err
		}
		h, err := merklehash.FromRawBytes(raw)
		if err != nil {
			return err
		}
		into[h] = body
	}
	return rows.Err()
}

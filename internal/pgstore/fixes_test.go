package pgstore

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/guilt/xet-server/internal/hubserver"
	"github.com/guilt/xet-server/internal/merklehash"
	"github.com/guilt/xet-server/internal/shardformat"
	"github.com/guilt/xet-server/internal/storage"
	"github.com/guilt/xet-server/internal/xorbformat"
)

func TestRetryTx(t *testing.T) {
	t.Run("retries deadlock and serialization failure", func(t *testing.T) {
		for _, code := range []string{"40P01", "40001"} {
			calls := 0
			err := retryTx(t.Context(), func() error {
				calls++
				if calls < 3 {
					return &pgconn.PgError{Code: code}
				}
				return nil
			})
			if err != nil {
				t.Fatalf("code %s: unexpected error: %v", code, err)
			}
			if calls != 3 {
				t.Fatalf("code %s: calls = %d, want 3", code, calls)
			}
		}
	})

	t.Run("stops after max attempts", func(t *testing.T) {
		calls := 0
		pgErr := &pgconn.PgError{Code: "40P01"}
		err := retryTx(t.Context(), func() error {
			calls++
			return pgErr
		})
		if !errors.Is(err, pgErr) {
			t.Fatalf("err = %v, want %v", err, pgErr)
		}
		if calls != 3 {
			t.Fatalf("calls = %d, want 3", calls)
		}
	})

	t.Run("does not retry non-retryable error", func(t *testing.T) {
		calls := 0
		pgErr := &pgconn.PgError{Code: "23505"}
		err := retryTx(t.Context(), func() error {
			calls++
			return pgErr
		})
		if !errors.Is(err, pgErr) {
			t.Fatalf("err = %v, want %v", err, pgErr)
		}
		if calls != 1 {
			t.Fatalf("calls = %d, want 1", calls)
		}
	})

	t.Run("respects context cancellation during backoff", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		calls := 0
		err := retryTx(ctx, func() error {
			calls++
			cancel()
			return &pgconn.PgError{Code: "40P01"}
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if calls != 1 {
			t.Fatalf("calls = %d, want 1", calls)
		}
	})
}

func TestWithGCLockSessionLevelNoOpenTx(t *testing.T) {
	a, b := replicaPair(t)
	ctx := t.Context()
	// Configure an aggressive idle_in_transaction_session_timeout on a copy of
	// the pool config; a transaction-scoped advisory lock would be dropped
	// mid-callback, whereas a session-level lock stays held.
	ca := NewCASStore(a, nil)
	cb := NewCASStore(b, nil)

	err := ca.WithGCLock(ctx, func() error {
		// Second replica must still see the lock as held.
		if err := cb.WithGCLock(ctx, func() error {
			t.Error("second replica acquired GC lock while first held it")
			return nil
		}); err == nil {
			t.Fatal("expected second replica WithGCLock to fail while held")
		}

		// No session should be sitting idle in transaction holding our lock.
		var idleInTx int
		if err := b.pool.QueryRow(ctx, `
SELECT count(*) FROM pg_stat_activity
WHERE datname = current_database()
  AND state = 'idle in transaction'
  AND pid IN (
    SELECT pid FROM pg_locks
    WHERE locktype = 'advisory' AND ((classid::bigint << 32) | objid::bigint) = $1
  )`, gcAdvisoryLockID).Scan(&idleInTx); err != nil {
			return err
		}
		if idleInTx != 0 {
			t.Fatalf("expected 0 idle-in-transaction advisory lock holders, got %d", idleInTx)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WithGCLock failed: %v", err)
	}

	// Lock must be released after callback returns.
	if err := cb.WithGCLock(ctx, func() error { return nil }); err != nil {
		t.Fatalf("second replica failed to acquire GC lock after release: %v", err)
	}
}

type hookShardStore struct {
	data map[string][]byte
	onOp func(ctx context.Context) error
}

func (s *hookShardStore) Put(_ context.Context, key string, r io.Reader, _ int64) (bool, error) {
	b, err := io.ReadAll(r)
	if err != nil {
		return false, err
	}
	if s.data == nil {
		s.data = make(map[string][]byte)
	}
	_, exists := s.data[key]
	s.data[key] = b
	return !exists, nil
}

func (s *hookShardStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if s.onOp != nil {
		if err := s.onOp(ctx); err != nil {
			return nil, err
		}
	}
	b, ok := s.data[key]
	if !ok {
		return nil, storage.ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}

func (s *hookShardStore) GetRange(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	return nil, storage.ErrNotFound
}

func (s *hookShardStore) Has(_ context.Context, key string) (bool, error) {
	_, ok := s.data[key]
	return ok, nil
}

func (s *hookShardStore) Size(_ context.Context, key string) (int64, error) {
	b, ok := s.data[key]
	if !ok {
		return 0, storage.ErrNotFound
	}
	return int64(len(b)), nil
}

func (s *hookShardStore) Delete(_ context.Context, key string) error {
	delete(s.data, key)
	return nil
}

func TestWalkShardsReleasesPoolBeforeExternalReads(t *testing.T) {
	dsn := isolatedDSN(t)
	db, err := Open(t.Context(), dsnWithParam(t, dsn, "pool_max_conns", "1"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// Querying the 1-connection pool inside shardStore.Get and inside visit
	// would deadlock if WalkShards still held rows open.
	ext := &hookShardStore{
		onOp: func(ctx context.Context) error {
			var one int
			return db.pool.QueryRow(ctx, "SELECT 1").Scan(&one)
		},
	}
	cas := NewCASStore(db, ext)
	xorbHash := merklehash.ComputeDataHash([]byte("xorb-1"))
	body := []byte("shard-body-1")
	shardHash := merklehash.ComputeDataHash(body)
	if _, err := cas.IndexShard(t.Context(), shardHash, body, nil, []shardformat.XorbEntry{{
		Header: shardformat.XorbChunkSequenceHeader{XorbHash: xorbHash},
	}}, time.Now()); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var visited int
	err = cas.WalkShards(ctx, []merklehash.Hash{xorbHash}, merklehash.Hash{}, func(h merklehash.Hash, b []byte) bool {
		var one int
		if qErr := db.pool.QueryRow(ctx, "SELECT 1").Scan(&one); qErr != nil {
			t.Errorf("pool query inside visit failed: %v", qErr)
			return false
		}
		if h != shardHash || !bytes.Equal(b, body) {
			t.Errorf("unexpected shard (%s, %q)", h.Hex(), b)
		}
		visited++
		return true
	})
	if err != nil {
		t.Fatalf("WalkShards failed: %v", err)
	}
	if visited != 1 {
		t.Fatalf("visited = %d, want 1", visited)
	}
}

func TestMergeBatchExplicitNullSemantics(t *testing.T) {
	a, b := replicaPair(t)
	writer, reader := NewHubStore(a), NewHubStore(b)
	ctx := t.Context()

	// Seed row with sha256 + size and NULL xet_hash (like a commit).
	if err := writer.CommitFiles(ctx, "model", "nullsem", "main", "c1", []string{"f.bin"}, []string{"sha-old"}, []int64{42}); err != nil {
		t.Fatal(err)
	}
	h1 := merklehash.ComputeDataHash([]byte("h1"))
	h2 := merklehash.ComputeDataHash([]byte("h2"))

	// Sparse listing fills NULL xet_hash while preserving sha256 and size.
	if err := writer.MergeFile(ctx, "model", "nullsem", "main", "f.bin", "", 0, h1); err != nil {
		t.Fatal(err)
	}
	sha, gotH, size, oid, ok, err := reader.GetFile(ctx, "model", "nullsem", "main", "f.bin")
	if err != nil || !ok || sha != "sha-old" || gotH != h1 || size != 42 || oid != "c1" {
		t.Fatalf("after backfill: sha=%q h=%s size=%d oid=%q ok=%v err=%v", sha, gotH.Hex(), size, oid, ok, err)
	}

	// Conflicting unversioned MergeFile must NOT overwrite committed row.
	if err := writer.MergeFile(ctx, "model", "nullsem", "main", "f.bin", "", 0, h2); err != nil {
		t.Fatal(err)
	}
	sha, gotH, size, oid, ok, err = reader.GetFile(ctx, "model", "nullsem", "main", "f.bin")
	if err != nil || !ok || sha != "sha-old" || gotH != h1 || size != 42 || oid != "c1" {
		t.Fatalf("after unversioned conflicting merge: sha=%q h=%s size=%d oid=%q ok=%v err=%v", sha, gotH.Hex(), size, oid, ok, err)
	}

	// Explicit new commit OID replaces the row's metadata.
	if err := writer.MergeRevision(ctx, "model", "nullsem", "main", "c2", []hubserver.FileRef{{Path: "f.bin", XetHash: h2}}); err != nil {
		t.Fatal(err)
	}
	sha, gotH, size, oid, ok, err = reader.GetFile(ctx, "model", "nullsem", "main", "f.bin")
	if err != nil || !ok || sha != "" || gotH != h2 || size != 0 || oid != "c2" {
		t.Fatalf("after versioned xet replace: sha=%q h=%s size=%d oid=%q ok=%v err=%v", sha, gotH.Hex(), size, oid, ok, err)
	}
}

func TestStaleUnversionedTreeCannotOverwriteCommittedRevision(t *testing.T) {
	a, b := replicaPair(t)
	repA, repB := NewHubStore(a), NewHubStore(b)
	ctx := t.Context()

	// Replica B commits newCommit with sha=new, size=2.
	if err := repB.MergeRevision(ctx, "model", "race", "main", "newCommit", []hubserver.FileRef{
		{Path: "weights.bin", SHA256Hex: "new", Size: 2},
	}); err != nil {
		t.Fatal(err)
	}
	// Replica A finishes a stale unversioned tree fetch (oid="") with sha=old, size=1.
	if err := repA.MergeFiles(ctx, "model", "race", "main", []hubserver.FileRef{
		{Path: "weights.bin", SHA256Hex: "old", Size: 1},
	}); err != nil {
		t.Fatal(err)
	}
	sha, _, size, oid, ok, err := repB.GetFile(ctx, "model", "race", "main", "weights.bin")
	if err != nil || !ok || oid != "newCommit" || sha != "new" || size != 2 {
		t.Fatalf("got oid=%q sha=%q size=%d ok=%v err=%v; want newCommit/new/2", oid, sha, size, ok, err)
	}
}

func TestCorruptShardObjectRejected(t *testing.T) {
	db, err := Open(t.Context(), isolatedDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	ext := &hookShardStore{}
	cas := NewCASStore(db, ext)
	xorbHash := merklehash.ComputeDataHash([]byte("xorb-corrupt"))
	chunkHash := merklehash.ComputeDataHash([]byte("chunk-corrupt"))
	body := []byte("original-shard-bytes!")
	shardHash := merklehash.ComputeDataHash(body)
	if _, err := cas.IndexShard(t.Context(), shardHash, body, nil, []shardformat.XorbEntry{{
		Header: shardformat.XorbChunkSequenceHeader{XorbHash: xorbHash},
		Chunks: []shardformat.XorbChunkSequenceEntry{{ChunkHash: chunkHash}},
	}}, time.Now()); err != nil {
		t.Fatal(err)
	}

	// Replace external object with different bytes of the exact same length.
	tampered := []byte("tampered-shard-bytes!")
	ext.data["shards/"+shardHash.Hex()] = tampered
	if _, _, found, err := cas.GetShardByChunk(t.Context(), chunkHash); !errors.Is(err, ErrShardCorrupt) || found {
		t.Fatalf("same-length tamper: found=%v err=%v, want ErrShardCorrupt", found, err)
	}
	if err := cas.WalkShards(t.Context(), []merklehash.Hash{xorbHash}, merklehash.Hash{}, func(merklehash.Hash, []byte) bool {
		t.Error("visit must not be called for corrupt shard")
		return false
	}); !errors.Is(err, ErrShardCorrupt) {
		t.Fatalf("WalkShards same-length tamper: err=%v, want ErrShardCorrupt", err)
	}

	// Oversized object is also rejected without unbounded reads.
	ext.data["shards/"+shardHash.Hex()] = append([]byte{}, body...)
	ext.data["shards/"+shardHash.Hex()] = append(ext.data["shards/"+shardHash.Hex()], 'X')
	if _, _, found, err := cas.GetShardByChunk(t.Context(), chunkHash); !errors.Is(err, ErrShardCorrupt) || found {
		t.Fatalf("oversized tamper: found=%v err=%v, want ErrShardCorrupt", found, err)
	}
}

func TestPublishXorbDoesNotHoldDBPoolDuringStoragePut(t *testing.T) {
	dsn := isolatedDSN(t)
	db, err := Open(t.Context(), dsnWithParam(t, dsn, "pool_max_conns", "1"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	cas := NewCASStore(db, nil)
	h := merklehash.ComputeDataHash([]byte("slow-put-xorb"))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	// With pool_max_conns=1, Ping inside put() would timeout if PublishXorb
	// held a database transaction/connection open across the S3 PUT.
	if err := cas.PublishXorb(ctx, h, xorbformat.FooterV1{}, 10, time.Now(), func() error {
		pingCtx, stop := context.WithTimeout(ctx, 150*time.Millisecond)
		defer stop()
		return db.Ping(pingCtx)
	}); err != nil {
		t.Fatalf("PublishXorb held DB pool during put(): %v", err)
	}
}

func TestMigrateConcurrentIndexesValidAndIdempotent(t *testing.T) {
	db, err := Open(t.Context(), isolatedDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.Migrate(t.Context()); err != nil {
		t.Fatalf("second Migrate failed: %v", err)
	}
	for _, name := range []string{"hub_files_size_by_hash", "cas_xorb_lru", "idx_cas_xorb_to_file_file_hash"} {
		var valid bool
		if err := db.pool.QueryRow(t.Context(), `
SELECT i.indisvalid
FROM pg_index i
JOIN pg_class c ON c.oid = i.indexrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = current_schema() AND c.relname = $1`, name).Scan(&valid); err != nil {
			t.Fatalf("index %s lookup failed: %v", name, err)
		}
		if !valid {
			t.Fatalf("index %s is not valid", name)
		}
	}
}

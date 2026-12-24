package pgstore

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
)

// migration is one recorded schema change. A migration is either
// transactional (upgrade and sql) or online (index or dropIndexes). Online
// migrations run outside a transaction and must be idempotent.
type migration struct {
	version int
	name    string

	// Transactional part.
	upgrade func(context.Context, pgx.Tx) error
	sql     string

	// Online part.
	index       *indexSpec
	requires    []string // indexes that must be valid before dropIndexes
	dropIndexes []string
}

// indexSpec describes an index built with CREATE INDEX CONCURRENTLY.
type indexSpec struct {
	name string
	def  string // text after the index name, for example "ON t (c)"
}

var migrations = []migration{
	{
		version: 1,
		name:    "initial_schema",
		sql: `
CREATE TABLE IF NOT EXISTS cas_file_recon (
	file_hash   BYTEA       PRIMARY KEY CHECK (octet_length(file_hash) = 32),
	entries     BYTEA       NOT NULL,
	updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
) WITH (
	fillfactor = 90,
	autovacuum_vacuum_scale_factor = 0.05,
	autovacuum_analyze_scale_factor = 0.02
);

-- The primary key covers reverse lookups by xorb.
CREATE TABLE IF NOT EXISTS cas_xorb_to_file (
	xorb_hash BYTEA NOT NULL CHECK (octet_length(xorb_hash) = 32),
	file_hash BYTEA NOT NULL REFERENCES cas_file_recon(file_hash) ON DELETE CASCADE,
	PRIMARY KEY (xorb_hash, file_hash)
) WITH (
	autovacuum_vacuum_scale_factor = 0.05,
	autovacuum_analyze_scale_factor = 0.02
);

CREATE TABLE IF NOT EXISTS cas_xorb_meta (
	xorb_hash              BYTEA       PRIMARY KEY CHECK (octet_length(xorb_hash) = 32),
	num_chunks             INTEGER     NOT NULL CHECK (num_chunks >= 0),
	chunk_boundary_offsets BYTEA       NOT NULL,
	unpacked_chunk_offsets BYTEA       NOT NULL,
	raw_length             BIGINT      NOT NULL CHECK (raw_length >= 0),
	last_access            TIMESTAMPTZ NOT NULL DEFAULT now(),
	updated_at             TIMESTAMPTZ NOT NULL DEFAULT now()
) WITH (
	fillfactor = 85,
	autovacuum_vacuum_scale_factor = 0.05,
	autovacuum_analyze_scale_factor = 0.02
);

CREATE TABLE IF NOT EXISTS cas_sha256_to_xet (
	sha256     BYTEA       PRIMARY KEY CHECK (octet_length(sha256) = 32),
	xet_hash   BYTEA       NOT NULL CHECK (octet_length(xet_hash) = 32),
	updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
) WITH (
	fillfactor = 90,
	autovacuum_vacuum_scale_factor = 0.05,
	autovacuum_analyze_scale_factor = 0.02
);

CREATE TABLE IF NOT EXISTS cas_shards (
	shard_hash  BYTEA       PRIMARY KEY CHECK (octet_length(shard_hash) = 32),
	storage_key TEXT,
	body        BYTEA,
	size        BIGINT      NOT NULL CHECK (size >= 0),
	indexed_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
	CHECK (storage_key IS NOT NULL OR body IS NOT NULL)
);
ALTER TABLE cas_shards ALTER COLUMN body SET STORAGE EXTENDED;

CREATE TABLE IF NOT EXISTS cas_chunk_to_shard (
	chunk_hash BYTEA PRIMARY KEY CHECK (octet_length(chunk_hash) = 32),
	shard_hash BYTEA NOT NULL REFERENCES cas_shards(shard_hash) ON DELETE CASCADE
) WITH (
	autovacuum_vacuum_scale_factor = 0.05,
	autovacuum_analyze_scale_factor = 0.02
);
CREATE INDEX IF NOT EXISTS idx_cas_chunk_to_shard_shard_hash ON cas_chunk_to_shard (shard_hash);

CREATE TABLE IF NOT EXISTS cas_xorb_to_shard (
	xorb_hash  BYTEA PRIMARY KEY CHECK (octet_length(xorb_hash) = 32),
	shard_hash BYTEA NOT NULL REFERENCES cas_shards(shard_hash) ON DELETE CASCADE
) WITH (
	autovacuum_vacuum_scale_factor = 0.05,
	autovacuum_analyze_scale_factor = 0.02
);
CREATE INDEX IF NOT EXISTS idx_cas_xorb_to_shard_shard_hash ON cas_xorb_to_shard (shard_hash);

CREATE TABLE IF NOT EXISTS hub_repos (
	repo_type  TEXT        NOT NULL,
	repo_id    TEXT        NOT NULL,
	created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
	PRIMARY KEY (repo_type, repo_id)
);

CREATE TABLE IF NOT EXISTS hub_revisions (
	repo_type   TEXT        NOT NULL,
	repo_id     TEXT        NOT NULL,
	revision    TEXT        NOT NULL,
	commit_oid  TEXT        NOT NULL DEFAULT '',
	commit_seen BOOLEAN     NOT NULL DEFAULT FALSE,
	updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
	PRIMARY KEY (repo_type, repo_id, revision),
	FOREIGN KEY (repo_type, repo_id) REFERENCES hub_repos(repo_type, repo_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS hub_files (
	repo_type  TEXT        NOT NULL,
	repo_id    TEXT        NOT NULL,
	revision   TEXT        NOT NULL,
	path       TEXT        NOT NULL,
	sha256_hex TEXT        NOT NULL DEFAULT '',
	xet_hash   BYTEA       CHECK (xet_hash IS NULL OR octet_length(xet_hash) = 32),
	size       BIGINT      NOT NULL DEFAULT 0,
	updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
	PRIMARY KEY (repo_type, repo_id, revision, path),
	FOREIGN KEY (repo_type, repo_id, revision) REFERENCES hub_revisions(repo_type, repo_id, revision) ON DELETE CASCADE
) WITH (
	fillfactor = 90,
	autovacuum_vacuum_scale_factor = 0.05,
	autovacuum_analyze_scale_factor = 0.02
);
CREATE INDEX IF NOT EXISTS idx_hub_files_xet_hash ON hub_files (xet_hash) WHERE xet_hash IS NOT NULL;


CREATE TABLE IF NOT EXISTS hub_lfs_locks (
	repo_type  TEXT        NOT NULL,
	repo_id    TEXT        NOT NULL,
	lock_id    TEXT        NOT NULL,
	path       TEXT        NOT NULL,
	owner_name TEXT        NOT NULL DEFAULT '',
	locked_at  TIMESTAMPTZ NOT NULL,
	PRIMARY KEY (repo_type, repo_id, lock_id),
	UNIQUE (repo_type, repo_id, path)
);

CREATE TABLE IF NOT EXISTS proxy_state (
	key        TEXT        PRIMARY KEY,
	value      TEXT        NOT NULL,
	updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
`,
	},
	{version: 2, name: "metadata_bounds", sql: `
DO $$
BEGIN
	IF NOT EXISTS (SELECT 1 FROM pg_constraint
		WHERE conrelid = 'hub_files'::regclass AND conname = 'hub_files_size_nonnegative') THEN
		ALTER TABLE hub_files ADD CONSTRAINT hub_files_size_nonnegative CHECK (size >= 0) NOT VALID;
	END IF;
	IF NOT EXISTS (SELECT 1 FROM pg_constraint
		WHERE conrelid = 'cas_xorb_meta'::regclass AND conname = 'cas_xorb_offsets_match_chunks') THEN
		ALTER TABLE cas_xorb_meta ADD CONSTRAINT cas_xorb_offsets_match_chunks CHECK (
			octet_length(chunk_boundary_offsets) = 4::bigint*num_chunks AND
			octet_length(unpacked_chunk_offsets) = 4::bigint*num_chunks) NOT VALID;
	END IF;
END $$;`},
	{
		version: 3,
		name:    "binary_reconstruction",
		upgrade: upgradeReconstruction,
		// Each statement is idempotent. A database that committed an
		// earlier, partly recorded form of this migration can run it again.
		sql: `
DO $$
BEGIN
	IF NOT EXISTS (SELECT 1 FROM pg_constraint
		WHERE conrelid = 'cas_file_recon'::regclass AND conname = 'cas_recon_entries_length') THEN
		ALTER TABLE cas_file_recon ADD CONSTRAINT cas_recon_entries_length CHECK (octet_length(entries) % 48 = 0) NOT VALID;
	END IF;
	IF EXISTS (SELECT 1 FROM pg_attribute a JOIN pg_collation c ON c.oid = a.attcollation
		WHERE a.attrelid = 'hub_files'::regclass AND a.attname = 'path' AND c.collname <> 'C') THEN
		ALTER TABLE hub_files ALTER COLUMN path TYPE text COLLATE "C";
	END IF;
END $$;
ALTER TABLE cas_file_recon VALIDATE CONSTRAINT cas_recon_entries_length;
ALTER TABLE hub_files VALIDATE CONSTRAINT hub_files_size_nonnegative;
ALTER TABLE cas_xorb_meta VALIDATE CONSTRAINT cas_xorb_offsets_match_chunks;
-- Earlier binary writers missed deletes for all-empty batches.
DELETE FROM cas_xorb_to_file e USING cas_file_recon r
WHERE r.file_hash = e.file_hash AND octet_length(r.entries) = 0;`,
	},
	{
		version: 4,
		name:    "revision_generation_and_upload_leases",
		sql: `
-- generation increases every time a revision moves to another commit.
ALTER TABLE hub_revisions ADD COLUMN IF NOT EXISTS generation BIGINT NOT NULL DEFAULT 0;

-- One row per in-progress xorb upload. Eviction skips a xorb while any
-- lease on it has not expired.
CREATE TABLE IF NOT EXISTS cas_xorb_uploads (
	xorb_hash  BYTEA       NOT NULL CHECK (octet_length(xorb_hash) = 32),
	owner      TEXT        NOT NULL,
	expires_at TIMESTAMPTZ NOT NULL,
	PRIMARY KEY (xorb_hash, owner)
);`,
	},
	{
		version: 5,
		name:    "index_hub_files_size_by_hash",
		index:   &indexSpec{name: "hub_files_size_by_hash", def: "ON hub_files (xet_hash, size DESC) WHERE xet_hash IS NOT NULL"},
	},
	{
		version: 6,
		name:    "index_cas_xorb_lru",
		index:   &indexSpec{name: "cas_xorb_lru", def: "ON cas_xorb_meta (last_access, xorb_hash)"},
	},
	{
		version: 7,
		name:    "index_cas_xorb_to_file_file_hash",
		index:   &indexSpec{name: "idx_cas_xorb_to_file_file_hash", def: "ON cas_xorb_to_file (file_hash)"},
	},
	{
		// Drop superseded indexes only after their replacements are valid,
		// so lookups never run without an index.
		version:     8,
		name:        "drop_superseded_indexes",
		dropIndexes: []string{"idx_hub_files_sha256_hex", "idx_hub_files_xet_hash", "idx_cas_xorb_meta_last_access"},
		requires:    []string{"hub_files_size_by_hash", "cas_xorb_lru"},
	},
}

// migrationStepHook, when set by tests, runs before each pending migration.
// An error aborts Migrate at that step.
var migrationStepHook func(version int) error

const (
	migrationLockMinWait = 50 * time.Millisecond
	migrationLockMaxWait = 2 * time.Second
)

// Migrate applies all pending schema migrations.
//
// Locking: a session-level advisory lock serializes replicas. The lock is
// taken with pg_try_advisory_lock and the waiter sleeps between attempts
// with no statement or transaction open. CREATE INDEX CONCURRENTLY waits for
// every transaction that is older than the index build; a waiter blocked
// inside pg_advisory_lock would be such a transaction and cause a deadlock.
//
// Atomicity: consecutive pending transactional migrations are applied and
// recorded in one transaction, so a failure rolls all of them back.
// Concurrent index builds and index drops cannot run in a transaction. Each
// of them is a separate migration that is idempotent, repairs invalid
// indexes left by an interrupted build, and is recorded only after it
// completes.
func (db *DB) Migrate(ctx context.Context) error {
	conn, err := db.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	if err := acquireMigrationLock(ctx, conn.Conn()); err != nil {
		conn.Release()
		return err
	}
	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var unlocked bool
		if err := conn.QueryRow(unlockCtx, "SELECT pg_advisory_unlock($1)", migrationAdvisoryLockID).Scan(&unlocked); err != nil || !unlocked {
			// Closing the session is the only other way to release a
			// session-level lock. Never return a lock holder to the pool.
			_ = conn.Conn().Close(unlockCtx)
		}
		conn.Release()
	}()

	if _, err := conn.Exec(ctx, `
CREATE TABLE IF NOT EXISTS schema_migrations (
	version    INTEGER     PRIMARY KEY,
	name       TEXT        NOT NULL,
	applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
)`); err != nil {
		return fmt.Errorf("pgstore: create schema_migrations: %w", err)
	}
	applied, err := appliedMigrations(ctx, conn.Conn())
	if err != nil {
		return err
	}

	for i := 0; i < len(migrations); {
		m := migrations[i]
		if applied[m.version] {
			i++
			continue
		}
		if !m.transactional() {
			if err := applyOnlineMigration(ctx, conn.Conn(), m); err != nil {
				return err
			}
			i++
			continue
		}
		j := i
		for j < len(migrations) && migrations[j].transactional() {
			j++
		}
		if err := applyTxMigrations(ctx, conn.Conn(), migrations[i:j], applied); err != nil {
			return err
		}
		i = j
	}
	return nil
}

func (m migration) transactional() bool {
	return m.index == nil && len(m.dropIndexes) == 0
}

func acquireMigrationLock(ctx context.Context, conn *pgx.Conn) error {
	wait := migrationLockMinWait
	for {
		var locked bool
		if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", migrationAdvisoryLockID).Scan(&locked); err != nil {
			return fmt.Errorf("pgstore: acquire migration lock: %w", err)
		}
		if locked {
			return nil
		}
		// Jitter avoids replicas that start together polling in lockstep.
		sleep := wait/2 + time.Duration(rand.Int64N(int64(wait)))
		select {
		case <-ctx.Done():
			return fmt.Errorf("pgstore: wait for migration lock: %w", ctx.Err())
		case <-time.After(sleep):
		}
		wait = min(wait*2, migrationLockMaxWait)
	}
}

func appliedMigrations(ctx context.Context, conn *pgx.Conn) (map[int]bool, error) {
	rows, err := conn.Query(ctx, "SELECT version FROM schema_migrations")
	if err != nil {
		return nil, fmt.Errorf("pgstore: read schema_migrations: %w", err)
	}
	versions, err := pgx.CollectRows(rows, pgx.RowTo[int32])
	if err != nil {
		return nil, fmt.Errorf("pgstore: read schema_migrations: %w", err)
	}
	applied := make(map[int]bool, len(versions))
	for _, v := range versions {
		applied[int(v)] = true
	}
	return applied, nil
}

func applyTxMigrations(ctx context.Context, conn *pgx.Conn, batch []migration, applied map[int]bool) error {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	var done []int
	for _, m := range batch {
		if applied[m.version] {
			continue
		}
		if migrationStepHook != nil {
			if err := migrationStepHook(m.version); err != nil {
				return fmt.Errorf("pgstore: apply migration %d (%s): %w", m.version, m.name, err)
			}
		}
		if m.upgrade != nil {
			if err := m.upgrade(ctx, tx); err != nil {
				return fmt.Errorf("pgstore: apply migration %d (%s): %w", m.version, m.name, err)
			}
		}
		if _, err := tx.Exec(ctx, m.sql); err != nil {
			return fmt.Errorf("pgstore: apply migration %d (%s): %w", m.version, m.name, err)
		}
		if _, err := tx.Exec(ctx, "INSERT INTO schema_migrations (version, name) VALUES ($1, $2)", m.version, m.name); err != nil {
			return fmt.Errorf("pgstore: record migration %d: %w", m.version, err)
		}
		done = append(done, m.version)
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	for _, v := range done {
		applied[v] = true
	}
	return nil
}

// applyOnlineMigration runs one migration that cannot run in a transaction.
// It is safe to repeat after an interruption at any point.
func applyOnlineMigration(ctx context.Context, conn *pgx.Conn, m migration) error {
	if migrationStepHook != nil {
		if err := migrationStepHook(m.version); err != nil {
			return fmt.Errorf("pgstore: apply migration %d (%s): %w", m.version, m.name, err)
		}
	}
	if m.index != nil {
		if err := ensureIndex(ctx, conn, *m.index); err != nil {
			return fmt.Errorf("pgstore: apply migration %d (%s): %w", m.version, m.name, err)
		}
	}
	for _, name := range m.requires {
		state, err := indexState(ctx, conn, name)
		if err != nil {
			return fmt.Errorf("pgstore: apply migration %d (%s): %w", m.version, m.name, err)
		}
		if state != indexValid {
			return fmt.Errorf("pgstore: apply migration %d (%s): required index %s is not valid", m.version, m.name, name)
		}
	}
	for _, name := range m.dropIndexes {
		if _, err := conn.Exec(ctx, "DROP INDEX CONCURRENTLY IF EXISTS "+pgx.Identifier{name}.Sanitize()); err != nil {
			return fmt.Errorf("pgstore: apply migration %d (%s): drop index %s: %w", m.version, m.name, name, err)
		}
	}
	if _, err := conn.Exec(ctx, "INSERT INTO schema_migrations (version, name) VALUES ($1, $2) ON CONFLICT (version) DO NOTHING", m.version, m.name); err != nil {
		return fmt.Errorf("pgstore: record migration %d: %w", m.version, err)
	}
	return nil
}

type indexStatus int

const (
	indexMissing indexStatus = iota
	indexInvalid
	indexValid
)

// indexState resolves name through search_path, as CREATE INDEX does.
func indexState(ctx context.Context, conn *pgx.Conn, name string) (indexStatus, error) {
	var valid *bool
	err := conn.QueryRow(ctx, `
SELECT i.indisvalid AND i.indisready
FROM pg_index i
WHERE i.indexrelid = to_regclass($1)`, pgx.Identifier{name}.Sanitize()).Scan(&valid)
	if errors.Is(err, pgx.ErrNoRows) {
		return indexMissing, nil
	}
	if err != nil {
		return indexMissing, fmt.Errorf("inspect index %s: %w", name, err)
	}
	if valid != nil && *valid {
		return indexValid, nil
	}
	return indexInvalid, nil
}

// ensureIndex builds an index with CREATE INDEX CONCURRENTLY. A failed or
// interrupted concurrent build leaves an invalid index that IF NOT EXISTS
// would accept, so an invalid index is dropped and built again.
func ensureIndex(ctx context.Context, conn *pgx.Conn, idx indexSpec) error {
	ident := pgx.Identifier{idx.name}.Sanitize()
	state, err := indexState(ctx, conn, idx.name)
	if err != nil {
		return err
	}
	switch state {
	case indexValid:
		return nil
	case indexInvalid:
		if _, err := conn.Exec(ctx, "DROP INDEX CONCURRENTLY IF EXISTS "+ident); err != nil {
			return fmt.Errorf("drop invalid index %s: %w", idx.name, err)
		}
	}
	if _, err := conn.Exec(ctx, "CREATE INDEX CONCURRENTLY IF NOT EXISTS "+ident+" "+idx.def); err != nil {
		return fmt.Errorf("build index %s: %w", idx.name, err)
	}
	state, err = indexState(ctx, conn, idx.name)
	if err != nil {
		return err
	}
	if state != indexValid {
		return fmt.Errorf("index %s is not valid after build", idx.name)
	}
	return nil
}

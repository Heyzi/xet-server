// Package pgstore provides a shared PostgreSQL metadata store for xetd and
// xet-proxyd so multiple replicas can run concurrently against the same CAS
// and Hub indexes without local snapshot files.
package pgstore

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const migrationAdvisoryLockID int64 = 0x5845545f4d494752 // "XET_MIGR"

// DB wraps a pgxpool.Pool shared by CASStore, HubStore, and ProxyStore.
type DB struct {
	pool *pgxpool.Pool
}

// Open connects to PostgreSQL using dsn, verifies connectivity, and runs
// idempotent schema migrations under a cluster-wide advisory lock.
// Set PGX_SIMPLE_PROTOCOL=1 when connecting through PgBouncer in transaction
// pooling mode without prepared statement support.
//
// Migrations (Open, Migrate) and CASStore.WithGCLock use session-level
// advisory locks, and WithGCLock opens its own connection with the same
// configuration. A transaction-pooling PgBouncer does not keep a server
// session for a client between transactions, so these locks are not held
// reliably through it. Point dsn at PostgreSQL directly or at a
// session-pooling endpoint for processes that migrate or run GC.
func Open(ctx context.Context, dsn string) (*DB, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("pgstore: parse dsn: %w", err)
	}
	if cfg.MaxConns == 0 {
		cfg.MaxConns = 16
	}
	if cfg.MaxConnLifetime == 0 {
		cfg.MaxConnLifetime = 30 * time.Minute
	}
	if cfg.MaxConnIdleTime == 0 {
		cfg.MaxConnIdleTime = 5 * time.Minute
	}
	if cfg.HealthCheckPeriod == 0 {
		cfg.HealthCheckPeriod = 30 * time.Second
	}
	switch strings.ToLower(strings.TrimSpace(os.Getenv("PGX_SIMPLE_PROTOCOL"))) {
	case "1", "true", "yes":
		cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	}

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("pgstore: connect: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("pgstore: ping: %w", err)
	}

	db := &DB{pool: pool}
	if err := db.Migrate(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return db, nil
}

// Pool exposes the underlying pgxpool.Pool for advanced callers and tests.
func (db *DB) Pool() *pgxpool.Pool {
	return db.pool
}

// Ping verifies database connectivity for readiness probes.
func (db *DB) Ping(ctx context.Context) error {
	return db.pool.Ping(ctx)
}

// Close closes all connections in the pool.
func (db *DB) Close() {
	if db != nil && db.pool != nil {
		db.pool.Close()
	}
}

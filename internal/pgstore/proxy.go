package pgstore

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// ProxyStore persists small cluster-shared runtime settings for xet-proxyd
// (such as the upstream CAS base URL discovered via xet-token relays).
type ProxyStore struct {
	db *DB
}

// NewProxyStore returns a ProxyStore backed by db.
func NewProxyStore(db *DB) *ProxyStore {
	return &ProxyStore{db: db}
}

// Get returns the value stored for key, or ok=false if absent.
func (s *ProxyStore) Get(ctx context.Context, key string) (string, bool, error) {
	var val string
	err := s.db.pool.QueryRow(ctx, "SELECT value FROM proxy_state WHERE key = $1", key).Scan(&val)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return val, true, nil
}

// Set upserts key to value.
func (s *ProxyStore) Set(ctx context.Context, key, value string) error {
	_, err := s.db.pool.Exec(ctx, `
INSERT INTO proxy_state (key, value, updated_at)
VALUES ($1, $2, now())
ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now() WHERE proxy_state.value IS DISTINCT FROM EXCLUDED.value`, key, value)
	return err
}

package pgstore

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/guilt/xet-server/internal/shardformat"
	"github.com/jackc/pgx/v5"
)

// Two version-1 layouts shipped during development. Detect the physical
// type before using either codec, even when version 2 was already recorded.
func upgradeReconstruction(ctx context.Context, tx pgx.Tx) error {
	var legacy bool
	if err := tx.QueryRow(ctx, `SELECT atttypid = 'jsonb'::regtype FROM pg_attribute
 WHERE attrelid='cas_file_recon'::regclass AND attname='entries'`).Scan(&legacy); err != nil || !legacy {
		return err
	}
	if _, err := tx.Exec(ctx, `
 ALTER TABLE cas_file_recon RENAME COLUMN entries TO legacy_entries;
 ALTER TABLE cas_file_recon ADD COLUMN entries bytea;
 CREATE TABLE cas_xorb_to_file (
 xorb_hash bytea NOT NULL CHECK(octet_length(xorb_hash)=32),
 file_hash bytea NOT NULL REFERENCES cas_file_recon(file_hash) ON DELETE CASCADE,
 PRIMARY KEY(xorb_hash,file_hash));
 ALTER TABLE cas_sha256_to_xet RENAME COLUMN sha256_hex TO sha256;
 ALTER TABLE cas_sha256_to_xet ALTER COLUMN sha256 TYPE bytea USING decode(sha256,'hex'),
 ADD CHECK(octet_length(sha256)=32);`); err != nil {
		return err
	}
	var after = []byte{}
	for {
		rows, err := tx.Query(ctx, `SELECT file_hash,legacy_entries FROM cas_file_recon
 WHERE file_hash > $1 ORDER BY file_hash LIMIT 256`, after)
		if err != nil {
			return err
		}
		batch := &pgx.Batch{}
		for rows.Next() {
			var hash, raw []byte
			if err := rows.Scan(&hash, &raw); err != nil {
				rows.Close()
				return err
			}
			var entries []shardformat.FileDataSequenceEntry
			if err := json.Unmarshal(raw, &entries); err != nil {
				rows.Close()
				return fmt.Errorf("decode legacy file %x: %w", hash, err)
			}
			batch.Queue("UPDATE cas_file_recon SET entries=$1 WHERE file_hash=$2", encodeFileReconEntries(entries), hash)
			if len(entries) > 0 {
				batch.Queue("INSERT INTO cas_xorb_to_file SELECT x, $2 FROM unnest($1::bytea[]) AS x", uniqueXorbKeys(entries), hash)
			}
			after = hash
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if batch.Len() == 0 {
			break
		}
		if err := tx.SendBatch(ctx, batch).Close(); err != nil {
			return err
		}
	}
	_, err := tx.Exec(ctx, `ALTER TABLE cas_file_recon DROP COLUMN legacy_entries, ALTER COLUMN entries SET NOT NULL`)
	return err
}

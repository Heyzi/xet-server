package pgstore

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/guilt/xet-server/internal/casserver"
	"github.com/guilt/xet-server/internal/eviction"
	"github.com/guilt/xet-server/internal/hubserver"
	"github.com/guilt/xet-server/internal/merklehash"
	"github.com/guilt/xet-server/internal/proxyhub"
	"github.com/guilt/xet-server/internal/shardformat"
)

// Each integration test owns its schema, including the migration history.
func isolatedDSN(t testing.TB) string {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	c, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	schema := fmt.Sprintf("xet_test_%d", time.Now().UnixNano())
	if _, err = c.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		defer c.Close(ctx)
		if _, err := c.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			t.Fatal(err)
		}
		q := u.Query()
		q.Set("search_path", schema)
		u.RawQuery = q.Encode()
		return u.String()
	}
	return dsn + " search_path=" + schema
}

// dsnWithParam adds one connection parameter to a URL or keyword/value DSN.
func dsnWithParam(t testing.TB, dsn, key, value string) string {
	t.Helper()
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			t.Fatal(err)
		}
		q := u.Query()
		q.Set(key, value)
		u.RawQuery = q.Encode()
		return u.String()
	}
	return dsn + " " + key + "=" + value
}

func TestUpgrade(t *testing.T) {
	for _, layout := range []string{"json1", "json2", "binary1"} {
		t.Run(layout, func(t *testing.T) {
			ctx := context.Background()
			dsn := isolatedDSN(t)
			conn, err := pgx.Connect(ctx, dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close(ctx)
			exec := func(sql string, args ...any) {
				t.Helper()
				if _, err := conn.Exec(ctx, sql, args...); err != nil {
					t.Fatal(err)
				}
			}
			exec(migrations[0].sql)
			exec(`CREATE TABLE schema_migrations(version int PRIMARY KEY,name text);
 INSERT INTO schema_migrations VALUES(1,'initial_schema')`)
			h := merklehash.ComputeDataHash([]byte("legacy"))
			x := merklehash.ComputeDataHash([]byte("xorb"))
			entries := []shardformat.FileDataSequenceEntry{{XorbHash: x, ChunkIndexEnd: 2, UnpackedSegmentBytes: 123}}
			if layout == "binary1" {
				exec("INSERT INTO cas_file_recon(file_hash,entries) VALUES($1,$2)", h[:], encodeFileReconEntries(entries))
				exec("INSERT INTO cas_xorb_to_file VALUES($1,$2)", x[:], h[:])
				exec("INSERT INTO cas_sha256_to_xet(sha256,xet_hash) VALUES(decode($1,'hex'),$2)", x.Hex(), h[:])
			} else {
				exec(`DROP TABLE cas_xorb_to_file;
 ALTER TABLE cas_file_recon ALTER COLUMN entries TYPE jsonb USING NULL::jsonb;
 CREATE INDEX legacy_gin ON cas_file_recon USING gin(entries jsonb_path_ops);
 ALTER TABLE cas_sha256_to_xet DROP CONSTRAINT cas_sha256_to_xet_sha256_check;
 ALTER TABLE cas_sha256_to_xet ALTER COLUMN sha256 TYPE text USING encode(sha256,'hex');
 ALTER TABLE cas_sha256_to_xet RENAME COLUMN sha256 TO sha256_hex`)
				if layout == "json2" {
					exec(migrations[1].sql)
					exec("INSERT INTO schema_migrations VALUES(2,'metadata_bounds')")
				}
				raw, err := json.Marshal(entries)
				if err != nil {
					t.Fatal(err)
				}
				exec("INSERT INTO cas_file_recon(file_hash,entries) VALUES($1,$2)", h[:], string(raw))
				exec("INSERT INTO cas_sha256_to_xet(sha256_hex,xet_hash) VALUES($1,$2)", x.Hex(), h[:])
			}
			db, err := Open(ctx, dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if err := db.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			cas := NewCASStore(db, nil)
			if got, ok, err := cas.GetFileRecon(ctx, h); err != nil || !ok || !reflect.DeepEqual(got, entries) {
				t.Fatalf("entries %v %v", got, err)
			}
			if got, ok, err := cas.GetSHA256ToXet(ctx, x.Hex()); err != nil || !ok || got != h {
				t.Fatalf("sha %v %v", got, err)
			}
			if got, err := cas.FileHashesReferencingXorb(ctx, x); err != nil || len(got) != 1 || got[0] != h {
				t.Fatalf("edges %v %v", got, err)
			}
		})
	}
}

func TestBulkMetadata(t *testing.T) {
	ctx := context.Background()
	db, err := Open(ctx, isolatedDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	hub := NewHubStore(db)
	cas := NewCASStore(db, nil)
	h := merklehash.ComputeDataHash([]byte("shared"))
	x := merklehash.ComputeDataHash([]byte("xorb"))
	if err := hub.CommitFiles(ctx, "model", "a", "main", "oid", []string{"a", "a"}, []string{"first", "last"}, []int64{1, 2}); err != nil {
		t.Fatal(err)
	}
	if sha, _, size, _, ok, err := hub.GetFile(ctx, "model", "a", "main", "a"); err != nil || !ok || sha != "last" || size != 2 {
		t.Fatal(sha, size, err)
	}
	files := make([]hubserver.FileRef, 2050)
	for i := range files {
		files[i] = hubserver.FileRef{Path: fmt.Sprintf("д_%%/%d", i), XetHash: h, Size: 5}
	}
	files[0].Path = "д_%0"
	files[1].Path = "д_%"
	var first string
	for i := range 2 {
		// Files of the known commit; a listing without a commit could
		// not add rows to it.
		if err := hub.MergeRevision(ctx, "model", "a", "main", "oid", files); err != nil {
			t.Fatal(err)
		}
		var version string
		if err := db.pool.QueryRow(ctx, "SELECT xmin::text FROM hub_files WHERE path=$1", files[0].Path).Scan(&version); err != nil {
			t.Fatal(err)
		}
		if i == 1 && version != first {
			t.Fatal("identical listing rewrote existing row")
		}
		first = version
	}
	if names, _, ok, err := hub.ListPaths(ctx, "model", "a", "main"); err != nil || !ok || len(names) != 2051 {
		t.Fatal(len(names), ok, err)
	}
	paths, _, ok, err := hub.ListFiles(ctx, "model", "a", "main", "д_%")
	if err != nil || !ok || len(paths) != 2049 {
		t.Fatal(len(paths), err)
	}
	if size, ok, err := hub.FileSize(ctx, h); err != nil || !ok || size != 5 {
		t.Fatal(size, err)
	}
	f := shardformat.FileEntry{Header: shardformat.FileDataSequenceHeader{FileHash: h}, MetadataExt: &shardformat.FileMetadataExt{SHA256: h}, Entries: []shardformat.FileDataSequenceEntry{{XorbHash: x}}}
	if _, err := cas.IndexShard(ctx, x, []byte("body"), []shardformat.FileEntry{f, f}, nil, time.Now()); err != nil {
		t.Fatal(err)
	}
	proxy := proxyhub.New("http://hub", "http://cas")
	proxy.Embedded.SetMetaStore(hub)
	proxy.RehydrateFileSizes()
	if size, ok := proxy.FileSize(h); !ok || size != 5 {
		t.Fatal(size, ok)
	}
	revs, err := hub.RevisionStats(ctx)
	if err != nil || len(revs) != 1 || revs[0].CachedFiles != 2050 || revs[0].CachedBytes != 5 || revs[0].FileCount != 2051 || revs[0].XetFileCount != 2050 || revs[0].TotalSize != 10252 {
		t.Fatal(revs, err)
	}
	empty := f
	empty.Entries = nil
	for _, batch := range [][]shardformat.FileEntry{{f, empty}, {f}, {empty}} {
		if _, err := cas.IndexShard(ctx, x, []byte("body"), batch, nil, time.Now()); err != nil {
			t.Fatal(err)
		}
		refs, err := cas.FileHashesReferencingXorb(ctx, x)
		if err != nil || len(refs) != len(batch[len(batch)-1].Entries) {
			t.Fatal(refs, err)
		}
	}
	for _, sql := range []string{
		"UPDATE cas_file_recon SET entries='bad'",
		"INSERT INTO cas_xorb_meta(xorb_hash,num_chunks,chunk_boundary_offsets,unpacked_chunk_offsets,raw_length) VALUES(sha256('bad'),1,'','',0)",
	} {
		if _, err := db.pool.Exec(ctx, sql); err == nil {
			t.Fatal("invalid binary data accepted", sql)
		}
	}
	if _, err := db.pool.Exec(ctx, `INSERT INTO cas_xorb_meta(xorb_hash,num_chunks,chunk_boundary_offsets,unpacked_chunk_offsets,raw_length,last_access)
 SELECT sha256(int4send(i)),0,'','',1,now()-interval '1 hour' FROM generate_series(1,2050)i`); err != nil {
		t.Fatal(err)
	}
	var key []byte
	if err := db.pool.QueryRow(ctx, "SELECT xorb_hash FROM cas_xorb_meta LIMIT 1").Scan(&key); err != nil {
		t.Fatal(err)
	}
	observed, err := merklehash.FromRawBytes(key)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := cas.ReconcileLengths(ctx, []merklehash.Hash{observed, x}, []int64{9, 12}); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if _, size, footer, found, err := cas.GetXorbMeta(ctx, observed); err != nil || !found || footer || size != 9 {
		t.Fatal(size, footer, found, err)
	}
	srv := casserver.New(nil)
	srv.SetMetaStore(cas)
	visits := 0
	if err := srv.WalkEvictionCandidates(ctx, func(c eviction.Candidate) bool { visits++; return false }); err != nil || visits != 1 {
		t.Fatal(visits, err)
	}
	seen := map[string]bool{}
	if err := srv.WalkEvictionCandidates(ctx, func(c eviction.Candidate) bool { seen[c.Key] = true; return true }); err != nil || len(seen) != 2050 {
		t.Fatal(len(seen), err)
	}
}

func TestConcurrentListings(t *testing.T) {
	ctx := context.Background()
	dsn := isolatedDSN(t)
	a, err := Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	rich := make([]hubserver.FileRef, 4097)
	sparse := make([]hubserver.FileRef, len(rich))
	for i := range rich {
		path := fmt.Sprintf("%05d", i)
		rich[i] = hubserver.FileRef{Path: path, XetHash: merklehash.ComputeDataHash([]byte(path)), Size: 42}
		sparse[len(rich)-1-i].Path = path
	}
	errs := make(chan error, 2)
	go func() { errs <- NewHubStore(a).MergeFiles(ctx, "model", "a", "main", rich) }()
	go func() { errs <- NewHubStore(b).MergeFiles(ctx, "model", "a", "main", sparse) }()
	for range 2 {
		if err := <-errs; err != nil {
			t.Error(err)
		}
	}
	var n int
	if err := a.pool.QueryRow(ctx, "SELECT count(*) FROM hub_files WHERE size=42 AND xet_hash IS NOT NULL").Scan(&n); err != nil || n != len(rich) {
		t.Fatal(n, err)
	}
}

// Run with -benchtime=1x on a disposable PostgreSQL instance.
func BenchmarkLargeTree(b *testing.B) {
	ctx := context.Background()
	db, err := Open(ctx, isolatedDSN(b))
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	hub := NewHubStore(db)
	files := make([]hubserver.FileRef, 250000)
	for i := range files {
		path := fmt.Sprintf("dir%d/%d", i%2500, i)
		hash := merklehash.ComputeDataHash([]byte(path))
		files[i] = hubserver.FileRef{Path: path, SHA256Hex: hash.Hex(), XetHash: hash, Size: int64(i + 1)}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rev := fmt.Sprint(i)
		if err := hub.MergeFiles(ctx, "dataset", "bench", rev, files); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	start := time.Now()
	if err := hub.MergeFiles(ctx, "dataset", "bench", "0", files); err != nil {
		b.Fatal(err)
	}
	b.ReportMetric(time.Since(start).Seconds(), "s/replay")
}

func TestInvalidUpgradeRollsBack(t *testing.T) {
	ctx := context.Background()
	dsn := isolatedDSN(t)
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, migrations[0].sql+`
 CREATE TABLE schema_migrations(version int PRIMARY KEY,name text);
 INSERT INTO schema_migrations VALUES(1,'initial_schema');
 INSERT INTO cas_file_recon(file_hash,entries) VALUES(sha256('file'),'bad');`); err != nil {
		t.Fatal(err)
	}
	if db, err := Open(ctx, dsn); err == nil {
		db.Close()
		t.Fatal("accepted malformed legacy sequence")
	}
	var version int
	if err := conn.QueryRow(ctx, "SELECT max(version) FROM schema_migrations").Scan(&version); err != nil || version != 1 {
		t.Fatal(version, err)
	}
	if _, err := conn.Exec(ctx, "UPDATE cas_file_recon SET entries=''"); err != nil {
		t.Fatal(err)
	}
	db, err := Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	db.Close()
}

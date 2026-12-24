package pgstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/guilt/xet-server/internal/casserver"
	"github.com/guilt/xet-server/internal/eviction"
	"github.com/guilt/xet-server/internal/hfclient"
	"github.com/guilt/xet-server/internal/hubserver"
	"github.com/guilt/xet-server/internal/merklehash"
	"github.com/guilt/xet-server/internal/proxyhub"
	"github.com/guilt/xet-server/internal/shardformat"
	"github.com/guilt/xet-server/internal/xorbformat"
)

func replicaPair(t *testing.T) (*DB, *DB) {
	t.Helper()
	dsn := isolatedDSN(t)
	open := func() *DB {
		db, err := Open(t.Context(), dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(db.Close)
		return db
	}
	return open(), open()
}

func TestRevisionRollbackAcrossBatches(t *testing.T) {
	a, b := replicaPair(t)
	writer, reader := NewHubStore(a), NewHubStore(b)
	ctx := t.Context()
	files := make([]hubserver.FileRef, fileBatchSize+1)
	for i := range files {
		files[i] = hubserver.FileRef{Path: fmt.Sprint(i), SHA256Hex: "new", Size: 2}
	}
	if err := writer.MergeRevision(ctx, "model", "a", "main", "old", []hubserver.FileRef{{Path: "0", SHA256Hex: "old", Size: 1}}); err != nil {
		t.Fatal(err)
	}
	// PostgreSQL rejects NUL in text, so the second batch fails in the database.
	files[fileBatchSize].Path = "bad\x00"
	if err := writer.MergeRevision(ctx, "model", "a", "main", "new", files); err == nil {
		t.Fatal("expected second batch to fail")
	}
	sha, _, size, oid, ok, err := reader.GetFile(ctx, "model", "a", "main", "0")
	if err != nil || !ok || sha != "old" || size != 1 || oid != "old" {
		t.Fatal(sha, size, oid, ok, err)
	}
	if paths, _, _, err := reader.ListPaths(ctx, "model", "a", "main"); err != nil || len(paths) != 1 {
		t.Fatal(len(paths), err)
	}
	files[fileBatchSize].Path = fmt.Sprint(fileBatchSize)
	if err := writer.MergeRevision(ctx, "model", "a", "main", "new", files); err != nil {
		t.Fatal(err)
	}
	sha, _, size, oid, ok, err = reader.GetFile(ctx, "model", "a", "main", "0")
	if err != nil || !ok || sha != "new" || size != 2 || oid != "new" {
		t.Fatal(sha, size, oid, ok, err)
	}
}

func TestOverlappingShardsReverseOrder(t *testing.T) {
	a, b := replicaPair(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	chunks := make([]shardformat.XorbChunkSequenceEntry, 4096)
	for i := range chunks {
		chunks[i].ChunkHash = merklehash.ComputeDataHash([]byte(fmt.Sprint(i)))
	}
	reversed := slices.Clone(chunks)
	slices.Reverse(reversed)
	start := make(chan struct{})
	done := make(chan error, 2)
	for i, db := range []*DB{a, b} {
		go func() {
			body := []byte{byte(i)}
			h := merklehash.ComputeDataHash(body)
			x := shardformat.XorbEntry{Header: shardformat.XorbChunkSequenceHeader{XorbHash: h}, Chunks: chunks}
			if i == 1 {
				x.Chunks = reversed
			}
			<-start
			_, err := NewCASStore(db, nil).IndexShard(ctx, h, body, nil, []shardformat.XorbEntry{x}, time.Now())
			done <- err
		}()
	}
	close(start)
	for range 2 {
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
	var shards, keys int
	if err := a.pool.QueryRow(ctx, "SELECT (SELECT count(*) FROM cas_shards),count(*) FROM cas_chunk_to_shard").Scan(&shards, &keys); err != nil || shards != 2 || keys != len(chunks) {
		t.Fatal(shards, keys, err)
	}
}

func TestSharedEvictionRechecksCandidate(t *testing.T) {
	a, b := replicaPair(t)
	ctx := t.Context()
	ca, cb := NewCASStore(a, nil), NewCASStore(b, nil)
	srv := casserver.New(nil)
	srv.SetMetaStore(ca)
	h := merklehash.ComputeDataHash([]byte("shared"))
	footer := xorbformat.FooterV1{}
	if err := ca.PutXorbMeta(ctx, h, footer, 1, time.Now().Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	page, err := ca.ListXorbCandidates(ctx, nil)
	if err != nil || len(page) != 1 {
		t.Fatal(page, err)
	}
	failure := errors.New("storage failed")
	if ok, err := srv.Evict(ctx, page[0], func() error { return failure }); ok || !errors.Is(err, failure) {
		t.Fatal(ok, err)
	}
	if _, _, _, found, err := cb.GetXorbMeta(ctx, h); err != nil || !found {
		t.Fatal(found, err)
	}
	if err := srv.WalkEvictionCandidates(ctx, func(c eviction.Candidate) bool {
		if err := cb.TouchXorbAccess(ctx, []merklehash.Hash{h}, time.Now()); err != nil {
			t.Fatal(err)
		}
		if ok, err := srv.Evict(ctx, c, func() error { t.Fatal("stale candidate deleted"); return nil }); err != nil || ok {
			t.Fatal(ok, err)
		}
		return false
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, _, found, err := cb.GetXorbMeta(ctx, h); err != nil || !found {
		t.Fatal(found, err)
	}
	if err := cb.PublishXorb(ctx, h, footer, 2, time.Now(), func() error { return failure }); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if _, size, _, found, err := ca.GetXorbMeta(ctx, h); err != nil || !found || size != 1 {
		t.Fatal(size, found, err)
	}
}

func TestSharedRouteRefresh(t *testing.T) {
	a, b := replicaPair(t)
	pa := NewProxyStore(a)
	srv := proxyhub.New("http://hub", "http://cas")
	srv.SetStateStore(NewProxyStore(b))
	for _, route := range []string{"https://first.example", "https://second.example"} {
		if err := pa.Set(t.Context(), "upstream_cas_url", route); err != nil {
			t.Fatal(err)
		}
		if got, ok := srv.UpstreamCASBaseURL(); !ok || got != route {
			t.Fatal(got, ok)
		}
	}
}

func TestDedupSharedXorb(t *testing.T) {
	a, b := replicaPair(t)
	ctx := t.Context()
	srv := casserver.New(nil)
	srv.SetMetaStore(NewCASStore(a, nil))
	hash := func(i int) merklehash.Hash { return merklehash.ComputeDataHash([]byte(fmt.Sprint(i))) }
	home, first, second := hash(0), hash(1), hash(2)
	entry := func(h merklehash.Hash) shardformat.XorbEntry {
		return shardformat.XorbEntry{Header: shardformat.XorbChunkSequenceHeader{XorbHash: h, NumEntries: 1, NumBytesInXorb: 1}, Chunks: []shardformat.XorbChunkSequenceEntry{{ChunkHash: h, UnpackedSegmentBytes: 1}}}
	}
	for _, xs := range [][]shardformat.XorbEntry{{entry(home)}, {entry(second), entry(first)}} {
		var body bytes.Buffer
		if _, err := shardformat.WriteShard(&body, nil, xs); err != nil {
			t.Fatal(err)
		}
		if err := srv.IngestShard(body.Bytes()); err != nil {
			t.Fatal(err)
		}
	}
	raw := encodeFileReconEntries([]shardformat.FileDataSequenceEntry{{XorbHash: home, UnpackedSegmentBytes: 1, ChunkIndexEnd: 1}})
	if _, err := b.pool.Exec(ctx, "INSERT INTO cas_file_recon(file_hash,entries) SELECT sha256(int4send(i)),$1 FROM generate_series(1,10000)i", raw); err != nil {
		t.Fatal(err)
	}
	if _, err := b.pool.Exec(ctx, "INSERT INTO cas_xorb_to_file SELECT $1,file_hash FROM cas_file_recon", home[:]); err != nil {
		t.Fatal(err)
	}
	if err := NewCASStore(b, nil).PutFileRecon(ctx, hash(3), []shardformat.FileDataSequenceEntry{{XorbHash: home}, {XorbHash: first}, {XorbHash: second}}); err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, httptest.NewRequest("GET", "/v1/chunks/default-merkledb/"+home.Hex(), nil))
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	shard, err := shardformat.ReadShard(bytes.NewReader(w.Body.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if len(shard.Xorbs) != 3 || shard.Xorbs[1].Header.XorbHash != first || shard.Xorbs[2].Header.XorbHash != second {
		t.Fatal(shard.Xorbs)
	}
}

func TestOnlyOneReplicaReleasesLock(t *testing.T) {
	a, b := replicaPair(t)
	ctx := t.Context()
	if conflict, _, _, _, _, err := NewHubStore(a).CreateLock(ctx, "model", "a", "id", "file", "owner", time.Now()); err != nil || conflict {
		t.Fatal(conflict, err)
	}
	results := make(chan error, 2)
	for _, db := range []*DB{a, b} {
		go func() { results <- NewHubStore(db).RemoveLock(ctx, "model", "a", "id") }()
	}
	first, second := <-results, <-results
	if first == nil {
		first, second = second, first
	}
	if !errors.Is(first, hubserver.ErrLockNotFound) || second != nil {
		t.Fatal(first, second)
	}
}

func TestCachedTokenDoesNotRevertRoute(t *testing.T) {
	a, b := replicaPair(t)
	ctx := t.Context()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(hfclient.XetToken{CasURL: "https://first.example", AccessToken: "test", Exp: time.Now().Add(time.Hour).Unix()})
	}))
	defer upstream.Close()
	proxy := proxyhub.New(upstream.URL, "http://cas")
	proxy.CacheTTL = time.Hour
	proxy.SetStateStore(NewProxyStore(a))
	fetch := func() {
		w := httptest.NewRecorder()
		proxy.ServeHTTP(w, httptest.NewRequest("GET", "/api/models/alice/test/xet-read-token/main", nil))
		if w.Code != 200 {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	fetch()
	other := NewProxyStore(b)
	if route, ok, err := other.Get(ctx, "upstream_cas_url"); err != nil || !ok || route != "https://first.example" {
		t.Fatal(route, ok, err)
	}
	if err := other.Set(ctx, "upstream_cas_url", "https://second.example"); err != nil {
		t.Fatal(err)
	}
	fetch()
	if got, ok := proxy.UpstreamCASBaseURL(); !ok || got != "https://second.example" {
		t.Fatal(got, ok)
	}
}

func TestUploadAndEvictionSerialize(t *testing.T) {
	a, b := replicaPair(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ca, cb := NewCASStore(a, nil), NewCASStore(b, nil)
	h := merklehash.ComputeDataHash([]byte("same-key"))
	if err := ca.PutXorbMeta(ctx, h, xorbformat.FooterV1{}, 1, time.Now().Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	page, err := ca.ListXorbCandidates(ctx, nil)
	if err != nil || len(page) != 1 {
		t.Fatal(page, err)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- cb.PublishXorb(ctx, h, xorbformat.FooterV1{}, 2, time.Now(), func() error {
			close(entered)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("upload stopped before storage: %v", err)
	}
	wait, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	defer stop()
	removed, err := ca.EvictXorb(wait, page[0], func() error { t.Error("removed during upload"); return nil })
	close(release)
	if removed || err != nil {
		t.Errorf("expected eviction skipped without error during upload, got removed=%v err=%v", removed, err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if removed, err = ca.EvictXorb(ctx, page[0], func() error { t.Error("removed after upload"); return nil }); err != nil || removed {
		t.Fatal(removed, err)
	}
	if _, size, _, found, err := ca.GetXorbMeta(ctx, h); err != nil || !found || size != 2 {
		t.Fatal(size, found, err)
	}
}

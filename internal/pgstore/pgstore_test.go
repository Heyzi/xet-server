package pgstore

import (
	"bytes"
	"context"
	"math"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/guilt/xet-server/internal/casserver"
	"github.com/guilt/xet-server/internal/hubserver"
	"github.com/guilt/xet-server/internal/merklehash"
	"github.com/guilt/xet-server/internal/proxyhub"
	"github.com/guilt/xet-server/internal/shardformat"
	"github.com/guilt/xet-server/internal/storage/fsstore"
	"github.com/guilt/xet-server/internal/xorbformat"
)

var (
	_ casserver.MetaStore = (*CASStore)(nil)
	_ hubserver.MetaStore = (*HubStore)(nil)
	_ proxyhub.StateStore = (*ProxyStore)(nil)
)

func TestUint32SliceCodec(t *testing.T) {
	cases := [][]uint32{
		nil,
		{},
		{0, 1, 65535, 1 << 20, math.MaxUint32},
	}
	for _, want := range cases {
		enc := encodeUint32Slice(want)
		got, err := decodeUint32Slice(enc)
		if err != nil {
			t.Fatalf("decodeUint32Slice(%v): %v", want, err)
		}
		if len(want) == 0 && len(got) == 0 {
			continue
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("round-trip mismatch: got %v, want %v", got, want)
		}
	}
	if _, err := decodeUint32Slice([]byte{1, 2, 3}); err == nil {
		t.Fatal("expected error for non-multiple-of-4 byte slice")
	}
}

func TestFileReconCodec(t *testing.T) {
	h1 := merklehash.ComputeDataHash([]byte("x1"))
	h2 := merklehash.ComputeDataHash([]byte("x2"))
	want := []shardformat.FileDataSequenceEntry{
		{XorbHash: h1, XorbFlags: 1, UnpackedSegmentBytes: 12345, ChunkIndexStart: 0, ChunkIndexEnd: 7},
		{XorbHash: h2, XorbFlags: math.MaxUint32, UnpackedSegmentBytes: math.MaxUint32, ChunkIndexStart: 3, ChunkIndexEnd: 99},
	}
	enc := encodeFileReconEntries(want)
	if len(enc) != len(want)*reconEntrySize {
		t.Fatalf("encoded length = %d, want %d", len(enc), len(want)*reconEntrySize)
	}
	got, err := decodeFileReconEntries(enc)
	if err != nil {
		t.Fatalf("decodeFileReconEntries: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("round-trip mismatch: got %+v, want %+v", got, want)
	}
	if _, err := decodeFileReconEntries([]byte{1, 2, 3}); err == nil {
		t.Fatal("expected error for corrupt file_recon bytes")
	}
}

func TestDecodeSHA256Hex(t *testing.T) {
	h := merklehash.ComputeDataHash([]byte("sha-test"))
	got, err := decodeSHA256Hex(h.Hex())
	if err != nil || len(got) != 32 {
		t.Fatalf("decodeSHA256Hex valid failed: len=%d err=%v", len(got), err)
	}
	if _, err := decodeSHA256Hex("abcd"); err == nil {
		t.Fatal("expected error for short sha256 hex")
	}
	if _, err := decodeSHA256Hex("not-hex"); err == nil {
		t.Fatal("expected error for invalid sha256 hex")
	}
}

func TestMultiReplicaPostgres(t *testing.T) {
	dsn := isolatedDSN(t)
	ctx := context.Background()

	// Concurrent startup migrations must be safe across replicas.
	var (
		dbA, dbB   *DB
		errA, errB error
		wg         sync.WaitGroup
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		dbA, errA = Open(ctx, dsn)
	}()
	go func() {
		defer wg.Done()
		dbB, errB = Open(ctx, dsn)
	}()
	wg.Wait()
	if errA != nil || errB != nil {
		t.Fatalf("concurrent Open failed: errA=%v errB=%v", errA, errB)
	}
	defer dbA.Close()
	defer dbB.Close()

	casA := NewCASStore(dbA, nil)
	casB := NewCASStore(dbB, nil)
	hubA := NewHubStore(dbA)
	hubB := NewHubStore(dbB)
	proxyA := NewProxyStore(dbA)
	proxyB := NewProxyStore(dbB)

	xorbHash := merklehash.ComputeDataHash([]byte("xorb-1"))
	fileHash := merklehash.ComputeDataHash([]byte("file-1"))
	shardBody := []byte("raw-shard-body")
	shardHash := merklehash.ComputeDataHash(shardBody)
	chunkHash := merklehash.ComputeDataHash([]byte("chunk-1"))
	now := time.Now().UTC().Truncate(time.Microsecond)

	footer := xorbformat.FooterV1{
		XorbHash:             xorbHash,
		NumChunks:            2,
		ChunkBoundaryOffsets: []uint32{100, 250},
		UnpackedChunkOffsets: []uint32{200, 512},
	}
	if err := casA.PutXorbMeta(ctx, xorbHash, footer, 250, now); err != nil {
		t.Fatalf("PutXorbMeta: %v", err)
	}
	gotFooter, gotLen, hasFooter, found, err := casB.GetXorbMeta(ctx, xorbHash)
	if err != nil || !found || !hasFooter || gotLen != 250 || gotFooter.NumChunks != 2 {
		t.Fatalf("replica B GetXorbMeta mismatch: footer=%+v len=%d hasFooter=%v found=%v err=%v", gotFooter, gotLen, hasFooter, found, err)
	}
	if !reflect.DeepEqual(gotFooter.ChunkBoundaryOffsets, footer.ChunkBoundaryOffsets) {
		t.Fatalf("boundary offsets mismatch: got %v want %v", gotFooter.ChunkBoundaryOffsets, footer.ChunkBoundaryOffsets)
	}

	entries := []shardformat.FileDataSequenceEntry{{
		XorbHash:             xorbHash,
		UnpackedSegmentBytes: 512,
		ChunkIndexStart:      0,
		ChunkIndexEnd:        2,
	}}
	files := []shardformat.FileEntry{{
		Header:      shardformat.FileDataSequenceHeader{FileHash: fileHash},
		Entries:     entries,
		MetadataExt: &shardformat.FileMetadataExt{SHA256: fileHash},
	}}
	xorbs := []shardformat.XorbEntry{{
		Header: shardformat.XorbChunkSequenceHeader{XorbHash: xorbHash},
		Chunks: []shardformat.XorbChunkSequenceEntry{{ChunkHash: chunkHash, UnpackedSegmentBytes: 200}},
	}}
	body := shardBody
	added, err := casA.IndexShard(ctx, shardHash, body, files, xorbs, now)
	if err != nil || added != 1 {
		t.Fatalf("IndexShard: added=%d err=%v", added, err)
	}

	gotRecon, found, err := casB.GetFileRecon(ctx, fileHash)
	if err != nil || !found || len(gotRecon) != 1 || gotRecon[0].XorbHash != xorbHash {
		t.Fatalf("replica B GetFileRecon: %+v found=%v err=%v", gotRecon, found, err)
	}
	refs, err := casB.FileHashesReferencingXorb(ctx, xorbHash)
	if err != nil || len(refs) != 1 || refs[0] != fileHash {
		t.Fatalf("replica B FileHashesReferencingXorb: %v err=%v", refs, err)
	}
	gotSH, gotBody, found, err := casB.GetShardByChunk(ctx, chunkHash)
	if err != nil || !found || gotSH != shardHash || !bytes.Equal(gotBody, body) {
		t.Fatalf("replica B GetShardByChunk: hash=%s found=%v err=%v", gotSH.Hex(), found, err)
	}
	gotXet, found, err := casB.GetSHA256ToXet(ctx, fileHash.Hex())
	if err != nil || !found || gotXet != fileHash {
		t.Fatalf("replica B GetSHA256ToXet: hash=%s found=%v err=%v", gotXet.Hex(), found, err)
	}
	count, totalBytes, err := casB.XorbStorageStats(ctx)
	if err != nil || count != 1 || totalBytes != 250 {
		t.Fatalf("replica B XorbStorageStats: count=%d bytes=%d err=%v", count, totalBytes, err)
	}

	// GC advisory lock rejects concurrent run from replica B.
	err = casA.WithGCLock(ctx, func() error {
		if innerErr := casB.WithGCLock(ctx, func() error { return nil }); innerErr == nil {
			t.Fatal("expected replica B WithGCLock to fail while replica A holds lock")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("replica A WithGCLock: %v", err)
	}

	// Hub multi-replica commit + MergeFile preservation.
	if err := hubA.CommitFiles(ctx, "model", "org/demo", "main", "deadbeef", []string{"model.bin"}, []string{"abc123"}, []int64{42}); err != nil {
		t.Fatalf("CommitFiles: %v", err)
	}
	if err := hubA.MergeFile(ctx, "model", "org/demo", "main", "model.bin", "abc123", 42, fileHash); err != nil {
		t.Fatalf("MergeFile (rich): %v", err)
	}
	// Sparser update from replica B must not clobber existing xet_hash/size/sha256.
	if err := hubB.MergeFile(ctx, "model", "org/demo", "main", "model.bin", "", 0, merklehash.Hash{}); err != nil {
		t.Fatalf("MergeFile (sparse): %v", err)
	}
	sha, xh, sz, oid, found, err := hubB.GetFile(ctx, "model", "org/demo", "main", "model.bin")
	if err != nil || !found || oid != "deadbeef" || sha != "abc123" || xh != fileHash || sz != 42 {
		t.Fatalf("replica B GetFile mismatch: sha=%q xh=%s sz=%d found=%v err=%v", sha, xh.Hex(), sz, found, err)
	}

	// Atomic LFS locks across replicas.
	conflict, _, _, _, _, err := hubA.CreateLock(ctx, "model", "org/demo", "lock-1", "weights.bin", "alice", now)
	if err != nil || conflict {
		t.Fatalf("replica A CreateLock: conflict=%v err=%v", conflict, err)
	}
	conflict, exID, _, exOwner, _, err := hubB.CreateLock(ctx, "model", "org/demo", "lock-2", "weights.bin", "bob", now)
	if err != nil || !conflict || exID != "lock-1" || exOwner != "alice" {
		t.Fatalf("replica B CreateLock expected conflict with alice/lock-1: conflict=%v id=%q owner=%q err=%v", conflict, exID, exOwner, err)
	}
	if err := hubA.RemoveLock(ctx, "model", "org/demo", "lock-1"); err != nil {
		t.Fatalf("RemoveLock: %v", err)
	}

	// Shared proxy runtime state.
	if err := proxyA.Set(ctx, "upstream_cas_url", "https://cas.example"); err != nil {
		t.Fatalf("proxyA.Set: %v", err)
	}
	val, ok, err := proxyB.Get(ctx, "upstream_cas_url")
	if err != nil || !ok || val != "https://cas.example" {
		t.Fatalf("proxyB.Get: val=%q ok=%v err=%v", val, ok, err)
	}

	// Verify server-level multi-replica wiring end-to-end.
	srvA := casserver.New(nil)
	srvB := casserver.New(nil)
	srvA.SetMetaStore(casA)
	srvB.SetMetaStore(casB)
	if !srvB.HasFileRecon(fileHash) {
		t.Fatal("srvB should see fileRecon written via Postgres")
	}
	if !srvB.HasXorbFooter(xorbHash) {
		t.Fatal("srvB should see xorb footer written via Postgres")
	}

	hSrvA := hubserver.New("http://cas", srvA)
	hSrvB := hubserver.New("http://cas", srvB)
	hSrvA.SetMetaStore(hubA)
	hSrvB.SetMetaStore(hubB)
	if !hSrvB.HasResolvableFile("model", "org/demo", "main", "model.bin") {
		t.Fatal("hSrvB should see resolvable file written via Postgres")
	}

	store, err := fsstore.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	starting := casserver.New(store)
	starting.SetMetaStore(casB)
	starting.ReconcileXorbLengths(ctx)
	if !srvA.HasXorbFooter(xorbHash) || !srvA.HasFileRecon(fileHash) {
		t.Fatal("empty local scan removed shared data")
	}
	// A listing without a commit must not replace metadata of a known commit.
	if err := hubA.MergeFile(ctx, "model", "org/demo", "main", "model.bin", "new", 0, merklehash.Hash{}); err != nil {
		t.Fatal(err)
	}
	if sha, _, _, _, _, err := hubB.GetFile(ctx, "model", "org/demo", "main", "model.bin"); err != nil || sha != "abc123" {
		t.Fatalf("unversioned listing replaced committed file: sha=%s err=%v", sha, err)
	}
	// A new commit replaces it.
	if err := hubA.MergeRevision(ctx, "model", "org/demo", "main", "cafef00d", []hubserver.FileRef{{Path: "model.bin", SHA256Hex: "new"}}); err != nil {
		t.Fatal(err)
	}
	sha, xh, sz, _, found, err = hubB.GetFile(ctx, "model", "org/demo", "main", "model.bin")
	if err != nil || !found || sha != "new" || !xh.IsZero() || sz != 0 {
		t.Fatalf("replacement: sha=%s xet=%v size=%d found=%v err=%v", sha, xh, sz, found, err)
	}
	if err := hubA.MergeFile(ctx, "model", "org/demo", "main", "model.bin", "invalid", -1, fileHash); err == nil {
		t.Fatal("accepted negative size")
	}
	footer.NumChunks++
	if err := casA.PutXorbMeta(ctx, xorbHash, footer, 250, now); err == nil {
		t.Fatal("accepted inconsistent offsets")
	}
	if err := casA.PutXorbMeta(ctx, xorbHash, xorbformat.FooterV1{}, 250, now); err != nil {
		t.Fatal(err)
	}
}

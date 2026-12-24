package casserver

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/guilt/xet-server/internal/merklehash"
	"github.com/guilt/xet-server/internal/xorbformat"
)

func TestSnapshot_LegacyJSONV2MigratesToCompactBinaryV3(t *testing.T) {
	var xorbHash, chunkHash merklehash.Hash
	xorbHash[0] = 0xAA
	chunkHash[0] = 0xBB

	legacy := `{
		"version": 2,
		"file_recon": {},
		"xorb_footers": {
			"` + xorbHash.Hex() + `": {
				"XorbHash": "` + xorbHash.Hex() + `",
				"ChunkHashes": ["` + chunkHash.Hex() + `"],
				"ChunkBoundaryOffsets": [100, 250],
				"UnpackedChunkOffsets": [200, 500],
				"NumChunks": 2
			}
		},
		"xorb_raw_length": {"` + xorbHash.Hex() + `": 250},
		"xorb_last_access": {"` + xorbHash.Hex() + `": "2026-12-24T15:00:00Z"},
		"sha256_to_xet": {},
		"chunk_hash_to_shard": {},
		"shard_bodies": {}
	}`

	dir := t.TempDir()
	legacyPath := filepath.Join(dir, "legacy.json")
	if err := os.WriteFile(legacyPath, []byte(legacy), 0600); err != nil {
		t.Fatal(err)
	}

	s1 := New(nil)
	if err := s1.LoadSnapshot(legacyPath); err != nil {
		t.Fatalf("LoadSnapshot(legacy): %v", err)
	}
	ft, ok := s1.xorbFooters[xorbHash]
	if !ok {
		t.Fatalf("missing restored footer")
	}
	if len(ft.ChunkHashes) != 0 {
		t.Fatalf("expected ChunkHashes stripped on load, got %d", len(ft.ChunkHashes))
	}
	if ft.NumChunks != 2 || len(ft.ChunkBoundaryOffsets) != 2 || ft.ChunkBoundaryOffsets[1] != 250 {
		t.Fatalf("unexpected footer offsets: %+v", ft)
	}

	binPath := filepath.Join(dir, "compact.bin.gz")
	if err := s1.Snapshot(binPath); err != nil {
		t.Fatalf("Snapshot(bin): %v", err)
	}

	s2 := New(nil)
	if err := s2.LoadSnapshot(binPath); err != nil {
		t.Fatalf("LoadSnapshot(bin): %v", err)
	}
	ft2, ok := s2.xorbFooters[xorbHash]
	if !ok {
		t.Fatalf("missing footer after binary round-trip")
	}
	if ft2.NumChunks != 2 || ft2.ChunkBoundaryOffsets[0] != 100 || ft2.ChunkBoundaryOffsets[1] != 250 ||
		ft2.UnpackedChunkOffsets[0] != 200 || ft2.UnpackedChunkOffsets[1] != 500 {
		t.Fatalf("round-tripped footer mismatch: %+v", ft2)
	}
	if s2.xorbRawLength[xorbHash] != 250 {
		t.Fatalf("xorbRawLength = %d, want 250", s2.xorbRawLength[xorbHash])
	}
	if s2.xorbLastAccess[xorbHash].IsZero() {
		t.Fatalf("xorbLastAccess lost during binary round-trip")
	}
}

func TestCompactFooter_DropsChunkHashes(t *testing.T) {
	var h merklehash.Hash
	h[0] = 1
	in := xorbformat.FooterV1{
		XorbHash:             h,
		ChunkHashes:          []merklehash.Hash{h, h},
		ChunkBoundaryOffsets: []uint32{10, 20},
		UnpackedChunkOffsets: []uint32{100, 200},
		NumChunks:            2,
	}
	out := compactFooter(in)
	if out.ChunkHashes != nil {
		t.Fatalf("ChunkHashes not cleared")
	}
	if out.NumChunks != 2 || out.XorbHash != h || len(out.ChunkBoundaryOffsets) != 2 {
		t.Fatalf("unexpected compactFooter output: %+v", out)
	}
}

func TestSnapshot_BinaryShardDedupRoundTrip(t *testing.T) {
	var chunkHash, shardHash merklehash.Hash
	chunkHash[0] = 0x01
	shardHash[0] = 0x02
	rawBody := []byte("raw-shard-payload-bytes")

	s1 := New(nil)
	s1.chunkHashToShard[chunkHash] = shardHash
	s1.shardBodies[shardHash] = rawBody

	path := filepath.Join(t.TempDir(), "dedup.bin.gz")
	if err := s1.Snapshot(path); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	s2 := New(nil)
	if err := s2.LoadSnapshot(path); err != nil {
		t.Fatalf("LoadSnapshot: %v", err)
	}
	if got := s2.chunkHashToShard[chunkHash]; got != shardHash {
		t.Fatalf("chunkHashToShard = %s, want %s", got.Hex(), shardHash.Hex())
	}
	if string(s2.shardBodies[shardHash]) != string(rawBody) {
		t.Fatalf("shardBodies = %q, want %q", s2.shardBodies[shardHash], rawBody)
	}
}

func TestSnapshot_RealBench(t *testing.T) {
	src := os.Getenv("XET_BENCH_SNAPSHOT")
	if src == "" {
		t.Skip("set XET_BENCH_SNAPSHOT to benchmark a real snapshot file")
	}
	dst := filepath.Join(t.TempDir(), "cas.bin.gz")
	fiSrc, err := os.Stat(src)
	if err != nil {
		t.Fatal(err)
	}
	s1 := New(nil)
	t0 := time.Now()
	if err := s1.LoadSnapshot(src); err != nil {
		t.Fatal(err)
	}
	loadLegacy := time.Since(t0)

	t1 := time.Now()
	if err := s1.Snapshot(dst); err != nil {
		t.Fatal(err)
	}
	saveBin := time.Since(t1)
	fiDst, err := os.Stat(dst)
	if err != nil {
		t.Fatal(err)
	}

	s2 := New(nil)
	t2 := time.Now()
	if err := s2.LoadSnapshot(dst); err != nil {
		t.Fatal(err)
	}
	loadBin := time.Since(t2)

	cnt1, raw1 := s1.XorbStorageStats()
	cnt2, raw2 := s2.XorbStorageStats()
	if cnt1 != cnt2 || raw1 != raw2 || len(s1.xorbFooters) != len(s2.xorbFooters) || len(s1.fileRecon) != len(s2.fileRecon) {
		t.Fatalf("round-trip mismatch: xorbs %d/%d raw %d/%d footers %d/%d recon %d/%d",
			cnt1, cnt2, raw1, raw2, len(s1.xorbFooters), len(s2.xorbFooters), len(s1.fileRecon), len(s2.fileRecon))
	}
	t.Logf("Legacy JSON v2: %.2f MiB (load %v)", float64(fiSrc.Size())/1024/1024, loadLegacy.Round(time.Millisecond))
	t.Logf("Binary gzip v3: %.2f MiB (save %v, load %v) — %.1fx smaller",
		float64(fiDst.Size())/1024/1024, saveBin.Round(time.Millisecond), loadBin.Round(time.Millisecond),
		float64(fiSrc.Size())/float64(fiDst.Size()))
}

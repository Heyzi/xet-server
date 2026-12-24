package casserver

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/guilt/xet-server/internal/eviction"
	"github.com/guilt/xet-server/internal/merklehash"
	"github.com/guilt/xet-server/internal/shardformat"
	"github.com/guilt/xet-server/internal/xorbformat"
)

type ctxKey struct{}

type ctxCaptureMeta struct {
	fileHash merklehash.Hash
	xorbHash merklehash.Hash
	reconCtx context.Context
	xorbCtx  context.Context
	touchCtx context.Context
}

func (m *ctxCaptureMeta) GetFileRecon(ctx context.Context, _ merklehash.Hash) ([]shardformat.FileDataSequenceEntry, bool, error) {
	m.reconCtx = ctx
	return []shardformat.FileDataSequenceEntry{{
		XorbHash:             m.xorbHash,
		UnpackedSegmentBytes: 10,
		ChunkIndexStart:      0,
		ChunkIndexEnd:        1,
	}}, true, nil
}
func (m *ctxCaptureMeta) PutFileRecon(context.Context, merklehash.Hash, []shardformat.FileDataSequenceEntry) error {
	return nil
}
func (m *ctxCaptureMeta) DeleteFileRecon(context.Context, merklehash.Hash) error { return nil }
func (m *ctxCaptureMeta) CachedFileRecon(context.Context, []merklehash.Hash) (map[merklehash.Hash]bool, error) {
	return nil, nil
}
func (m *ctxCaptureMeta) RelatedXorbs(context.Context, merklehash.Hash, int) ([]merklehash.Hash, error) {
	return nil, nil
}
func (m *ctxCaptureMeta) WalkShards(context.Context, []merklehash.Hash, merklehash.Hash, func(merklehash.Hash, []byte) bool) error {
	return nil
}
func (m *ctxCaptureMeta) GetXorbMeta(ctx context.Context, _ merklehash.Hash) (xorbformat.FooterV1, int64, bool, bool, error) {
	m.xorbCtx = ctx
	return xorbformat.FooterV1{
		XorbHash:             m.xorbHash,
		NumChunks:            1,
		ChunkBoundaryOffsets: []uint32{10},
		UnpackedChunkOffsets: []uint32{10},
	}, 10, true, true, nil
}
func (m *ctxCaptureMeta) PublishXorb(context.Context, merklehash.Hash, xorbformat.FooterV1, int64, time.Time, func() error) error {
	return nil
}
func (m *ctxCaptureMeta) EvictXorb(context.Context, eviction.Candidate, func() error) (bool, error) {
	return false, nil
}
func (m *ctxCaptureMeta) TouchXorbAccess(ctx context.Context, _ []merklehash.Hash, _ time.Time) error {
	m.touchCtx = ctx
	return nil
}
func (m *ctxCaptureMeta) DeleteXorbMeta(context.Context, merklehash.Hash) error { return nil }
func (m *ctxCaptureMeta) ReconcileLengths(context.Context, []merklehash.Hash, []int64) (int64, error) {
	return 0, nil
}
func (m *ctxCaptureMeta) ListXorbCandidates(context.Context, *eviction.Candidate) ([]eviction.Candidate, error) {
	return nil, nil
}
func (m *ctxCaptureMeta) XorbStorageStats(context.Context) (int, int64, error) { return 0, 0, nil }
func (m *ctxCaptureMeta) GetSHA256ToXet(context.Context, string) (merklehash.Hash, bool, error) {
	return merklehash.Hash{}, false, nil
}
func (m *ctxCaptureMeta) PutSHA256ToXet(context.Context, string, merklehash.Hash) error { return nil }
func (m *ctxCaptureMeta) IndexShard(context.Context, merklehash.Hash, []byte, []shardformat.FileEntry, []shardformat.XorbEntry, time.Time) (int, error) {
	return 0, nil
}
func (m *ctxCaptureMeta) GetShardByChunk(context.Context, merklehash.Hash) (merklehash.Hash, []byte, bool, error) {
	return merklehash.Hash{}, nil, false, nil
}
func (m *ctxCaptureMeta) WithGCLock(context.Context, func() error) error { return nil }

type missingChunkMeta struct {
	ctxCaptureMeta
	shardHash merklehash.Hash
	shardBody []byte
}

func (m *missingChunkMeta) GetShardByChunk(context.Context, merklehash.Hash) (merklehash.Hash, []byte, bool, error) {
	return m.shardHash, m.shardBody, true, nil
}

func TestDedupAnswerReturnsNotFoundWhenChunkMissingFromShard(t *testing.T) {
	otherXorb := merklehash.ComputeDataHash([]byte("other-xorb"))
	otherChunk := merklehash.ComputeDataHash([]byte("other-chunk"))
	requestedChunk := merklehash.ComputeDataHash([]byte("requested-chunk"))
	var buf bytes.Buffer
	if _, err := shardformat.WriteKeyedShardExpiring(&buf, []shardformat.XorbEntry{{
		Header: shardformat.XorbChunkSequenceHeader{XorbHash: otherXorb},
		Chunks: []shardformat.XorbChunkSequenceEntry{{ChunkHash: otherChunk}},
	}}, [32]byte{1}, dedupAnswerExpiry()); err != nil {
		t.Fatal(err)
	}
	body := buf.Bytes()
	meta := &missingChunkMeta{
		shardHash: merklehash.ComputeDataHash(body),
		shardBody: body,
	}
	srv := New(nil)
	srv.SetMetaStore(meta)

	ans, known, err := srv.dedupAnswerContext(t.Context(), requestedChunk)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if known || ans != nil {
		t.Fatalf("expected (nil, false) when chunk missing from shard, got len=%d known=%v", len(ans), known)
	}
}

func TestReconstructionPropagatesRequestContext(t *testing.T) {
	for _, path := range []string{"/v1/reconstructions/", "/v2/reconstructions/"} {
		t.Run(path, func(t *testing.T) {
			fh := merklehash.ComputeDataHash([]byte("file"))
			xh := merklehash.ComputeDataHash([]byte("xorb"))
			meta := &ctxCaptureMeta{fileHash: fh, xorbHash: xh}
			srv := New(nil)
			srv.SetMetaStore(meta)

			reqCtx := context.WithValue(t.Context(), ctxKey{}, "req-id")
			req := httptest.NewRequest(http.MethodGet, path+fh.Hex(), nil).WithContext(reqCtx)
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, req)
			if w.Code != http.StatusOK {
				t.Fatalf("status = %d, body = %s", w.Code, w.Body.String())
			}
			for name, got := range map[string]context.Context{
				"GetFileRecon":    meta.reconCtx,
				"GetXorbMeta":     meta.xorbCtx,
				"TouchXorbAccess": meta.touchCtx,
			} {
				if got == nil || got.Value(ctxKey{}) != "req-id" {
					t.Errorf("%s did not receive request context", name)
				}
			}
		})
	}
}

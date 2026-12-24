package casserver

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/guilt/xet-server/internal/eviction"
	"github.com/guilt/xet-server/internal/merklehash"
	"github.com/guilt/xet-server/internal/shardformat"
	"github.com/guilt/xet-server/internal/xorbformat"
)

// ErrShardCorrupt is returned by a MetaStore when a stored shard body does
// not match its recorded size or content hash.
var ErrShardCorrupt = errors.New("shard object corrupt or hash mismatch")

// DedupDegradation counts dedup answers served with only the home xorb
// because related shards could not be read.
type DedupDegradation struct {
	Total   uint64 // all read failures
	Corrupt uint64 // the subset caused by ErrShardCorrupt
}

// DedupDegradation returns counters since process start.
func (s *Server) DedupDegradation() DedupDegradation {
	return DedupDegradation{Total: s.dedupDegraded.Load(), Corrupt: s.dedupCorrupt.Load()}
}

// MetaStore is the optional shared metadata backend (e.g. pgstore.CASStore)
// that lets multiple CAS replicas share all reconstruction, xorb, SHA-256, and
// chunk-dedup indexes without local snapshot files.
type MetaStore interface {
	GetFileRecon(ctx context.Context, fileHash merklehash.Hash) ([]shardformat.FileDataSequenceEntry, bool, error)
	PutFileRecon(ctx context.Context, fileHash merklehash.Hash, entries []shardformat.FileDataSequenceEntry) error
	DeleteFileRecon(ctx context.Context, fileHash merklehash.Hash) error
	CachedFileRecon(ctx context.Context, hashes []merklehash.Hash) (map[merklehash.Hash]bool, error)
	RelatedXorbs(ctx context.Context, home merklehash.Hash, limit int) ([]merklehash.Hash, error)
	WalkShards(ctx context.Context, hashes []merklehash.Hash, skip merklehash.Hash, visit func(merklehash.Hash, []byte) bool) error

	GetXorbMeta(ctx context.Context, xorbHash merklehash.Hash) (footer xorbformat.FooterV1, rawLength int64, hasFooter bool, found bool, err error)
	PublishXorb(ctx context.Context, xorbHash merklehash.Hash, footer xorbformat.FooterV1, rawLength int64, lastAccess time.Time, put func() error) error
	EvictXorb(ctx context.Context, c eviction.Candidate, remove func() error) (bool, error)
	TouchXorbAccess(ctx context.Context, hashes []merklehash.Hash, at time.Time) error
	DeleteXorbMeta(ctx context.Context, xorbHash merklehash.Hash) error
	ReconcileLengths(ctx context.Context, hashes []merklehash.Hash, sizes []int64) (int64, error)
	ListXorbCandidates(ctx context.Context, after *eviction.Candidate) ([]eviction.Candidate, error)
	XorbStorageStats(ctx context.Context) (count int, rawBytes int64, err error)

	GetSHA256ToXet(ctx context.Context, sha256Hex string) (merklehash.Hash, bool, error)
	PutSHA256ToXet(ctx context.Context, sha256Hex string, xetHash merklehash.Hash) error

	IndexShard(ctx context.Context, shardHash merklehash.Hash, body []byte, files []shardformat.FileEntry, xorbs []shardformat.XorbEntry, now time.Time) (int, error)
	GetShardByChunk(ctx context.Context, chunkHash merklehash.Hash) (shardHash merklehash.Hash, body []byte, found bool, err error)

	WithGCLock(ctx context.Context, fn func() error) error
}

// SetMetaStore configures an external shared metadata store (such as
// PostgreSQL). Must be called before serving traffic.
func (s *Server) SetMetaStore(m MetaStore) {
	s.meta = m
}

// HasMetaStore reports whether an external shared metadata store is active.
func (s *Server) HasMetaStore() bool {
	return s.meta != nil
}

// xorbTouchThrottle bounds how frequently GET /v1/xorbs issues a
// last_access UPDATE to the shared MetaStore for the same xorb.
const xorbTouchThrottle = 30 * time.Second

func (s *Server) shouldTouchXorbDB(hash merklehash.Hash, now time.Time) bool {
	s.xorbMu.Lock()
	defer s.xorbMu.Unlock()
	if prev, ok := s.xorbLastAccess[hash]; ok && now.Sub(prev) < xorbTouchThrottle {
		return false
	}
	if len(s.xorbLastAccess) >= 65536 {
		clear(s.xorbLastAccess)
	}
	s.xorbLastAccess[hash] = now
	return true
}

// WalkEvictionCandidates stops as soon as the sweeper meets its budget.
func (s *Server) WalkEvictionCandidates(ctx context.Context, visit func(eviction.Candidate) bool) error {
	if s.meta == nil {
		return eviction.WalkSorted(s.EvictionCandidates(), visit)
	}
	return s.walkXorbs(ctx, func(c eviction.Candidate) bool {
		h, err := merklehash.FromHex(c.Key)
		if err != nil {
			return true
		}
		s.xorbMu.RLock()
		busy := s.xorbInFlight[h] > 0
		s.xorbMu.RUnlock()
		return busy || visit(c)
	})
}

func (s *Server) walkXorbs(ctx context.Context, visit func(eviction.Candidate) bool) error {
	var after *eviction.Candidate
	for {
		page, err := s.meta.ListXorbCandidates(ctx, after)
		if err != nil || len(page) == 0 {
			return err
		}
		after = &page[len(page)-1]
		for _, c := range page {
			if !visit(c) {
				return nil
			}
		}
	}
}

// WithSweep covers both the budget measurement and all candidate pages.
func (s *Server) WithSweep(ctx context.Context, fn func() error) error {
	if s.meta == nil {
		return fn()
	}
	return s.meta.WithGCLock(ctx, fn)
}

func (s *Server) Evict(ctx context.Context, c eviction.Candidate, remove func() error) (bool, error) {
	h, err := merklehash.FromHex(c.Key)
	if err != nil {
		return false, err
	}
	s.xorbMu.RLock()
	busy := s.xorbInFlight[h] > 0 || (s.meta == nil && s.xorbLastAccess[h].After(c.LastAccess))
	s.xorbMu.RUnlock()
	if busy {
		return false, nil
	}
	if s.meta != nil {
		return s.meta.EvictXorb(ctx, c, remove)
	}
	if err := remove(); err != nil {
		return false, err
	}
	s.ForgetKey(c.Key)
	return true, nil
}

// beginXorbReadLocked uses one timer per active server, regardless of
// the number of readers. No pool connection is held while streaming.
func (s *Server) beginXorbReadLocked(hash merklehash.Hash) {
	s.xorbInFlight[hash]++
	if s.meta != nil && !s.xorbRefreshPending {
		s.xorbRefreshPending = true
		time.AfterFunc(20*time.Second, s.refreshReads)
	}
}

func (s *Server) refreshReads() {
	s.xorbMu.Lock()
	if len(s.xorbInFlight) == 0 {
		s.xorbRefreshPending = false
		s.xorbMu.Unlock()
		return
	}
	hashes := make([]merklehash.Hash, 0, len(s.xorbInFlight))
	for h := range s.xorbInFlight {
		hashes = append(hashes, h)
	}
	s.xorbMu.Unlock()
	defer time.AfterFunc(20*time.Second, s.refreshReads)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.meta.TouchXorbAccess(ctx, hashes, time.Now()); err != nil {
		slog.Warn("refresh active xorb reads", "error", err)
	}
}

func (s *Server) finishXorbRead(hash merklehash.Hash) {
	s.xorbMu.Lock()
	defer s.xorbMu.Unlock()
	if s.xorbInFlight[hash] <= 1 {
		delete(s.xorbInFlight, hash)
	} else {
		s.xorbInFlight[hash]--
	}
}

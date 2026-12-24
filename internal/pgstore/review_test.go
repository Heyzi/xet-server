package pgstore

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/guilt/xet-server/internal/eviction"
	"github.com/guilt/xet-server/internal/hfclient"
	"github.com/guilt/xet-server/internal/hubserver"
	"github.com/guilt/xet-server/internal/merklehash"
	"github.com/guilt/xet-server/internal/proxyhub"
	"github.com/guilt/xet-server/internal/shardformat"
	"github.com/guilt/xet-server/internal/xorbformat"
)

// Replicas that start together must not deadlock on the migration lock
// while another replica builds indexes concurrently.
func TestConcurrentStartupNoDeadlock(t *testing.T) {
	dsn := isolatedDSN(t)
	const n = 4
	var wg sync.WaitGroup
	errs := make([]error, n)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			db, err := Open(t.Context(), dsn)
			if err == nil {
				db.Close()
			}
			errs[i] = err
		}()
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("replica %d: %v", i, err)
		}
	}
}

func indexInfo(t *testing.T, c *pgx.Conn, name string) (exists, valid, unique bool) {
	t.Helper()
	err := c.QueryRow(context.Background(), `
SELECT i.indisvalid, i.indisunique FROM pg_index i WHERE i.indexrelid = to_regclass($1)`, name).Scan(&valid, &unique)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, false, false
	}
	if err != nil {
		t.Fatal(err)
	}
	return true, valid, unique
}

// A failed index build must not prevent the next start, and an invalid
// index left by an interrupted build must be rebuilt.
func TestMigrationRecoversAfterIndexFailure(t *testing.T) {
	ctx := context.Background()
	dsn := isolatedDSN(t)
	migrationStepHook = func(v int) error {
		if v == 5 {
			return errors.New("injected index failure")
		}
		return nil
	}
	_, err := Open(ctx, dsn)
	migrationStepHook = nil
	if err == nil || !strings.Contains(err.Error(), "injected") {
		t.Fatalf("Open err = %v, want injected failure", err)
	}

	c, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)
	var maxVersion int
	if err := c.QueryRow(ctx, "SELECT max(version) FROM schema_migrations").Scan(&maxVersion); err != nil || maxVersion != 4 {
		t.Fatalf("recorded version %d err=%v, want 4", maxVersion, err)
	}
	// The old index must still exist: its replacement is not built yet.
	if exists, _, _ := indexInfo(t, c, "idx_hub_files_xet_hash"); !exists {
		t.Fatal("old index dropped before its replacement was built")
	}
	// Leave an invalid index under the replacement's name, as a failed
	// CREATE INDEX CONCURRENTLY does.
	if _, err := c.Exec(ctx, `
INSERT INTO hub_repos VALUES ('model','x');
INSERT INTO hub_revisions(repo_type,repo_id,revision) VALUES ('model','x','main');
INSERT INTO hub_files(repo_type,repo_id,revision,path,size) VALUES ('model','x','main','a',1),('model','x','main','b',1);`); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Exec(ctx, "CREATE UNIQUE INDEX CONCURRENTLY hub_files_size_by_hash ON hub_files(size)"); err == nil {
		t.Fatal("expected duplicate key failure")
	}
	if exists, valid, _ := indexInfo(t, c, "hub_files_size_by_hash"); !exists || valid {
		t.Fatalf("setup: exists=%v valid=%v, want an invalid index", exists, valid)
	}

	db, err := Open(ctx, dsn)
	if err != nil {
		t.Fatalf("restart after failed migration: %v", err)
	}
	db.Close()
	if exists, valid, unique := indexInfo(t, c, "hub_files_size_by_hash"); !exists || !valid || unique {
		t.Fatalf("rebuilt index exists=%v valid=%v unique=%v", exists, valid, unique)
	}
	if exists, _, _ := indexInfo(t, c, "idx_hub_files_xet_hash"); exists {
		t.Fatal("superseded index not dropped")
	}
	if err := c.QueryRow(ctx, "SELECT max(version) FROM schema_migrations").Scan(&maxVersion); err != nil || maxVersion != migrations[len(migrations)-1].version {
		t.Fatalf("version %d err=%v", maxVersion, err)
	}
}

// A database that committed the old combined migration 3 without recording
// it (the reported failure) must start.
func TestMigrationRecoversPartlyAppliedVersion3(t *testing.T) {
	ctx := context.Background()
	dsn := isolatedDSN(t)
	db, err := Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.pool.Exec(ctx, "DELETE FROM schema_migrations WHERE version >= 3"); err != nil {
		t.Fatal(err)
	}
	db.Close()
	db, err = Open(ctx, dsn)
	if err != nil {
		t.Fatalf("re-run of applied migrations: %v", err)
	}
	db.Close()
}

// fakeHub serves a repository whose commit can change between requests.
type fakeHub struct {
	mu      sync.Mutex
	commit  string
	entries map[string][]hfclient.TreeEntry // by commit
}

func (f *fakeHub) set(commit string, entries []hfclient.TreeEntry) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.commit = commit
	f.entries[commit] = entries
}

func (f *fakeHub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case strings.Contains(r.URL.Path, "/revision/"):
		_ = json.NewEncoder(w).Encode(map[string]string{"sha": f.commit})
	case strings.Contains(r.URL.Path, "/tree/"):
		rev := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
		entries, ok := f.entries[rev]
		if !ok {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(entries)
	default:
		http.NotFound(w, r)
	}
}

func newPGProxy(t *testing.T, hubURL string, db *DB) *proxyhub.Server {
	p := proxyhub.New(hubURL, "http://cas")
	p.CacheTTL = time.Hour
	p.Embedded.SetMetaStore(NewHubStore(db))
	return p
}

func getTree(t *testing.T, p http.Handler) map[string]int64 {
	t.Helper()
	w := httptest.NewRecorder()
	p.ServeHTTP(w, httptest.NewRequest("GET", "/api/models/org/m/tree/main", nil))
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	var entries []hfclient.TreeEntry
	if err := json.Unmarshal(w.Body.Bytes(), &entries); err != nil {
		t.Fatal(err)
	}
	out := map[string]int64{}
	for _, e := range entries {
		out[e.Path] = e.Size
	}
	return out
}

const (
	commitOld = "1111111111111111111111111111111111111111"
	commitNew = "2222222222222222222222222222222222222222"
)

// The reported scenario: replica A cached the old commit; upstream moved;
// replica B must serve the new tree, and A must stop serving the old one.
func TestTreeUpdateAcrossReplicas(t *testing.T) {
	a, b := replicaPair(t)
	hub := &fakeHub{entries: map[string][]hfclient.TreeEntry{}}
	hub.set(commitOld, []hfclient.TreeEntry{{Type: "file", Path: "p", Size: 1, OID: "old"}})
	upstream := httptest.NewServer(hub)
	defer upstream.Close()
	pa, pb := newPGProxy(t, upstream.URL, a), newPGProxy(t, upstream.URL, b)

	if got := getTree(t, pa); got["p"] != 1 || len(got) != 1 {
		t.Fatal(got)
	}
	hub.set(commitNew, []hfclient.TreeEntry{
		{Type: "file", Path: "p", Size: 2, OID: "new"},
		{Type: "file", Path: "q", Size: 3, OID: "newq"},
	})
	if got := getTree(t, pb); got["p"] != 2 || got["q"] != 3 || len(got) != 2 {
		t.Fatalf("replica B tree %v, want p=2 q=3", got)
	}
	// Replica A's freshness entry is for the old generation; it must not
	// serve the cached listing of another generation as its old tree.
	if got := getTree(t, pa); got["p"] != 2 || got["q"] != 3 {
		t.Fatalf("replica A tree %v, want new commit", got)
	}
	_, _, _, oid, _, err := NewHubStore(a).GetFile(t.Context(), "model", "org/m", "main", "p")
	if err != nil || oid != commitNew {
		t.Fatal(oid, err)
	}
}

// A late observation of another commit is never published over a newer one.
func TestLateObservationConflicts(t *testing.T) {
	a, b := replicaPair(t)
	ha, hb := NewHubStore(a), NewHubStore(b)
	ctx := t.Context()
	if err := ha.MergeRevision(ctx, "model", "m", "main", commitOld, []hubserver.FileRef{{Path: "p", SHA256Hex: "old", Size: 1}}); err != nil {
		t.Fatal(err)
	}
	base, _, err := ha.RevisionGeneration(ctx, "model", "m", "main")
	if err != nil {
		t.Fatal(err)
	}
	// Replica B publishes the new commit while A's request is in flight.
	if _, err := hb.PublishRevision(ctx, "model", "m", "main", hubserver.RevisionObservation{
		CommitOID: commitNew, BaseGeneration: base, Files: []hubserver.FileRef{{Path: "p", SHA256Hex: "new", Size: 2}},
	}); err != nil {
		t.Fatal(err)
	}
	// A's late answer names a different commit and must be rejected.
	_, err = ha.PublishRevision(ctx, "model", "m", "main", hubserver.RevisionObservation{
		CommitOID: "3333333333333333333333333333333333333333", BaseGeneration: base,
		Files: []hubserver.FileRef{{Path: "p", SHA256Hex: "late", Size: 9}},
	})
	if !errors.Is(err, hubserver.ErrRevisionConflict) {
		t.Fatalf("err = %v, want ErrRevisionConflict", err)
	}
	// The same commit may still merge.
	if _, err := ha.PublishRevision(ctx, "model", "m", "main", hubserver.RevisionObservation{
		CommitOID: commitNew, BaseGeneration: base, Files: []hubserver.FileRef{{Path: "q", SHA256Hex: "q", Size: 3}},
	}); err != nil {
		t.Fatal(err)
	}
	files, _, _, err := hb.ListFiles(ctx, "model", "m", "main", "")
	if err != nil || len(files) != 2 || files[0].SHA256Hex != "new" || files[0].Size != 2 {
		t.Fatalf("files %+v err=%v", files, err)
	}
}

// The upload lease protects a xorb for longer than the 2-minute
// last_access window, and an expired lease fails publication.
func TestUploadLeaseProtectsLongUpload(t *testing.T) {
	a, b := replicaPair(t)
	ctx := t.Context()
	ca, cb := NewCASStore(a, nil), NewCASStore(b, nil)
	h := merklehash.ComputeDataHash([]byte("lease"))
	if err := ca.PutXorbMeta(ctx, h, xorbformat.FooterV1{}, 1, time.Now().Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	err := cb.PublishXorb(ctx, h, xorbformat.FooterV1{}, 2, time.Now(), func() error {
		// Simulate an upload that outlived the last_access window.
		if _, err := a.pool.Exec(ctx, "UPDATE cas_xorb_meta SET last_access = now() - interval '1 hour' WHERE xorb_hash = $1", h[:]); err != nil {
			return err
		}
		page, err := ca.ListXorbCandidates(ctx, nil)
		if err != nil {
			return err
		}
		if len(page) != 0 {
			t.Errorf("leased xorb listed as candidate: %v", page)
		}
		var la time.Time
		if err := a.pool.QueryRow(ctx, "SELECT last_access FROM cas_xorb_meta WHERE xorb_hash=$1", h[:]).Scan(&la); err != nil {
			return err
		}
		removed, err := ca.EvictXorb(ctx, evictionCandidate(h, la, 1), func() error {
			t.Error("removed during upload")
			return nil
		})
		if removed || err != nil {
			t.Errorf("removed=%v err=%v", removed, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	// An expired lease is not extended and publication fails.
	err = cb.PublishXorb(ctx, h, xorbformat.FooterV1{}, 3, time.Now(), func() error {
		_, err := a.pool.Exec(ctx, "UPDATE cas_xorb_uploads SET expires_at = now() - interval '1 second'")
		return err
	})
	if !errors.Is(err, ErrUploadLeaseLost) {
		t.Fatalf("err = %v, want ErrUploadLeaseLost", err)
	}
	var leases int
	if err := a.pool.QueryRow(ctx, "SELECT count(*) FROM cas_xorb_uploads").Scan(&leases); err != nil || leases != 0 {
		t.Fatalf("leases left: %d err=%v", leases, err)
	}
}

// The heartbeat keeps a lease alive across several intervals.
func TestUploadLeaseHeartbeat(t *testing.T) {
	db, err := Open(t.Context(), isolatedDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	old := uploadLeaseHeartbeatInterval
	uploadLeaseHeartbeatInterval = 20 * time.Millisecond
	defer func() { uploadLeaseHeartbeatInterval = old }()
	cas := NewCASStore(db, nil)
	h := merklehash.ComputeDataHash([]byte("heartbeat"))
	var first time.Time
	err = cas.PublishXorb(t.Context(), h, xorbformat.FooterV1{}, 1, time.Now(), func() error {
		if err := db.pool.QueryRow(t.Context(), "SELECT expires_at FROM cas_xorb_uploads").Scan(&first); err != nil {
			return err
		}
		time.Sleep(150 * time.Millisecond)
		var later time.Time
		if err := db.pool.QueryRow(t.Context(), "SELECT expires_at FROM cas_xorb_uploads").Scan(&later); err != nil {
			return err
		}
		if !later.After(first) {
			t.Errorf("lease not extended: %v -> %v", first, later)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// WalkShards reads inline bodies in batches, keeps order and stops early.
func TestWalkShardsBatchedEarlyStop(t *testing.T) {
	db, err := Open(t.Context(), isolatedDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	cas := NewCASStore(db, nil)
	const n = walkShardBatchMax*2 + 5
	var xorbs []merklehash.Hash
	var shards []merklehash.Hash
	for i := range n {
		body := []byte(strings.Repeat("s", i+1))
		sh := merklehash.ComputeDataHash(body)
		x := merklehash.ComputeDataHash(append([]byte("x"), body...))
		if _, err := cas.IndexShard(t.Context(), sh, body, nil, []shardformat.XorbEntry{{Header: shardformat.XorbChunkSequenceHeader{XorbHash: x}}}, time.Now()); err != nil {
			t.Fatal(err)
		}
		xorbs, shards = append(xorbs, x), append(shards, sh)
	}
	var visited []merklehash.Hash
	if err := cas.WalkShards(t.Context(), xorbs, merklehash.Hash{}, func(h merklehash.Hash, b []byte) bool {
		visited = append(visited, h)
		return true
	}); err != nil {
		t.Fatal(err)
	}
	if len(visited) != n {
		t.Fatalf("visited %d, want %d", len(visited), n)
	}
	for i := range visited {
		if visited[i] != shards[i] {
			t.Fatalf("order differs at %d", i)
		}
	}
	var count atomic.Int32
	if err := cas.WalkShards(t.Context(), xorbs, merklehash.Hash{}, func(merklehash.Hash, []byte) bool {
		return count.Add(1) < 3
	}); err != nil || count.Load() != 3 {
		t.Fatal(count.Load(), err)
	}
}

// Uploading a shard again repairs a damaged inline body.
func TestReuploadRepairsInlineShard(t *testing.T) {
	db, err := Open(t.Context(), isolatedDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	cas := NewCASStore(db, nil)
	body := []byte("good-shard-body")
	sh := merklehash.ComputeDataHash(body)
	x := merklehash.ComputeDataHash([]byte("repair-x"))
	xorbs := []shardformat.XorbEntry{{Header: shardformat.XorbChunkSequenceHeader{XorbHash: x}}}
	if _, err := cas.IndexShard(t.Context(), sh, body, nil, xorbs, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := db.pool.Exec(t.Context(), "UPDATE cas_shards SET body = 'bad-shard-body!'"); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := cas.GetShardByXorb(t.Context(), x); !errors.Is(err, ErrShardCorrupt) {
		t.Fatalf("err = %v, want ErrShardCorrupt", err)
	}
	if _, err := cas.IndexShard(t.Context(), sh, body, nil, xorbs, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, got, ok, err := cas.GetShardByXorb(t.Context(), x); err != nil || !ok || string(got) != string(body) {
		t.Fatalf("after repair: %q ok=%v err=%v", got, ok, err)
	}
}

func evictionCandidate(h merklehash.Hash, lastAccess time.Time, size int64) eviction.Candidate {
	return eviction.Candidate{Key: h.Hex(), LastAccess: lastAccess, Size: size}
}

// A resolve answer without X-Repo-Commit must not add a file to the cached
// tree of a known commit.
func TestResolveWithoutCommitDoesNotChangeTree(t *testing.T) {
	a, b := replicaPair(t)
	hub := &fakeHub{entries: map[string][]hfclient.TreeEntry{}}
	hub.set(commitOld, []hfclient.TreeEntry{{Type: "file", Path: "p", Size: 1, OID: "old"}})
	mux := http.NewServeMux()
	mux.Handle("/api/", hub)
	mux.HandleFunc("/org/m/resolve/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Xet-Hash", strings.Repeat("ab", 32))
		w.Header().Set("X-Linked-Size", "99")
		w.Header().Set("ETag", `"qq"`)
		w.WriteHeader(http.StatusOK)
	})
	upstream := httptest.NewServer(mux)
	defer upstream.Close()
	pa, pb := newPGProxy(t, upstream.URL, a), newPGProxy(t, upstream.URL, b)

	if got := getTree(t, pa); len(got) != 1 || got["p"] != 1 {
		t.Fatal(got)
	}
	w := httptest.NewRecorder()
	pb.ServeHTTP(w, httptest.NewRequest(http.MethodHead, "/org/m/resolve/main/q", nil))
	if w.Code != http.StatusOK || w.Header().Get("X-Xet-Hash") == "" {
		t.Fatalf("resolve: %d %v", w.Code, w.Header())
	}
	if got := getTree(t, pa); len(got) != 1 || got["p"] != 1 {
		t.Fatalf("cached tree changed without a generation change: %v", got)
	}
	if _, _, _, _, found, err := NewHubStore(b).GetFile(t.Context(), "model", "org/m", "main", "q"); err != nil || found {
		t.Fatalf("q stored: found=%v err=%v", found, err)
	}
}

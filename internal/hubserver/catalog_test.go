package hubserver

import (
	"path/filepath"
	"testing"

	"github.com/guilt/xet-server/internal/merklehash"
)

func TestListCachedRevisions(t *testing.T) {
	s := New("http://cas", nil)
	if got := s.ListCachedRevisions(); len(got) != 0 {
		t.Fatalf("empty server returned %d revisions", len(got))
	}

	var xetHash merklehash.Hash
	xetHash[0] = 0x42
	s.IngestFile("model", "b/two", "main", "a.bin", "", 0, merklehash.Hash{})
	s.IngestFile("model", "a/one", "v2", "w1.bin", "", 2048, xetHash)
	s.IngestFile("model", "a/one", "v2", "w2.bin", "", 1024, merklehash.Hash{})
	s.IngestFile("model", "a/one", "main", "cfg.json", "", 512, merklehash.Hash{})

	snap := filepath.Join(t.TempDir(), "hub.json")
	if err := s.Snapshot(snap); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	restored := New("http://cas", nil)
	if err := restored.LoadSnapshot(snap); err != nil {
		t.Fatalf("LoadSnapshot: %v", err)
	}

	got := restored.ListCachedRevisions()
	if len(got) != 3 {
		t.Fatalf("len = %d, want 3: %+v", len(got), got)
	}
	// Sorted by RepoID then Revision: a/one@main, a/one@v2, b/two@main.
	if got[0].RepoID != "a/one" || got[0].Revision != "main" || got[0].FileCount != 1 || got[0].XetFileCount != 0 || got[0].TotalSize != 512 || !got[0].SizeKnown {
		t.Fatalf("got[0] = %+v", got[0])
	}
	if got[1].RepoID != "a/one" || got[1].Revision != "v2" || got[1].FileCount != 2 || got[1].XetFileCount != 1 || got[1].TotalSize != 3072 || !got[1].SizeKnown {
		t.Fatalf("got[1] = %+v", got[1])
	}
	if got[2].RepoID != "b/two" || got[2].Revision != "main" || got[2].FileCount != 1 || got[2].XetFileCount != 0 || got[2].TotalSize != 0 || got[2].SizeKnown {
		t.Fatalf("got[2] = %+v", got[2])
	}
}

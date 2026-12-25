package proxyhub

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/guilt/xet-server/internal/auth"
	"github.com/guilt/xet-server/internal/hfclient"
	"github.com/guilt/xet-server/internal/merklehash"
)

func TestExplorerCatalogEmptyAndPopulated(t *testing.T) {
	s := New("http://127.0.0.1:1", "http://cas")

	// Empty state
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("empty GET / status = %d", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"No models yet",
		"Open a model using the field above.",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("empty catalog missing %q in:\n%s", want, body)
		}
	}

	// Populate Embedded via IngestFile + snapshot round-trip.
	s.Embedded.IngestFile("model", "zeta/small", "main", "config.json", "", 1024, merklehash.Hash{})
	s.Embedded.IngestFile("model", "alpha/big", "v2", "weights.safetensors", "", 4096, merklehash.Hash{})
	s.Embedded.IngestFile("model", "alpha/big", "v2", "README.md", "", 1024, merklehash.Hash{})
	s.Embedded.IngestFile("model", "mid/unknown", "main", "empty.txt", "", 0, merklehash.Hash{})

	snapPath := filepath.Join(t.TempDir(), "hub.json")
	if err := s.Embedded.Snapshot(snapPath); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}

	restored := New("http://127.0.0.1:1", "http://cas")
	if err := restored.Embedded.LoadSnapshot(snapPath); err != nil {
		t.Fatalf("LoadSnapshot: %v", err)
	}
	// Configure auth with a secret token and ensure it never leaks into HTML.
	const secretToken = "super-secret-token-value-12345"
	restored.SetAuthenticator(auth.NewStaticTokenAuth(secretToken))

	get := func(target string) string {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, target, nil)
		req.Header.Set("Authorization", "Bearer "+secretToken)
		r := httptest.NewRecorder()
		restored.ServeHTTP(r, req)
		if r.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d: %s", target, r.Code, r.Body.String())
		}
		out := r.Body.String()
		if strings.Contains(out, secretToken) {
			t.Fatalf("secret token leaked in GET %s response", target)
		}
		return out
	}

	// Default sort by name: alpha/big, mid/unknown, zeta/small.
	html := get("/")
	for _, want := range []string{
		`Models</dt><dd class="stat-value">3</dd>`,
		`Files</dt><dd class="stat-value">4</dd>`,
		`Total size</dt><dd class="stat-value">6 KiB</dd>`,
		`/?repo=alpha%2Fbig&amp;rev=v2`,
		`/?repo=zeta%2Fsmall&amp;rev=main`,
		`/?repo=mid%2Funknown&amp;rev=main`,
		`<span class="sr-only">2 files</span>`,
		`<span class="sr-only">1 file</span>`,
		"5 KiB",
		"1 KiB",
		"—",
	} {
		if !strings.Contains(html, want) {
			t.Errorf("GET / missing %q in:\n%s", want, html)
		}
	}
	idxAlpha := strings.Index(html, "alpha/big")
	idxMid := strings.Index(html, "mid/unknown")
	idxZeta := strings.Index(html, "zeta/small")
	if !(idxAlpha >= 0 && idxAlpha < idxMid && idxMid < idxZeta) {
		t.Fatalf("expected name sort order alpha < mid < zeta, got indices %d, %d, %d", idxAlpha, idxMid, idxZeta)
	}

	// Sort by size: alpha/big (5 KiB), zeta/small (1 KiB), mid/unknown (0).
	bySize := get("/?sort=size")
	sAlpha := strings.Index(bySize, "alpha/big")
	sZeta := strings.Index(bySize, "zeta/small")
	sMid := strings.Index(bySize, "mid/unknown")
	if !(sAlpha >= 0 && sAlpha < sZeta && sZeta < sMid) {
		t.Fatalf("expected size sort order alpha > zeta > mid, got indices %d, %d, %d", sAlpha, sZeta, sMid)
	}

	// Filter by repository name (case-insensitive).
	filtered := get("/?q=ALPHA")
	if !strings.Contains(filtered, "alpha/big") || strings.Contains(filtered, "zeta/small") || strings.Contains(filtered, "mid/unknown") {
		t.Fatalf("unexpected filter output:\n%s", filtered)
	}

	// Unmatched filter shows empty match message.
	none := get("/?q=nonexistent")
	if !strings.Contains(none, "No models match") || !strings.Contains(none, "Clear search") {
		t.Fatalf("expected unmatched filter message:\n%s", none)
	}

	// HEAD / must not be broken (mux only registers GET /{$} for explorer).
	headReq := httptest.NewRequest(http.MethodHead, "/", nil)
	headReq.Header.Set("Authorization", "Bearer "+secretToken)
	headRec := httptest.NewRecorder()
	restored.ServeHTTP(headRec, headReq)
	if headRec.Code == http.StatusInternalServerError {
		t.Fatalf("HEAD / returned 500")
	}
}

type fakeCASStats struct {
	present  map[merklehash.Hash]bool
	xorbs    int
	rawBytes int64
}

func (f fakeCASStats) CachedFileRecon(hashes []merklehash.Hash) map[merklehash.Hash]bool {
	out := make(map[merklehash.Hash]bool)
	for _, h := range hashes {
		if f.present[h] {
			out[h] = true
		}
	}
	return out
}
func (f fakeCASStats) XorbStorageStats() (int, int64) { return f.xorbs, f.rawBytes }

func TestExplorerCatalogWithCASStats(t *testing.T) {
	s := New("http://127.0.0.1:1", "http://cas")

	var cachedHash, missingHash merklehash.Hash
	cachedHash[0] = 0x11
	missingHash[0] = 0x22

	// Repo with 2 cached references to the same xet_hash (deduped to 4 KiB) + 1 uncached xet file + non-Xet static files.
	s.Embedded.IngestFile("model", "org/cached", "main", "a.bin", "", 4096, cachedHash)
	s.Embedded.IngestFile("model", "org/cached", "main", "b.bin", "", 4096, cachedHash)
	s.Embedded.IngestFile("model", "org/cached", "main", "c.bin", "", 8192, missingHash)
	s.Embedded.IngestFile("model", "org/cached", "main", "README.md", "", 512, merklehash.Hash{})
	// Much larger metadata-only repo (0 cached in CAS).
	s.Embedded.IngestFile("model", "org/meta-only", "main", "huge.bin", "", 1024*1024*1024, missingHash)
	// Repo containing only non-Xet files renders "—" instead of "0/0".
	s.Embedded.IngestFile("model", "org/static-only", "main", "config.json", "", 256, merklehash.Hash{})

	s.CASStats = fakeCASStats{
		present:  map[merklehash.Hash]bool{cachedHash: true},
		xorbs:    3,
		rawBytes: 2048,
	}

	get := func(target string) string {
		t.Helper()
		rec := httptest.NewRecorder()
		s.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d", target, rec.Code)
		}
		return rec.Body.String()
	}

	html := get("/")
	for _, want := range []string{
		`class="card model-table has-status"`,
		`--model-cols:minmax(0,1fr) 90px 108px 76px 90px`,
		`Models cached</dt><dd class="stat-value">1 <span class="stat-total">of 3</span></dd>`,
		`Files cached</dt><dd class="stat-value">2 <span class="stat-total">of 4</span></dd>`,
		`Stored locally</dt><dd class="stat-value">2 KiB</dd>`,
		`<span aria-hidden="true">2/3</span><span class="sr-only">2 of 3 files cached</span>`,
		"4 KiB",
		`class="status status-cached">Cached</span>`,
		`class="model-row is-muted"`,
		`class="status status-muted"`,
		`>Not cached</span>`,
		`<span aria-hidden="true">0/1</span><span class="sr-only">0 of 1 file cached</span>`,
		`<span class="sr-only">No Xet files indexed</span>`,
		`title="Not cached locally. Upstream index size: 1 GiB."`,
		`title="Cached / indexed Xet files"`,
		`File counts cover Xet files only`,
	} {
		if !strings.Contains(html, want) {
			t.Errorf("GET / missing %q in:\n%s", want, html)
		}
	}

	// Sort by size puts the actually cached repo ahead of the huge metadata-only repo.
	bySize := get("/?sort=size")
	if strings.Index(bySize, "org/cached") > strings.Index(bySize, "org/meta-only") {
		t.Fatalf("expected org/cached before org/meta-only when sorted by cached size:\n%s", bySize)
	}

	// Cached-only filter hides metadata-only repos.
	onlyCached := get("/?cached=1")
	if !strings.Contains(onlyCached, "org/cached") || strings.Contains(onlyCached, "org/meta-only") {
		t.Fatalf("unexpected cached=1 output:\n%s", onlyCached)
	}
	if !strings.Contains(onlyCached, `href="/?cached=1" aria-current="true"`) {
		t.Fatalf("cached=1 does not mark the active filter:\n%s", onlyCached)
	}
}

func TestExplorerFileBreadcrumbs(t *testing.T) {
	s := downloadsForTest(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`[
			{"type":"file","path":"config.json","size":12},
			{"type":"file","path":"weights/model.safetensors","size":2048},
			{"type":"file","path":"weights/encoder.safetensors","size":1024},
			{"type":"file","path":"weights/archive/checkpoint.bin","size":4096}
		]`))
	}))

	html := requestFile(s, http.MethodGet, "/?repo=org%2Fm&dir=weights", "", "").Body.String()
	if !strings.Contains(html, `aria-label="Breadcrumb"`) {
		t.Fatalf("missing breadcrumb navigation:\n%s", html)
	}
	if !strings.Contains(html, `href="/?repo=org%2Fm&amp;rev=main"`) {
		t.Fatalf("missing clickable repository crumb:\n%s", html)
	}
	if !strings.Contains(html, `<span aria-current="page">weights</span>`) {
		t.Fatalf("missing current folder crumb:\n%s", html)
	}
	if strings.Contains(html, "Parent folder") || strings.Contains(html, ">../") {
		t.Fatalf("legacy parent row should be replaced by breadcrumbs:\n%s", html)
	}
	for _, want := range []string{
		`class="card file-table"`,
		`--file-cols:minmax(0,1fr) 88px 78px`,
		"model.safetensors",
		"2 KiB",
		`<span class="num file-action c-action">Download</span>`,
		`<span class="num file-action c-action">Open</span>`,
	} {
		if !strings.Contains(html, want) {
			t.Errorf("file page missing %q:\n%s", want, html)
		}
	}
}

func TestExplorerErrorPages(t *testing.T) {
	s := downloadsForTest(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Error-Code", "RepoNotFound")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"repository not found","detail":"raw upstream body"}`))
	}))

	rec := requestFile(s, http.MethodGet, "/?repo=org%2Fmissing%40v2", "", "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing model status = %d", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); !strings.HasPrefix(got, "text/html") {
		t.Fatalf("missing model Content-Type = %q", got)
	}
	if got := rec.Header().Get("X-Error-Code"); got != "RepoNotFound" {
		t.Fatalf("missing model X-Error-Code = %q", got)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"Model not found",
		"No model or revision matches this name.",
		`value="org/missing@v2"`,
		"Back to all models",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("HTML error page missing %q:\n%s", want, body)
		}
	}
	if strings.Contains(body, "raw upstream body") || strings.Contains(body, `application/json`) {
		t.Fatalf("HTML error page leaked the raw upstream error:\n%s", body)
	}

	badName := requestFile(s, http.MethodGet, "/?repo=%2E%2E%2Fbad", "", "")
	if badName.Code != http.StatusBadRequest || !strings.Contains(badName.Body.String(), "That model name isn’t valid") {
		t.Fatalf("invalid model page = %d:\n%s", badName.Code, badName.Body.String())
	}
	badRev := requestFile(s, http.MethodGet, "/?repo=org%2Fm%40..", "", "")
	if badRev.Code != http.StatusBadRequest || !strings.Contains(badRev.Body.String(), "That revision isn’t valid") {
		t.Fatalf("invalid revision page = %d:\n%s", badRev.Code, badRev.Body.String())
	}
}

func TestExplorerUpstreamErrorMessages(t *testing.T) {
	tests := []struct {
		name        string
		err         error
		wantStatus  int
		wantHeading string
		wantMessage string
	}{
		{"not found", &hfclient.StatusError{Status: http.StatusNotFound}, http.StatusNotFound, "Model not found", "No model or revision matches this name."},
		{"forbidden", &hfclient.StatusError{Status: http.StatusForbidden}, http.StatusForbidden, "Access denied", "You don’t have access to this model."},
		{"rate limited", &hfclient.StatusError{Status: http.StatusTooManyRequests}, http.StatusTooManyRequests, "Too many requests", "The upstream Hub is rate limiting this request."},
		{"upstream unavailable", &hfclient.StatusError{Status: http.StatusServiceUnavailable}, http.StatusServiceUnavailable, "Couldn’t open this model", "The upstream Hub is temporarily unavailable."},
		{"network error", errors.New("dial tcp: connection refused"), http.StatusBadGateway, "Couldn’t open this model", "The upstream Hub couldn’t be reached."},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			status, heading, message, hint := explorerUpstreamError(tt.err)
			if status != tt.wantStatus || heading != tt.wantHeading || message != tt.wantMessage {
				t.Fatalf("explorerUpstreamError() = %d, %q, %q, %q", status, heading, message, hint)
			}
			if hint == "" {
				t.Fatal("explorerUpstreamError() returned an empty hint")
			}
		})
	}
}

func TestExplorerDeduplicatesRevisionsAndGroupsByOwner(t *testing.T) {
	s := New("http://127.0.0.1:1", "http://cas")

	var cachedHash, missingHash merklehash.Hash
	cachedHash[0] = 0xAA
	missingHash[0] = 0xBB

	// Same repo indexed under both main and commit SHA (as fetchRepoInfo does).
	// Overview and group totals must count it once, not twice.
	shaRev := "0123456789abcdef0123456789abcdef01234567"
	for _, rev := range []string{"main", shaRev} {
		s.Embedded.IngestFile("model", "Comfy-Org/ACE-Step-1.5", rev, "a.safetensors", "", 1024, cachedHash)
		s.Embedded.IngestFile("model", "Comfy-Org/ACE-Step-1.5", rev, "config.json", "", 128, missingHash)
	}
	s.Embedded.IngestFile("model", "Comfy-Org/BiRefNet", "main", "b.safetensors", "", 2048, cachedHash)
	s.Embedded.IngestFile("model", "Other/Standalone", "main", "c.bin", "", 512, missingHash)

	s.CASStats = fakeCASStats{
		present:  map[merklehash.Hash]bool{cachedHash: true},
		xorbs:    1,
		rawBytes: 1024,
	}

	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET / status = %d", rec.Code)
	}
	html := rec.Body.String()
	for _, want := range []string{
		`Models cached</dt><dd class="stat-value">2 <span class="stat-total">of 3</span></dd>`,
		`Files cached</dt><dd class="stat-value">2 <span class="stat-total">of 4</span></dd>`,
		`<span class="owner-name">Comfy-Org</span>`,
		`<span class="owner-count">2 models</span>`,
		`<span class="sr-only">2 of 3 files cached in Comfy-Org</span>`,
		`<span class="model-name">ACE-Step-1.5</span>`,
		`<span class="model-name">BiRefNet</span>`,
		`<span class="owner-name">Other</span>`,
		`<span class="owner-count">1 model</span>`,
	} {
		if !strings.Contains(html, want) {
			t.Errorf("GET / missing %q in:\n%s", want, html)
		}
	}
}

func TestExplorerPagination(t *testing.T) {
	s := New("http://127.0.0.1:1", "http://cas")
	for i := 1; i <= 25; i++ {
		repo := fmt.Sprintf("org-%02d/model", i)
		s.Embedded.IngestFile("model", repo, "main", "weights.bin", "", int64(i*100), merklehash.Hash{})
	}

	get := func(target string) string {
		t.Helper()
		rec := httptest.NewRecorder()
		s.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d", target, rec.Code)
		}
		return rec.Body.String()
	}

	p1 := get("/")
	for _, want := range []string{
		"Showing 1–20 of 25 groups",
		`<span class="owner-name">org-01</span>`,
		`<span class="owner-name">org-20</span>`,
		`href="/?page=2"`,
		`Next →`,
	} {
		if !strings.Contains(p1, want) {
			t.Errorf("page 1 missing %q", want)
		}
	}
	if strings.Contains(p1, `<span class="owner-name">org-21</span>`) {
		t.Errorf("page 1 should not include org-21")
	}
	if strings.Contains(p1, `<details class="owner-group" open>`) {
		t.Errorf("page 1 with 20 groups should start collapsed")
	}

	p2 := get("/?page=2")
	for _, want := range []string{
		"Showing 21–25 of 25 groups",
		`<span class="owner-name">org-21</span>`,
		`<span class="owner-name">org-25</span>`,
		`← Previous`,
	} {
		if !strings.Contains(p2, want) {
			t.Errorf("page 2 missing %q", want)
		}
	}
	if strings.Contains(p2, `<span class="owner-name">org-01</span>`) {
		t.Errorf("page 2 should not include org-01")
	}

	// Out-of-range page clamps to the last page.
	clamped := get("/?page=99")
	if !strings.Contains(clamped, "Showing 21–25 of 25 groups") {
		t.Errorf("page=99 should clamp to last page")
	}

	// Filtering opens matching groups automatically.
	filtered := get("/?q=org-22")
	if !strings.Contains(filtered, `<details class="owner-group" open>`) || !strings.Contains(filtered, `<span class="owner-name">org-22</span>`) {
		t.Errorf("filtered result should auto-open matching group")
	}
}

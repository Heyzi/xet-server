package proxyhub

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/guilt/xet-server/internal/auth"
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
	if !strings.Contains(body, "0 models · 0 files · —") {
		t.Fatalf("missing empty summary in:\n%s", body)
	}
	if !strings.Contains(body, "No cached repositories yet.") {
		t.Fatalf("missing empty message in:\n%s", body)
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
		"3 models · 4 files · 6 KiB",
		`/?repo=alpha%2Fbig&amp;rev=v2`,
		`/?repo=zeta%2Fsmall&amp;rev=main`,
		`/?repo=mid%2Funknown&amp;rev=main`,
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
	if !strings.Contains(none, "No cached repositories match") {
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

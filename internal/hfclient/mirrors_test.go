package hfclient

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/guilt/xet-server/internal/auth"
)

func TestMirrorFallbackAndAuthStripping(t *testing.T) {
	var primaryStatus int
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(primaryStatus)
	}))
	defer primary.Close()

	var mirrorCalls int
	var mirrorAuth string
	mirror := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mirrorCalls++
		mirrorAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"org/m","sha":"abc123"}`)
	}))
	defer mirror.Close()

	cred := auth.NewBearerCredentialHelper("hf_secret_token")
	c := New(primary.URL)
	c.Mirrors = []string{mirror.URL}
	var fallbackURL string
	c.OnMirrorFallback = func(m string) { fallbackURL = m }

	// 1. Primary 503 falls back to mirror and strips Authorization by default.
	primaryStatus = http.StatusServiceUnavailable
	info, err := c.RepoInfo(t.Context(), cred, "model", "org/m", "main")
	if err != nil {
		t.Fatalf("expected mirror success, got error: %v", err)
	}
	if info.ID != "org/m" || mirrorCalls != 1 || fallbackURL != mirror.URL {
		t.Fatalf("unexpected result: info=%+v mirrorCalls=%d fallbackURL=%q", info, mirrorCalls, fallbackURL)
	}
	if mirrorAuth != "" {
		t.Fatalf("Authorization leaked to mirror: %q", mirrorAuth)
	}

	// 2. With MirrorsAllowAuth=true, Authorization is forwarded.
	c.MirrorsAllowAuth = true
	mirrorCalls = 0
	mirrorAuth = ""
	primaryStatus = http.StatusTooManyRequests
	if _, err := c.RepoInfo(t.Context(), cred, "model", "org/m", "main"); err != nil {
		t.Fatalf("expected mirror success on 429, got: %v", err)
	}
	if mirrorCalls != 1 || mirrorAuth != "Bearer hf_secret_token" {
		t.Fatalf("expected forwarded auth on trusted mirror, calls=%d auth=%q", mirrorCalls, mirrorAuth)
	}

	// 3. 404/401/403 must NOT fall back to mirror.
	for _, code := range []int{http.StatusNotFound, http.StatusUnauthorized, http.StatusForbidden} {
		primaryStatus = code
		mirrorCalls = 0
		if _, err := c.RepoInfo(t.Context(), cred, "model", "org/m", "main"); err == nil {
			t.Fatalf("status %d: expected error", code)
		}
		if mirrorCalls != 0 {
			t.Fatalf("status %d: mirror should not be called, got %d", code, mirrorCalls)
		}
	}

	// 4. Canceled context must NOT fall back.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	mirrorCalls = 0
	_, _ = c.RepoInfo(ctx, cred, "model", "org/m", "main")
	if mirrorCalls != 0 {
		t.Fatalf("canceled context should not hit mirror, got %d", mirrorCalls)
	}
}

func TestParseMirrorsFiltersInvalidEntries(t *testing.T) {
	got := ParseMirrors(" https://hf-mirror.com/ , hf-mirror.com , ftp://bad , http://local:8421 , , ")
	if len(got) != 2 || got[0] != "https://hf-mirror.com" || got[1] != "http://local:8421" {
		t.Fatalf("ParseMirrors = %v, want [https://hf-mirror.com http://local:8421]", got)
	}
}

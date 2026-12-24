package proxyhub

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/guilt/xet-server/internal/auth"
)

type readOnlyPrincipal struct{}

func (readOnlyPrincipal) Subject() string            { return "reader" }
func (readOnlyPrincipal) HasScope(s auth.Scope) bool { return s == auth.ScopeRead }

type readOnlyAuth struct {
	token string
}

func (a readOnlyAuth) Authenticate(r *http.Request) (auth.Principal, error) {
	if r.Header.Get("Authorization") != "Bearer "+a.token {
		return nil, auth.ErrUnauthenticated
	}
	return readOnlyPrincipal{}, nil
}

type failingReader struct {
	readCalled bool
}

func (f *failingReader) Read([]byte) (int, error) {
	f.readCalled = true
	return 0, errors.New("body must not be read before auth")
}

func TestLFSBatchGatesBeforeReadingBody(t *testing.T) {
	s := New("http://127.0.0.1:1", "http://cas")
	s.SetAuthenticator(readOnlyAuth{token: "read-tok"})

	// Unauthenticated caller must get 401 without body being read.
	body := &failingReader{}
	req := httptest.NewRequest(http.MethodPost, "/org/m.git/info/lfs/objects/batch", body)
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d, want 401", rec.Code)
	}
	if body.readCalled {
		t.Fatal("request body was read before auth gate rejected the request")
	}

	// Read-only principal sending operation=upload must get 403.
	upReq := httptest.NewRequest(http.MethodPost, "/org/m.git/info/lfs/objects/batch",
		strings.NewReader(`{"operation":"upload","objects":[]}`))
	upReq.Header.Set("Authorization", "Bearer read-tok")
	upRec := httptest.NewRecorder()
	s.ServeHTTP(upRec, upReq)
	if upRec.Code != http.StatusForbidden {
		t.Fatalf("read-only upload batch status = %d, want 403", upRec.Code)
	}
}

package s3store

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

func TestPartPoolTakeAndFree(t *testing.T) {
	// Non-partSize allocation returns exact length and is ignored by freePart.
	small := takePart(1024)
	if len(small) != 1024 {
		t.Fatalf("takePart(1024) len = %d, want 1024", len(small))
	}
	freePart(small)

	// Concurrent takePart/freePart on partSize must stay race-free and return full slices.
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 4 {
				b := takePart(partSize)
				if len(b) != partSize {
					t.Errorf("takePart(partSize) len = %d, want %d", len(b), partSize)
				}
				b[0] = 42
				freePart(b[:128]) // sub-slice with cap == partSize must be restored to full length
			}
		})
	}
	wg.Wait()
}

func TestPutUncheckedWithContentTypeAndStatusError(t *testing.T) {
	var gotCT string
	var status int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotCT = r.Header.Get("Content-Type")
		w.WriteHeader(status)
		if status >= 400 {
			_, _ = w.Write([]byte("denied"))
		}
	}))
	defer srv.Close()

	store := New(srv.URL, "bucket", "prefix/", "ak", "sk", "region")

	status = http.StatusOK
	if _, err := store.PutUncheckedWithContentType(t.Context(), "snap.json", "application/json", bytes.NewReader([]byte(`{}`)), 2); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if gotCT != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", gotCT)
	}

	status = http.StatusForbidden
	_, err := store.PutUncheckedWithContentType(t.Context(), "snap.json", "application/json", bytes.NewReader([]byte(`{}`)), 2)
	var statusErr *StatusError
	if !errors.As(err, &statusErr) {
		t.Fatalf("expected *StatusError, got %T: %v", err, err)
	}
	if statusErr.Status != http.StatusForbidden || statusErr.Key != "snap.json" || statusErr.Op != "PUT" {
		t.Fatalf("unexpected StatusError: %+v", statusErr)
	}
}

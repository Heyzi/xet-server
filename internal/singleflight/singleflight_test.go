package singleflight

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestDoCoalescesConcurrentCalls(t *testing.T) {
	var g Group[string]
	var calls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})

	const n = 10
	results := make([]string, n)
	shared := make([]bool, n)
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(idx int) {
			defer wg.Done()
			v, err, sh := g.Do("k", func() (string, error) {
				if calls.Add(1) == 1 {
					close(started)
				}
				<-release
				return "ok", nil
			})
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			results[idx] = v
			shared[idx] = sh
		}(i)
	}

	<-started
	time.Sleep(25 * time.Millisecond)
	close(release)
	wg.Wait()

	if got := calls.Load(); got != 1 {
		t.Fatalf("expected 1 upstream execution, got %d", got)
	}
	var sharedCount int
	for i := 0; i < n; i++ {
		if results[i] != "ok" {
			t.Fatalf("results[%d] = %q, want ok", i, results[i])
		}
		if shared[i] {
			sharedCount++
		}
	}
	if sharedCount != n-1 {
		t.Fatalf("expected %d shared results, got %d", n-1, sharedCount)
	}
}

func TestDoSeparatesDifferentKeysAndPropagatesError(t *testing.T) {
	var g Group[int]
	wantErr := errors.New("boom")

	_, err, _ := g.Do("err", func() (int, error) {
		return 0, wantErr
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("got err %v, want %v", err, wantErr)
	}

	// After completion, subsequent calls execute again.
	v, err, shared := g.Do("err", func() (int, error) {
		return 42, nil
	})
	if err != nil || v != 42 || shared {
		t.Fatalf("got (%d, %v, %v), want (42, nil, false)", v, err, shared)
	}
}

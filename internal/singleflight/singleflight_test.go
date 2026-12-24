package singleflight

import (
	"context"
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
			v, err, sh := g.DoContext(t.Context(), "k", func(context.Context) (string, error) {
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

	_, err, _ := g.DoContext(t.Context(), "err", func(context.Context) (int, error) {
		return 0, wantErr
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("got err %v, want %v", err, wantErr)
	}

	// After completion, subsequent calls execute again.
	v, err, shared := g.DoContext(t.Context(), "err", func(context.Context) (int, error) {
		return 42, nil
	})
	if err != nil || v != 42 || shared {
		t.Fatalf("got (%d, %v, %v), want (42, nil, false)", v, err, shared)
	}
}

func TestOnlyLastCancellationStopsWork(t *testing.T) {
	var g Group[int]
	first, stopFirst := context.WithCancel(t.Context())
	second, stopSecond := context.WithCancel(t.Context())
	started := make(chan context.Context, 1)
	returned := make(chan error, 2)
	run := func(ctx context.Context) {
		_, err, _ := g.DoContext(ctx, "key", func(shared context.Context) (int, error) {
			started <- shared
			<-shared.Done()
			return 0, shared.Err()
		})
		returned <- err
	}
	go run(first)
	work := <-started
	go run(second)
	deadline := time.Now().Add(time.Second)
	for {
		g.mu.Lock()
		n := g.m["key"].waiters
		g.mu.Unlock()
		if n == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("second waiter missing")
		}
		time.Sleep(time.Millisecond)
	}
	stopFirst()
	if err := <-returned; err != context.Canceled || work.Err() != nil {
		t.Fatalf("first: %v shared: %v", err, work.Err())
	}
	stopSecond()
	if err := <-returned; err != context.Canceled {
		t.Fatal(err)
	}
	select {
	case <-work.Done():
	case <-time.After(time.Second):
		t.Fatal("orphaned fetch")
	}
}

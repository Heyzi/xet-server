// Package singleflight coalesces concurrent calls by key.
package singleflight

import (
	"context"
	"sync"
)

type call[V any] struct {
	done    chan struct{}
	cancel  context.CancelFunc
	waiters int
	val     V
	err     error
}

type Group[V any] struct {
	mu sync.Mutex
	m  map[string]*call[V]
}

func (g *Group[V]) Do(key string, fn func() (V, error)) (V, error, bool) {
	return g.DoContext(context.Background(), key, func(context.Context) (V, error) { return fn() })
}

// DoContext retains the first caller's values but shares cancellation across
// all callers. Each waiter can leave independently.
func (g *Group[V]) DoContext(ctx context.Context, key string, fn func(context.Context) (V, error)) (v V, err error, shared bool) {
	if err := ctx.Err(); err != nil {
		return v, err, false
	}
	g.mu.Lock()
	c, shared := g.m[key]
	if !shared {
		if g.m == nil {
			g.m = make(map[string]*call[V])
		}
		work, cancel := context.WithCancel(context.WithoutCancel(ctx))
		c = &call[V]{done: make(chan struct{}), cancel: cancel}
		g.m[key] = c
		go func() {
			defer func() {
				cancel()
				g.mu.Lock()
				if g.m[key] == c {
					delete(g.m, key)
				}
				close(c.done)
				g.mu.Unlock()
			}()
			c.val, c.err = fn(work)
		}()
	}
	c.waiters++
	g.mu.Unlock()
	select {
	case <-c.done:
		return c.val, c.err, shared
	case <-ctx.Done():
		var cancel context.CancelFunc
		g.mu.Lock()
		c.waiters--
		if c.waiters == 0 && g.m[key] == c {
			delete(g.m, key)
			cancel = c.cancel
		}
		g.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		return v, ctx.Err(), shared
	}
}

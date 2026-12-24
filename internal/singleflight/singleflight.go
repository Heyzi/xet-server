// Package singleflight provides duplicate function call suppression for
// cache-miss coalescing without adding an external dependency.
package singleflight

import "sync"

type call[V any] struct {
	wg  sync.WaitGroup
	val V
	err error
}

// Group represents a class of work and forms a namespace in which units
// of work can be executed with duplicate suppression.
type Group[V any] struct {
	mu sync.Mutex
	m  map[string]*call[V]
}

// Do executes and returns the results of the given function, making sure
// that only one execution is in-flight for a given key at a time. If a
// duplicate comes in, the duplicate caller waits for the original to
// complete and receives the same results. The return value shared
// indicates whether v was given to multiple callers.
func (g *Group[V]) Do(key string, fn func() (V, error)) (v V, err error, shared bool) {
	g.mu.Lock()
	if g.m == nil {
		g.m = make(map[string]*call[V])
	}
	if c, ok := g.m[key]; ok {
		g.mu.Unlock()
		c.wg.Wait()
		return c.val, c.err, true
	}
	c := &call[V]{}
	c.wg.Add(1)
	g.m[key] = c
	g.mu.Unlock()

	defer func() {
		g.mu.Lock()
		delete(g.m, key)
		g.mu.Unlock()
		c.wg.Done()
	}()

	c.val, c.err = fn()
	return c.val, c.err, false
}

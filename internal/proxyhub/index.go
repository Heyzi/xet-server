package proxyhub

import (
	"context"
	"hash/maphash"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/guilt/xet-server/internal/hfclient"
)

// Each shard serializes publication and revocation, never network I/O.
// Hot entries and active requests pin a generation. Denials detach all older writers.
type indexShard struct {
	sync.Mutex
	hot    map[string]downloadEntry
	active map[string]*generation
}
type generation struct{ users int }
type lease struct {
	shard *indexShard
	path  string
	gen   *generation
}

var indexSeed = maphash.MakeSeed()

func (d *downloadCache) shard(path string) *indexShard {
	return &d.index[maphash.String(indexSeed, path)%uint64(len(d.index))]
}

func (d *downloadCache) begin(path string) (lease, downloadEntry) {
	if path == "" {
		return lease{}, downloadEntry{}
	}
	sh := d.shard(path)
	sh.Lock()
	if sh.active == nil {
		sh.active = make(map[string]*generation)
		sh.hot = make(map[string]downloadEntry)
	}
	g := sh.active[path]
	if g == nil {
		g = &generation{}
		sh.active[path] = g
	}
	g.users++
	e, ok := sh.hot[path]
	sh.Unlock()
	if !ok {
		e = readEntry(path)
		if e.Digest != "" {
			sh.Lock()
			if sh.active[path] == g {
				if _, already := sh.hot[path]; !already {
					sh.remember(path, e)
				}
			}
			sh.Unlock()
		}
	}
	return lease{sh, path, g}, e
}

func (sh *indexShard) remember(path string, e downloadEntry) {
	if _, ok := sh.hot[path]; !ok && len(sh.hot) >= 64 {
		for k := range sh.hot {
			delete(sh.hot, k)
			if sh.active[k].users == 0 {
				delete(sh.active, k)
			}
			break
		}
	}
	sh.hot[path] = e
}

func (l lease) end() {
	if l.shard == nil {
		return
	}
	l.shard.Lock()
	l.gen.users--
	if _, cached := l.shard.hot[l.path]; !cached && l.gen.users == 0 && l.shard.active[l.path] == l.gen {
		delete(l.shard.active, l.path)
	}
	l.shard.Unlock()
}

func (l lease) valid() bool {
	if l.shard == nil {
		return true
	}
	l.shard.Lock()
	defer l.shard.Unlock()
	return l.shard.active[l.path] == l.gen
}

func (l lease) publish(ctx context.Context, e downloadEntry, persist bool) error {
	var tmp string
	if persist {
		if err := ctx.Err(); err != nil {
			return err
		}
		var err error
		tmp, err = writeIndexTemp(l.path, e)
		if err != nil {
			return err
		}
		defer func() {
			if tmp != "" {
				os.Remove(tmp)
			}
		}()
	}
	l.shard.Lock()
	defer l.shard.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if l.shard.active[l.path] != l.gen {
		return &hfclient.StatusError{Status: http.StatusForbidden}
	}
	if persist {
		if err := os.Rename(tmp, l.path); err != nil {
			return err
		}
		tmp = ""
	} else if current, ok := l.shard.hot[l.path]; ok && current.Digest != e.Digest {
		return nil
	}
	l.shard.remember(l.path, e)
	return nil
}

func (d *downloadCache) invalidate(path string) bool {
	if path == "" {
		return false
	}
	sh := d.shard(path)
	sh.Lock()
	delete(sh.active, path)
	delete(sh.hot, path)
	sh.Unlock()
	return os.Remove(path) == nil
}

func (e downloadEntry) fresh(a *lfsAction, ttl time.Duration) bool {
	return e.Digest != "" && (a != nil || ttl > 0 && time.Since(e.Saved) <= ttl)
}

func (e downloadEntry) matches(resp *http.Response) bool {
	return e.Digest != "" && (resp.StatusCode == 304 || resp.StatusCode == 200 && e.ETag != "" && resp.Header.Get("ETag") == e.ETag && resp.ContentLength == e.Size)
}

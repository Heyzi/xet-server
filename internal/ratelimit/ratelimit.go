// Package ratelimit implements a hand-rolled per-source-IP token-bucket
// rate limiter, used to blunt a single client hammering an expensive
// endpoint without needing a new dependency - a token bucket is simple
// enough to write directly and keeps the rest of this project's
// zero-external-dependency posture for the main module.
//
// Scope varies by caller: casserver.Server.SetUploadRateLimiter gates
// only its upload endpoints (uploads are the expensive local operation
// there: chunk decompression + hashing), while proxycas.Server.
// SetRateLimiter and proxyhub.Server.SetRateLimiter both gate EVERY
// route - for a caching proxy, a read that misses cache costs a real
// outbound call to the real upstream, not just a write.
package ratelimit

import (
	"math"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"
)

const numShards = 32

type shard struct {
	mu      sync.Mutex
	buckets map[string]bucket
	sinceGC int
}

// bucket is one source IP's token bucket: it holds up to Limiter.Burst
// tokens, refilling at Limiter.RefillPerSecond tokens/second, capped at
// Burst. Refill is computed lazily on each Allow call from elapsed wall
// time rather than a background goroutine per bucket, so an idle bucket
// costs nothing between requests.
type bucket struct {
	tokens   float64
	lastSeen time.Time
}

// Limiter enforces a per-source-IP token bucket. The zero value is not
// usable; construct with New.
type Limiter struct {
	Burst           float64
	RefillPerSecond float64

	shards [numShards]shard
	now    func() time.Time // overridable for tests; defaults to time.Now
}

// pruneEvery bounds how often Allow triggers a pruneStale sweep per shard.
const pruneEvery = 1024

// New creates a Limiter allowing burst requests immediately per source
// IP, refilling at refillPerSecond tokens/second thereafter (fractional
// rates are fine, e.g. 0.5 for one request every two seconds).
func New(burst, refillPerSecond float64) *Limiter {
	l := &Limiter{
		Burst:           burst,
		RefillPerSecond: refillPerSecond,
		now:             time.Now,
	}
	for i := range l.shards {
		l.shards[i].buckets = make(map[string]bucket)
	}
	return l
}

func (l *Limiter) shardFor(key string) *shard {
	var h uint32 = 2166136261
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= 16777619
	}
	return &l.shards[h%numShards]
}

// Allow reports whether a request from key (typically a source IP) may
// proceed right now, consuming one token if so.
func (l *Limiter) Allow(key string) bool {
	allowed, _ := l.allowOrRetryAfter(key)
	return allowed
}

func (l *Limiter) allowOrRetryAfter(key string) (bool, int) {
	sh := l.shardFor(key)
	now := l.now()
	sh.mu.Lock()
	defer sh.mu.Unlock()

	b, ok := sh.buckets[key]
	if !ok {
		b = bucket{tokens: l.Burst, lastSeen: now}
	} else {
		elapsed := now.Sub(b.lastSeen).Seconds()
		b.lastSeen = now
		b.tokens += elapsed * l.RefillPerSecond
		if b.tokens > l.Burst {
			b.tokens = l.Burst
		}
	}

	allowed := b.tokens >= 1
	if allowed {
		b.tokens--
	}
	sh.buckets[key] = b

	sh.sinceGC++
	if sh.sinceGC >= pruneEvery {
		sh.sinceGC = 0
		l.pruneShard(sh, now)
	}

	if allowed {
		return true, 0
	}
	if l.RefillPerSecond <= 0 {
		return false, 1
	}
	deficit := 1 - b.tokens
	seconds := deficit / l.RefillPerSecond
	if seconds < 1 {
		return false, 1
	}
	return false, int(seconds) + 1
}

// pruneShard removes every bucket in sh that has been idle long enough to
// have fully refilled. Caller must hold sh.mu.
func (l *Limiter) pruneShard(sh *shard, now time.Time) {
	if l.RefillPerSecond <= 0 {
		return
	}
	maxSeconds := float64(math.MaxInt64/int64(time.Second)) - 1
	refillSeconds := l.Burst / l.RefillPerSecond
	if refillSeconds > maxSeconds || math.IsInf(refillSeconds, 1) || math.IsNaN(refillSeconds) {
		return
	}
	fullRefill := time.Duration(refillSeconds*float64(time.Second)) + time.Second
	cutoff := now.Add(-fullRefill)
	for key, b := range sh.buckets {
		if b.lastSeen.Before(cutoff) {
			delete(sh.buckets, key)
		}
	}
}

// RetryAfterSeconds estimates how many seconds until key's bucket has at
// least one token again, for a 429 response's Retry-After header.
func (l *Limiter) RetryAfterSeconds(key string) int {
	sh := l.shardFor(key)
	sh.mu.Lock()
	b, ok := sh.buckets[key]
	sh.mu.Unlock()
	if !ok || l.RefillPerSecond <= 0 {
		return 1
	}
	deficit := 1 - b.tokens
	if deficit <= 0 {
		return 0
	}
	seconds := deficit / l.RefillPerSecond
	if seconds < 1 {
		return 1
	}
	return int(seconds) + 1
}

// AllowRequest reports whether r's source IP may proceed right now
// (consuming one token if so) - the same check Middleware applies
// inline, exposed for a caller (proxyhub.Server.gate) that needs to gate
// a request without wrapping it in an http.Handler.
func (l *Limiter) AllowRequest(r *http.Request) bool {
	return l.Allow(sourceIP(r))
}

// RetryAfterSecondsForRequest is RetryAfterSeconds keyed by r's own
// source IP - see AllowRequest's doc comment for why this exists
// alongside Middleware.
func (l *Limiter) RetryAfterSecondsForRequest(r *http.Request) int {
	return l.RetryAfterSeconds(sourceIP(r))
}

// Middleware wraps next so that requests exceeding the per-source-IP rate
// get a 429 Too Many Requests with a Retry-After header instead of
// reaching next. Rejections log at Debug, not Warn: a client retrying
// after backing off is expected, well-behaved behavior under this limiter
// - not a server-side fault worth surfacing louder (matches the 4xx-is-Debug
// convention used elsewhere in this codebase for client-caused responses).
func (l *Limiter) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ip := sourceIP(r)
		allowed, retryAfter := l.allowOrRetryAfter(ip)
		if !allowed {
			w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
			http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// sourceIP extracts the request's source IP, stripping the port
// RemoteAddr normally carries. Falls back to the raw RemoteAddr string if
// it isn't in host:port form (e.g. a unit test's httptest transport).
func sourceIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

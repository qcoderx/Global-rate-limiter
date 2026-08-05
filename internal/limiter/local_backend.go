package limiter

import (
	"context"
	"sync"
	"time"
)

// LocalBackend is the fail-safe limiter used when Redis is unreachable.
//
// The requirement is explicit: a cache/database outage must NOT block all
// traffic. But "fail open" in the naive sense (allow everything) is also
// wrong here — the entire point of the service is to avoid paying
// overage penalties to third parties. So we degrade instead of failing
// either way:
//
//	Each instance keeps its own token bucket sized at
//	    limit * shareFactor / instanceCount
//	i.e. its fair slice of the global budget, times a safety factor.
//
// With 3 instances, a 100 req/min limit and shareFactor 0.9 each
// instance independently allows 30 req/min, so the cluster-wide worst
// case is 90 req/min — traffic keeps flowing, and we still cannot exceed
// the third party's quota. Uneven load balancing means we may under-admit
// during the outage; that is the correct trade to make.
type LocalBackend struct {
	instanceCount int
	shareFactor   float64

	mu      sync.Mutex
	buckets map[string]*bucket

	now func() time.Time // injectable clock for deterministic tests
}

// bucket is a token bucket. Tokens refill continuously (not in discrete
// window steps) which keeps the degraded mode smooth rather than bursty.
type bucket struct {
	tokens     float64
	capacity   float64
	refillRate float64 // tokens per second
	last       time.Time
}

func NewLocalBackend(instanceCount int, shareFactor float64) *LocalBackend {
	if instanceCount < 1 {
		instanceCount = 1
	}
	if shareFactor <= 0 || shareFactor > 1 {
		shareFactor = 0.9
	}
	return &LocalBackend{
		instanceCount: instanceCount,
		shareFactor:   shareFactor,
		buckets:       make(map[string]*bucket),
		now:           time.Now,
	}
}

func (l *LocalBackend) Check(_ context.Context, r Rule, cost int, now time.Time) (Decision, error) {
	start := time.Now()

	// This instance's slice of the global budget. At least 1 so that a
	// tiny limit spread over many instances never rounds down to zero
	// and locks the client out completely.
	capacity := float64(r.Limit) * l.shareFactor / float64(l.instanceCount)
	if capacity < 1 {
		capacity = 1
	}
	refill := capacity / r.Window.Seconds()

	key := Key(r.ClientID, r.Resource)

	l.mu.Lock()
	b, ok := l.buckets[key]
	if !ok {
		// A fresh bucket starts full: the outage should not itself deny
		// a client that had budget left a moment ago.
		b = &bucket{tokens: capacity, capacity: capacity, refillRate: refill, last: now}
		l.buckets[key] = b
	} else {
		// The rule may have been edited since the bucket was created.
		if b.capacity != capacity {
			if b.tokens > capacity {
				b.tokens = capacity
			}
			b.capacity, b.refillRate = capacity, refill
		}
		if elapsed := now.Sub(b.last).Seconds(); elapsed > 0 {
			b.tokens += elapsed * b.refillRate
			if b.tokens > b.capacity {
				b.tokens = b.capacity
			}
			b.last = now
		}
	}

	d := Decision{
		Limit: r.Limit,
		Mode:  ModeLocal,
	}
	if b.tokens >= float64(cost) {
		b.tokens -= float64(cost)
		d.Allowed = true
		d.Remaining = int(b.tokens)
		d.Used = int(b.capacity - b.tokens)
	} else {
		// Time until one more token exists.
		deficit := float64(cost) - b.tokens
		d.RetryAfter = time.Duration(deficit / b.refillRate * float64(time.Second))
		if d.RetryAfter < time.Millisecond {
			d.RetryAfter = time.Millisecond
		}
		d.Used = int(b.capacity)
	}
	l.mu.Unlock()

	d.Latency = time.Since(start)
	return d, nil
}

// Reset drops all local state. Called when Redis comes back so that a
// later outage starts from a clean, full-bucket slate.
func (l *LocalBackend) Reset() {
	l.mu.Lock()
	l.buckets = make(map[string]*bucket)
	l.mu.Unlock()
}

func (l *LocalBackend) Ping(context.Context) error { return nil }
func (l *LocalBackend) Close() error               { return nil }

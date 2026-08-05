// Package limiter implements the hot path of the rate limiter: the
// decision of whether a given client may send one more request to a
// given third-party resource.
//
// The design has three layers, tried in order:
//
//	1. Redis (authoritative, cluster-global, atomic Lua script)
//	2. Circuit breaker (stops hammering a Redis that is down)
//	3. Local in-memory fallback (degraded but never blocks all traffic)
//
// Everything in this package is latency-critical. No blocking I/O other
// than the single Redis round trip, no database access, no logging on
// the success path.
package limiter

import (
	"context"
	"time"
)

// Rule is the limit configuration for one (client, resource) pair.
type Rule struct {
	ClientID string
	Resource string
	Limit    int           // requests allowed per window
	Window   time.Duration // window size (e.g. time.Minute)
}

// Mode records which layer produced a decision. It is surfaced to the
// caller (via the X-RateLimit-Mode header) and to analytics so that
// degraded periods are visible in the dashboard rather than silent.
type Mode string

const (
	// ModeGlobal: Redis answered. The decision is cluster-wide accurate.
	ModeGlobal Mode = "global"
	// ModeLocal: Redis was unavailable. The decision came from this
	// instance's in-memory limiter using a conservative per-instance
	// share of the budget. Accurate only within this instance.
	ModeLocal Mode = "local"
)

// Decision is the result of a limit check.
type Decision struct {
	Allowed    bool
	Limit      int
	Remaining  int
	Used       int
	RetryAfter time.Duration // meaningful only when Allowed is false
	Mode       Mode
	Latency    time.Duration // how long the check itself took
}

// Backend is the authoritative (shared, networked) limiter. Redis is the
// production implementation; tests substitute fakes to simulate outages.
type Backend interface {
	Check(ctx context.Context, r Rule, cost int, now time.Time) (Decision, error)
	Ping(ctx context.Context) error
	Close() error
}

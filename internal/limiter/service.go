package limiter

import (
	"context"
	"sync/atomic"
	"time"
)

// Service is the façade the API layer calls. It owns the fail-safe
// policy: try Redis behind a circuit breaker, and on any failure fall
// through to the local limiter rather than erroring or blocking.
type Service struct {
	primary  Backend       // Redis
	fallback *LocalBackend // in-memory, per-instance
	breaker  *Breaker

	// Budget for a single check. If Redis has not answered within this,
	// we abandon it and serve from the fallback. This is what enforces
	// the "a few milliseconds" requirement even under partial failure.
	timeout time.Duration

	// Counters exposed on /metrics. atomic because the hot path is
	// concurrent and we refuse to take a lock for bookkeeping.
	statAllowed  atomic.Int64
	statDenied   atomic.Int64
	statDegraded atomic.Int64
	statErrors   atomic.Int64

	// wasDegraded tracks the transition back to healthy so we can clear
	// stale local buckets exactly once on recovery.
	wasDegraded atomic.Bool
}

func NewService(primary Backend, fallback *LocalBackend, breaker *Breaker, timeout time.Duration) *Service {
	if timeout <= 0 {
		timeout = 50 * time.Millisecond
	}
	return &Service{primary: primary, fallback: fallback, breaker: breaker, timeout: timeout}
}

// Check is the hot path. It never returns an error: a rate limiter that
// 500s when its cache hiccups is worse than useless, because the calling
// microservice then has to decide what to do — which is exactly the
// distributed guesswork this service exists to remove.
func (s *Service) Check(ctx context.Context, r Rule, cost int) Decision {
	now := time.Now()

	if s.breaker.Allow() {
		// Bound the Redis call independently of the caller's context so
		// one slow dependency cannot blow the latency budget.
		cctx, cancel := context.WithTimeout(ctx, s.timeout)
		d, err := s.primary.Check(cctx, r, cost, now)
		cancel()

		if err == nil {
			s.breaker.Success()
			if s.wasDegraded.CompareAndSwap(true, false) {
				// Redis is authoritative again; discard local state so a
				// future outage does not start from half-drained buckets.
				s.fallback.Reset()
			}
			s.record(d)
			return d
		}

		s.breaker.Failure()
		s.statErrors.Add(1)
	}

	// --- Degraded path -------------------------------------------------
	s.wasDegraded.Store(true)
	s.statDegraded.Add(1)
	d, _ := s.fallback.Check(ctx, r, cost, now) // LocalBackend never errors
	s.record(d)
	return d
}

func (s *Service) record(d Decision) {
	if d.Allowed {
		s.statAllowed.Add(1)
	} else {
		s.statDenied.Add(1)
	}
}

// Stats is a snapshot for /metrics and /healthz.
type Stats struct {
	Allowed  int64  `json:"allowed"`
	Denied   int64  `json:"denied"`
	Degraded int64  `json:"degraded_checks"`
	Errors   int64  `json:"backend_errors"`
	Breaker  string `json:"breaker_state"`
}

func (s *Service) Stats() Stats {
	return Stats{
		Allowed:  s.statAllowed.Load(),
		Denied:   s.statDenied.Load(),
		Degraded: s.statDegraded.Load(),
		Errors:   s.statErrors.Load(),
		Breaker:  s.breaker.State().String(),
	}
}

// Healthy reports whether the authoritative backend is reachable. Used by
// /readyz — note that an unhealthy Redis does NOT make the instance
// unready, because degraded service is still service.
func (s *Service) Healthy(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	return s.primary.Ping(ctx) == nil
}

// Primary exposes the backend for read-only dashboard queries (Peek).
func (s *Service) Primary() Backend { return s.primary }

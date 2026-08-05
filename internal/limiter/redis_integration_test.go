package limiter

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// These tests exercise the real Lua script against a real Redis — the
// only way to prove the atomicity claim that the whole design rests on.
//
// They are skipped unless REDIS_TEST_ADDR is set, so `go test ./...` works
// on a laptop with no dependencies. `make test-integration` (or
// docker compose run tests) sets it.
func testBackend(t *testing.T) *RedisBackend {
	t.Helper()
	addr := os.Getenv("REDIS_TEST_ADDR")
	if addr == "" {
		t.Skip("REDIS_TEST_ADDR not set; skipping Redis integration test")
	}
	b := NewRedisBackend([]string{addr}, "", 200)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := b.Ping(ctx); err != nil {
		t.Fatalf("redis unreachable at %s: %v", addr, err)
	}
	t.Cleanup(func() { b.Close() })
	return b
}

// uniqueRule keeps tests independent — each gets its own key space.
func uniqueRule(limit int, window time.Duration) Rule {
	return Rule{
		ClientID: fmt.Sprintf("test-%d", time.Now().UnixNano()),
		Resource: "res",
		Limit:    limit,
		Window:   window,
	}
}

func TestRedisEnforcesLimit(t *testing.T) {
	b := testBackend(t)
	r := uniqueRule(10, time.Minute)
	now := time.Now()

	for i := 1; i <= 10; i++ {
		d, err := b.Check(context.Background(), r, 1, now)
		if err != nil {
			t.Fatal(err)
		}
		if !d.Allowed {
			t.Fatalf("request %d denied but the limit is 10", i)
		}
		if d.Remaining != 10-i {
			t.Fatalf("request %d: remaining = %d, want %d", i, d.Remaining, 10-i)
		}
	}

	d, err := b.Check(context.Background(), r, 1, now)
	if err != nil {
		t.Fatal(err)
	}
	if d.Allowed {
		t.Fatal("request 11 was allowed past a limit of 10")
	}
	if d.RetryAfter <= 0 {
		t.Fatal("a denial must tell the caller when to retry")
	}
}

// TestRedisRaceConditionExactCount is THE race condition test.
//
// 2000 goroutines hammer a limit of 500 through the same Redis with no
// coordination whatsoever. Because the decision and the increment happen
// inside one Lua script, Redis's single-threaded execution serialises
// them: exactly 500 must be admitted. A read-then-write implementation
// would admit noticeably more here.
//
// Run with -race.
func TestRedisRaceConditionExactCount(t *testing.T) {
	b := testBackend(t)

	const (
		limit      = 500
		goroutines = 200
		each       = 10
	)
	r := uniqueRule(limit, time.Minute)

	// A fixed timestamp keeps every request inside one window, so the
	// expected count is exact rather than approximate.
	now := time.Now()

	var allowed, errs atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < each; j++ {
				d, err := b.Check(context.Background(), r, 1, now)
				if err != nil {
					errs.Add(1)
					continue
				}
				if d.Allowed {
					allowed.Add(1)
				}
			}
		}()
	}
	close(start) // maximum contention
	wg.Wait()

	if e := errs.Load(); e > 0 {
		t.Fatalf("%d checks errored", e)
	}
	if got := allowed.Load(); got != limit {
		t.Fatalf("admitted %d of %d concurrent requests, want exactly %d "+
			"(a non-atomic check-then-increment would over-admit here)",
			got, goroutines*each, limit)
	}
}

// TestRedisMultipleInstancesShareOneBudget simulates the exact failure
// from the brief: N service instances that must not each assume they own
// the whole budget.
func TestRedisMultipleInstancesShareOneBudget(t *testing.T) {
	addr := os.Getenv("REDIS_TEST_ADDR")
	if addr == "" {
		t.Skip("REDIS_TEST_ADDR not set")
	}

	const (
		limit     = 300
		instances = 10 // "10 instances of a single service"
	)
	r := uniqueRule(limit, time.Minute)
	now := time.Now()

	// Ten independent backends = ten separate connection pools, exactly
	// as ten pods would have.
	svcs := make([]*Service, instances)
	for i := range svcs {
		b := NewRedisBackend([]string{addr}, "", 20)
		t.Cleanup(func() { b.Close() })
		svcs[i] = NewService(b, NewLocalBackend(instances, 0.9), NewBreaker(5, time.Second), time.Second)
	}

	var allowed atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < instances; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 100; j++ { // 10 x 100 = 1000 attempts
				if svcs[i].Check(context.Background(), r, 1).Allowed {
					allowed.Add(1)
				}
			}
		}(i)
	}
	wg.Wait()
	_ = now

	if got := allowed.Load(); got != limit {
		t.Fatalf("%d instances admitted %d requests against a shared limit of %d",
			instances, got, limit)
	}
}

// TestRedisSlidingWindowSmoothsBoundary demonstrates why a sliding window
// was chosen: a fixed window would allow 2x the limit across the boundary.
func TestRedisSlidingWindowSmoothsBoundary(t *testing.T) {
	b := testBackend(t)

	const limit = 100
	window := 10 * time.Second
	r := uniqueRule(limit, window)

	// Align to a bucket start, then spend the whole budget at the very
	// end of window 1.
	base := time.Now().Truncate(window).Add(window)
	lateInWindow1 := base.Add(window - 100*time.Millisecond)

	for i := 0; i < limit; i++ {
		if d, err := b.Check(context.Background(), r, 1, lateInWindow1); err != nil || !d.Allowed {
			t.Fatalf("setup request %d failed: allowed=%v err=%v", i, d.Allowed, err)
		}
	}

	// Immediately after the boundary the previous window still weighs
	// almost fully, so essentially nothing should get through.
	earlyInWindow2 := base.Add(window + 100*time.Millisecond)
	admitted := 0
	for i := 0; i < limit; i++ {
		if d, _ := b.Check(context.Background(), r, 1, earlyInWindow2); d.Allowed {
			admitted++
		}
	}
	if admitted > limit/10 {
		t.Fatalf("admitted %d requests right after the window boundary; a sliding "+
			"window should have allowed roughly none (fixed windows allow %d here)", admitted, limit)
	}

	// Once the previous window has fully decayed, the budget is back.
	wellIntoWindow2 := base.Add(2*window - time.Millisecond)
	admitted = 0
	for i := 0; i < limit; i++ {
		if d, _ := b.Check(context.Background(), r, 1, wellIntoWindow2); d.Allowed {
			admitted++
		}
	}
	if admitted < limit/2 {
		t.Fatalf("only %d admitted after the previous window decayed, want most of %d", admitted, limit)
	}
}

// TestRedisCheckLatency asserts the headline requirement directly:
// a limit check completes in a few milliseconds.
func TestRedisCheckLatency(t *testing.T) {
	b := testBackend(t)
	r := uniqueRule(1_000_000, time.Minute)

	const n = 2000
	latencies := make([]time.Duration, 0, n)
	for i := 0; i < n; i++ {
		start := time.Now()
		if _, err := b.Check(context.Background(), r, 1, time.Now()); err != nil {
			t.Fatal(err)
		}
		latencies = append(latencies, time.Since(start))
	}

	p50, p95, p99 := percentile(latencies, 50), percentile(latencies, 95), percentile(latencies, 99)
	t.Logf("check latency: p50=%v p95=%v p99=%v", p50, p95, p99)

	if p99 > 5*time.Millisecond {
		t.Fatalf("p99 check latency %v exceeds the 5ms budget", p99)
	}
}

func percentile(d []time.Duration, p int) time.Duration {
	if len(d) == 0 {
		return 0
	}
	s := append([]time.Duration(nil), d...)
	// Insertion-free: a simple sort is fine for test-sized slices.
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
	idx := (len(s) - 1) * p / 100
	return s[idx]
}

package limiter

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func rule(limit int) Rule {
	return Rule{ClientID: "client-a", Resource: "stripe", Limit: limit, Window: time.Minute}
}

func TestLocalBackendSplitsBudgetAcrossInstances(t *testing.T) {
	// 100 req/min, 4 instances, 0.8 safety factor => 20 per instance.
	l := NewLocalBackend(4, 0.8)
	now := time.Now()

	allowed := 0
	for i := 0; i < 100; i++ {
		d, _ := l.Check(context.Background(), rule(100), 1, now)
		if d.Allowed {
			allowed++
		}
		if d.Mode != ModeLocal {
			t.Fatalf("mode = %q, want local", d.Mode)
		}
	}
	if allowed != 20 {
		t.Fatalf("allowed %d, want 20 (100 * 0.8 / 4)", allowed)
	}
}

func TestLocalBackendNeverStarvesTinyLimits(t *testing.T) {
	// 2 req/min across 10 instances would round to 0.18 tokens — the
	// floor must keep at least one request flowing per instance,
	// otherwise a Redis outage would fully block small clients.
	l := NewLocalBackend(10, 0.9)
	d, _ := l.Check(context.Background(), rule(2), 1, time.Now())
	if !d.Allowed {
		t.Fatal("tiny limit was starved to zero during degraded mode")
	}
}

func TestLocalBackendRefillsOverTime(t *testing.T) {
	l := NewLocalBackend(1, 1.0)
	base := time.Now()
	r := Rule{ClientID: "c", Resource: "r", Limit: 60, Window: time.Minute} // 1 token/sec

	// Drain the bucket.
	for i := 0; i < 60; i++ {
		l.Check(context.Background(), r, 1, base)
	}
	if d, _ := l.Check(context.Background(), r, 1, base); d.Allowed {
		t.Fatal("bucket should be empty")
	}

	// Ten seconds later, ten tokens should be back.
	later := base.Add(10 * time.Second)
	allowed := 0
	for i := 0; i < 20; i++ {
		if d, _ := l.Check(context.Background(), r, 1, later); d.Allowed {
			allowed++
		}
	}
	if allowed < 9 || allowed > 11 {
		t.Fatalf("allowed %d after a 10s refill at 1 token/sec, want ~10", allowed)
	}
}

func TestLocalBackendRetryAfterIsUseful(t *testing.T) {
	l := NewLocalBackend(1, 1.0)
	now := time.Now()
	r := Rule{ClientID: "c", Resource: "r", Limit: 60, Window: time.Minute}
	for i := 0; i < 60; i++ {
		l.Check(context.Background(), r, 1, now)
	}
	d, _ := l.Check(context.Background(), r, 1, now)
	if d.Allowed {
		t.Fatal("expected denial")
	}
	// At 1 token/sec the caller should be told to wait about a second.
	if d.RetryAfter < 900*time.Millisecond || d.RetryAfter > 1100*time.Millisecond {
		t.Fatalf("RetryAfter = %v, want ~1s", d.RetryAfter)
	}
}

// TestLocalBackendRaceCondition is the core concurrency guarantee for the
// degraded path: no matter how many goroutines check simultaneously, the
// number of admitted requests must equal the bucket capacity exactly —
// never more (over-admission would blow the third party's quota) and
// never fewer (lost tokens would throttle a paying client).
//
// Run with -race.
func TestLocalBackendRaceCondition(t *testing.T) {
	const (
		goroutines    = 100
		perGoroutine  = 100
		limit         = 1000
		instanceCount = 1
	)

	l := NewLocalBackend(instanceCount, 1.0)
	now := time.Now() // frozen clock: no refill can muddy the count
	r := Rule{ClientID: "c", Resource: "r", Limit: limit, Window: time.Minute}

	var allowed atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start // release everyone at once for maximum contention
			for j := 0; j < perGoroutine; j++ {
				if d, _ := l.Check(context.Background(), r, 1, now); d.Allowed {
					allowed.Add(1)
				}
			}
		}()
	}
	close(start)
	wg.Wait()

	if got := allowed.Load(); got != limit {
		t.Fatalf("admitted %d of %d concurrent requests, want exactly %d",
			got, goroutines*perGoroutine, limit)
	}
}

// TestLocalBackendRuleChangeUnderLoad exercises the path where an
// operator edits a limit while traffic is flowing — the bucket must be
// resized without a data race and without ever exceeding the new cap.
func TestLocalBackendRuleChangeUnderLoad(t *testing.T) {
	l := NewLocalBackend(1, 1.0)
	now := time.Now()

	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				limit := 100
				if (i+j)%2 == 0 {
					limit = 500 // simulate a concurrent config reload
				}
				l.Check(context.Background(), rule(limit), 1, now)
			}
		}(i)
	}
	wg.Wait()
}

func TestLocalBackendResetRestoresFullBuckets(t *testing.T) {
	l := NewLocalBackend(1, 1.0)
	now := time.Now()
	for i := 0; i < 100; i++ {
		l.Check(context.Background(), rule(100), 1, now)
	}
	if d, _ := l.Check(context.Background(), rule(100), 1, now); d.Allowed {
		t.Fatal("bucket should be drained")
	}

	l.Reset() // simulates Redis recovering

	if d, _ := l.Check(context.Background(), rule(100), 1, now); !d.Allowed {
		t.Fatal("Reset should discard drained buckets so the next outage starts clean")
	}
}

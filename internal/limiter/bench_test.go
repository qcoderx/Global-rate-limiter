package limiter

import (
	"context"
	"testing"
	"time"
)

// BenchmarkLocalBackend measures the degraded path — the floor on how
// fast a decision can possibly be, since it touches no network at all.
func BenchmarkLocalBackend(b *testing.B) {
	l := NewLocalBackend(3, 0.9)
	r := Rule{ClientID: "c", Resource: "r", Limit: 1 << 30, Window: time.Minute}
	now := time.Now()
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			l.Check(ctx, r, 1, now)
		}
	})
}

// BenchmarkServiceBreakerOpen measures the cost of a check while the
// backend is dead. This is the number that matters during an outage:
// it must stay in the same order of magnitude as the healthy path.
func BenchmarkServiceBreakerOpen(b *testing.B) {
	fb := newFakeBackend()
	fb.down.Store(true)
	svc := NewService(fb, NewLocalBackend(3, 0.9), NewBreaker(1, time.Hour), 10*time.Millisecond)

	r := Rule{ClientID: "c", Resource: "r", Limit: 1 << 30, Window: time.Minute}
	ctx := context.Background()
	svc.Check(ctx, r, 1) // trip the breaker

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			svc.Check(ctx, r, 1)
		}
	})
}

// BenchmarkRedisBackend measures the real hot path. Requires
// REDIS_TEST_ADDR; run via `make bench`.
func BenchmarkRedisBackend(b *testing.B) {
	backend := benchBackend(b)
	if backend == nil {
		b.Skip("REDIS_TEST_ADDR not set")
	}
	r := Rule{ClientID: "bench", Resource: "res", Limit: 1 << 30, Window: time.Minute}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := backend.Check(ctx, r, 1, time.Now()); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func benchBackend(b *testing.B) *RedisBackend {
	addr := envOrEmpty("REDIS_TEST_ADDR")
	if addr == "" {
		return nil
	}
	backend := NewRedisBackend([]string{addr}, "", 500)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := backend.Ping(ctx); err != nil {
		b.Fatalf("redis unreachable: %v", err)
	}
	b.Cleanup(func() { backend.Close() })
	return backend
}

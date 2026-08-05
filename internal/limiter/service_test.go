package limiter

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeBackend stands in for Redis so outages, slowness and recovery can
// be simulated deterministically.
type fakeBackend struct {
	mu      sync.Mutex
	counter map[string]int

	down   atomic.Bool
	delay  atomic.Int64 // nanoseconds of artificial latency
	calls  atomic.Int64
}

func newFakeBackend() *fakeBackend {
	return &fakeBackend{counter: map[string]int{}}
}

func (f *fakeBackend) Check(ctx context.Context, r Rule, cost int, _ time.Time) (Decision, error) {
	f.calls.Add(1)

	if d := time.Duration(f.delay.Load()); d > 0 {
		select {
		case <-time.After(d):
		case <-ctx.Done():
			return Decision{}, ctx.Err() // the timeout fired
		}
	}
	if f.down.Load() {
		return Decision{}, errors.New("connection refused")
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	k := Key(r.ClientID, r.Resource)
	if f.counter[k]+cost > r.Limit {
		return Decision{Limit: r.Limit, Mode: ModeGlobal, RetryAfter: time.Second, Used: f.counter[k]}, nil
	}
	f.counter[k] += cost
	return Decision{
		Allowed:   true,
		Limit:     r.Limit,
		Remaining: r.Limit - f.counter[k],
		Used:      f.counter[k],
		Mode:      ModeGlobal,
	}, nil
}

func (f *fakeBackend) Ping(context.Context) error {
	if f.down.Load() {
		return errors.New("down")
	}
	return nil
}
func (f *fakeBackend) Close() error { return nil }

func newTestService(fb *fakeBackend, instances int) *Service {
	return NewService(fb, NewLocalBackend(instances, 1.0), NewBreaker(3, 50*time.Millisecond), 20*time.Millisecond)
}

func TestServiceUsesGlobalBackendWhenHealthy(t *testing.T) {
	svc := newTestService(newFakeBackend(), 1)
	d := svc.Check(context.Background(), rule(10), 1)
	if !d.Allowed || d.Mode != ModeGlobal {
		t.Fatalf("got allowed=%v mode=%v, want true/global", d.Allowed, d.Mode)
	}
}

// TestServiceFailsSafeWhenBackendDown is the requirement from the brief:
// a cache outage must not block all traffic.
func TestServiceFailsSafeWhenBackendDown(t *testing.T) {
	fb := newFakeBackend()
	fb.down.Store(true)
	svc := newTestService(fb, 1)

	var localDecisions int
	for i := 0; i < 20; i++ {
		d := svc.Check(context.Background(), rule(1000), 1)
		if !d.Allowed {
			t.Fatalf("request %d was blocked while Redis was down — traffic must keep flowing", i)
		}
		if d.Mode == ModeLocal {
			localDecisions++
		}
	}
	if localDecisions == 0 {
		t.Fatal("expected decisions to be served locally during the outage")
	}
}

// TestServiceStillCapsTrafficWhenBackendDown is the other half: fail-safe
// must not mean fail-open. The degraded budget still has to hold.
func TestServiceStillCapsTrafficWhenBackendDown(t *testing.T) {
	fb := newFakeBackend()
	fb.down.Store(true)
	svc := NewService(fb, NewLocalBackend(2, 1.0), NewBreaker(1, time.Hour), 20*time.Millisecond)

	allowed := 0
	for i := 0; i < 500; i++ {
		if svc.Check(context.Background(), rule(100), 1).Allowed {
			allowed++
		}
	}
	// 100 limit / 2 instances = 50 for this one.
	if allowed > 50 {
		t.Fatalf("degraded mode admitted %d, want at most 50 — this would overrun the third party's quota", allowed)
	}
	if allowed == 0 {
		t.Fatal("degraded mode admitted nothing — that is a full outage, not a fail-safe")
	}
}

// TestServiceBreakerStopsHammeringDeadBackend proves the latency claim:
// once the circuit opens we stop calling the dead dependency entirely.
func TestServiceBreakerStopsHammeringDeadBackend(t *testing.T) {
	fb := newFakeBackend()
	fb.down.Store(true)
	svc := NewService(fb, NewLocalBackend(1, 1.0), NewBreaker(3, time.Hour), 20*time.Millisecond)

	for i := 0; i < 100; i++ {
		svc.Check(context.Background(), rule(1000), 1)
	}
	if calls := fb.calls.Load(); calls > 3 {
		t.Fatalf("backend was called %d times after failing; the breaker should have stopped at 3", calls)
	}
}

// TestServiceSlowBackendDoesNotBlowLatencyBudget covers the "must not
// take longer than a few milliseconds" requirement under a slow Redis.
func TestServiceSlowBackendDoesNotBlowLatencyBudget(t *testing.T) {
	fb := newFakeBackend()
	fb.delay.Store(int64(2 * time.Second)) // Redis is alive but hung
	svc := NewService(fb, NewLocalBackend(1, 1.0), NewBreaker(2, time.Hour), 25*time.Millisecond)

	start := time.Now()
	for i := 0; i < 50; i++ {
		if d := svc.Check(context.Background(), rule(10_000), 1); !d.Allowed {
			t.Fatal("a hung Redis must not deny traffic")
		}
	}
	elapsed := time.Since(start)

	// Only the first two calls pay the timeout; after that the breaker
	// is open and every check is served from memory.
	if elapsed > 500*time.Millisecond {
		t.Fatalf("50 checks against a hung backend took %v — the timeout+breaker are not bounding latency", elapsed)
	}
}

func TestServiceRecoversWhenBackendReturns(t *testing.T) {
	fb := newFakeBackend()
	fb.down.Store(true)
	svc := NewService(fb, NewLocalBackend(1, 1.0), NewBreaker(2, 30*time.Millisecond), 20*time.Millisecond)

	for i := 0; i < 10; i++ {
		if d := svc.Check(context.Background(), rule(100), 1); d.Mode != ModeLocal {
			t.Fatalf("check %d served in %v mode during outage", i, d.Mode)
		}
	}

	fb.down.Store(false)
	time.Sleep(40 * time.Millisecond) // let the cooldown elapse

	var recovered bool
	for i := 0; i < 5; i++ {
		if svc.Check(context.Background(), rule(100), 1).Mode == ModeGlobal {
			recovered = true
			break
		}
	}
	if !recovered {
		t.Fatal("service never returned to global mode after the backend recovered")
	}
}

// TestServiceRaceConditionMidOutage is the nastiest scenario: Redis flaps
// while many goroutines are checking. The test asserts we neither panic,
// deadlock, nor trip the race detector, and that every request gets a
// decision. Run with -race.
func TestServiceRaceConditionMidOutage(t *testing.T) {
	fb := newFakeBackend()
	svc := newTestService(fb, 3)

	stop := make(chan struct{})
	// Flap the backend up and down underneath the traffic.
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
				fb.down.Store(!fb.down.Load())
				time.Sleep(2 * time.Millisecond)
			}
		}
	}()

	var decisions atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				d := svc.Check(context.Background(), rule(1_000_000), 1)
				if d.Mode != ModeGlobal && d.Mode != ModeLocal {
					t.Errorf("decision with no mode set: %+v", d)
					return
				}
				decisions.Add(1)
			}
		}()
	}
	wg.Wait()
	close(stop)

	if got := decisions.Load(); got != 10_000 {
		t.Fatalf("got %d decisions, want 10000 — some checks were lost", got)
	}
	// Stats must add up: every check is either allowed or denied.
	st := svc.Stats()
	if st.Allowed+st.Denied != 10_000 {
		t.Fatalf("stats allowed+denied = %d, want 10000", st.Allowed+st.Denied)
	}
}

// TestServiceGlobalCountIsExactUnderConcurrency verifies that when the
// authoritative backend is healthy, concurrent checks from many
// "instances" cannot over-admit. This is the property that fixes the
// problem described in the brief (10 instances each assuming the whole
// budget). Run with -race.
func TestServiceGlobalCountIsExactUnderConcurrency(t *testing.T) {
	const limit = 500

	// One shared backend, several Service instances — exactly the
	// production topology, minus the network.
	fb := newFakeBackend()
	instances := make([]*Service, 5)
	for i := range instances {
		instances[i] = newTestService(fb, len(instances))
	}

	var allowed atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			svc := instances[i%len(instances)] // requests land on any instance
			<-start
			for j := 0; j < 40; j++ {
				if svc.Check(context.Background(), rule(limit), 1).Allowed {
					allowed.Add(1)
				}
			}
		}(i)
	}
	close(start)
	wg.Wait()

	if got := allowed.Load(); got != limit {
		t.Fatalf("cluster admitted %d of 2000 requests, want exactly %d", got, limit)
	}
}

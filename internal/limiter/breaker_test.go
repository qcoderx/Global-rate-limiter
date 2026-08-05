package limiter

import (
	"sync"
	"testing"
	"time"
)

func TestBreakerOpensAfterThreshold(t *testing.T) {
	b := NewBreaker(3, time.Second)

	// Below the threshold the circuit stays closed.
	for i := 0; i < 2; i++ {
		if !b.Allow() {
			t.Fatalf("breaker opened early at failure %d", i)
		}
		b.Failure()
	}
	if got := b.State(); got != StateClosed {
		t.Fatalf("state = %v, want closed", got)
	}

	// The third consecutive failure trips it.
	b.Allow()
	b.Failure()
	if got := b.State(); got != StateOpen {
		t.Fatalf("state = %v, want open", got)
	}
	if b.Allow() {
		t.Fatal("open breaker allowed a call")
	}
}

func TestBreakerSuccessResetsFailureCount(t *testing.T) {
	b := NewBreaker(3, time.Second)
	b.Failure()
	b.Failure()
	b.Success() // interleaved success must clear the streak
	b.Failure()
	b.Failure()
	if got := b.State(); got != StateClosed {
		t.Fatalf("state = %v, want closed — failures should not be cumulative across a success", got)
	}
}

func TestBreakerHalfOpenAdmitsExactlyOneProbe(t *testing.T) {
	now := time.Now()
	b := NewBreaker(1, 100*time.Millisecond)
	b.now = func() time.Time { return now }

	b.Failure()
	if b.State() != StateOpen {
		t.Fatal("expected open")
	}

	// Still inside the cooldown.
	if b.Allow() {
		t.Fatal("allowed a call during cooldown")
	}

	// Cooldown elapsed: exactly one caller should get through.
	now = now.Add(150 * time.Millisecond)
	var admitted int
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if b.Allow() {
				mu.Lock()
				admitted++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	if admitted != 1 {
		t.Fatalf("half-open admitted %d probes, want exactly 1", admitted)
	}
}

func TestBreakerHalfOpenFailureReopensImmediately(t *testing.T) {
	now := time.Now()
	b := NewBreaker(5, 50*time.Millisecond)
	b.now = func() time.Time { return now }

	// Trip it.
	for i := 0; i < 5; i++ {
		b.Failure()
	}
	now = now.Add(60 * time.Millisecond)

	if !b.Allow() {
		t.Fatal("expected the half-open probe to be admitted")
	}
	b.Failure() // probe failed

	if got := b.State(); got != StateOpen {
		t.Fatalf("state = %v, want open after a failed probe", got)
	}
	if b.Allow() {
		t.Fatal("cooldown should have restarted after the failed probe")
	}
}

func TestBreakerRecoversOnSuccessfulProbe(t *testing.T) {
	now := time.Now()
	b := NewBreaker(2, 10*time.Millisecond)
	b.now = func() time.Time { return now }

	b.Failure()
	b.Failure()
	now = now.Add(20 * time.Millisecond)

	if !b.Allow() {
		t.Fatal("probe not admitted")
	}
	b.Success()

	if got := b.State(); got != StateClosed {
		t.Fatalf("state = %v, want closed after a successful probe", got)
	}
	if !b.Allow() {
		t.Fatal("closed breaker rejected a call")
	}
}

// TestBreakerConcurrentAccess is a pure race-detector test: hammer every
// method from many goroutines and assert nothing trips the detector.
// Run with -race.
func TestBreakerConcurrentAccess(t *testing.T) {
	b := NewBreaker(10, time.Millisecond)
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 500; j++ {
				if b.Allow() {
					if (id+j)%3 == 0 {
						b.Failure()
					} else {
						b.Success()
					}
				}
				_ = b.State()
			}
		}(i)
	}
	wg.Wait()
}

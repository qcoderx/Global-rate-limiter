package limiter

import (
	"sync"
	"sync/atomic"
	"time"
)

// State of the circuit breaker.
type State int32

const (
	StateClosed   State = iota // normal: calls go to Redis
	StateOpen                  // Redis is considered down: skip it entirely
	StateHalfOpen              // probing: let a single call through to test
)

func (s State) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateOpen:
		return "open"
	default:
		return "half-open"
	}
}

// Breaker is a minimal circuit breaker guarding the Redis call.
//
// Why it matters for latency: when Redis is unreachable, every call
// would otherwise sit until its dial/read timeout expires. At a few
// thousand requests per second that turns a Redis outage into a pile of
// goroutines all waiting ~50ms each. The breaker converts that into an
// immediate, allocation-free "skip Redis" decision so the hot path stays
// in the microsecond range even while the dependency is dead.
//
// Transitions:
//
//	closed  --(failureThreshold consecutive failures)--> open
//	open    --(after cooldown)-->                        half-open
//	half-open --(success)-->  closed
//	half-open --(failure)-->  open (cooldown restarts)
type Breaker struct {
	failureThreshold int
	cooldown         time.Duration

	state    atomic.Int32 // State
	failures atomic.Int64
	openedAt atomic.Int64 // unix nanos

	// probing guards the single half-open trial call.
	mu      sync.Mutex
	probing bool

	now func() time.Time // injectable clock for deterministic tests
}

func NewBreaker(failureThreshold int, cooldown time.Duration) *Breaker {
	if failureThreshold <= 0 {
		failureThreshold = 5
	}
	if cooldown <= 0 {
		cooldown = 2 * time.Second
	}
	return &Breaker{
		failureThreshold: failureThreshold,
		cooldown:         cooldown,
		now:              time.Now,
	}
}

// Allow reports whether the guarded call should be attempted.
// It is lock-free in the common (closed) case.
func (b *Breaker) Allow() bool {
	switch State(b.state.Load()) {
	case StateClosed:
		return true

	case StateOpen:
		// Has the cooldown elapsed? If so, promote to half-open and let
		// exactly one caller through as a probe.
		if b.now().UnixNano()-b.openedAt.Load() < int64(b.cooldown) {
			return false
		}
		b.state.CompareAndSwap(int32(StateOpen), int32(StateHalfOpen))
		fallthrough

	default: // StateHalfOpen
		b.mu.Lock()
		defer b.mu.Unlock()
		if b.probing {
			return false // another goroutine owns the probe
		}
		b.probing = true
		return true
	}
}

// Success records a healthy call and closes the circuit.
func (b *Breaker) Success() {
	b.failures.Store(0)
	if State(b.state.Load()) != StateClosed {
		b.state.Store(int32(StateClosed))
		b.mu.Lock()
		b.probing = false
		b.mu.Unlock()
	}
}

// Failure records a failed call, opening the circuit once the threshold
// of consecutive failures is reached.
func (b *Breaker) Failure() {
	if State(b.state.Load()) == StateHalfOpen {
		// The probe failed — go straight back to open and restart the
		// cooldown rather than waiting for another N failures.
		b.trip()
		return
	}
	if int(b.failures.Add(1)) >= b.failureThreshold {
		b.trip()
	}
}

func (b *Breaker) trip() {
	b.openedAt.Store(b.now().UnixNano())
	b.state.Store(int32(StateOpen))
	b.mu.Lock()
	b.probing = false
	b.mu.Unlock()
}

// State returns the current breaker state (exported for /healthz).
func (b *Breaker) State() State { return State(b.state.Load()) }

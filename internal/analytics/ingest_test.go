package analytics

import (
	"log/slog"
	"io"
	"sync"
	"testing"
	"time"
)

func silentLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// TestRecordIsNonBlockingWhenBufferFull is the guarantee that keeps the
// limiter fast when Postgres is down: recording must never block, even
// with a completely full buffer and no workers draining it.
func TestRecordIsNonBlockingWhenBufferFull(t *testing.T) {
	// No Start() call — nothing is draining the channel.
	in := NewIngester(nil, silentLogger(), Config{BufferSize: 10})

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 10_000; i++ {
			in.Record(Event{TS: time.Now(), ClientID: "c", Resource: "r", EventType: "check"})
		}
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Record blocked when the buffer was full — this would stall the rate limiter")
	}

	st := in.Stats()
	if st.Dropped != 10_000-10 {
		t.Fatalf("dropped = %d, want %d (buffer holds 10)", st.Dropped, 10_000-10)
	}
	if st.Buffered != 10 {
		t.Fatalf("buffered = %d, want 10", st.Buffered)
	}
}

// TestRecordConcurrent is a race-detector test over the ingest counters.
// Run with -race.
func TestRecordConcurrent(t *testing.T) {
	in := NewIngester(nil, silentLogger(), Config{BufferSize: 1000})

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 1000; j++ {
				in.Record(Event{TS: time.Now(), ClientID: "c", Resource: "r", EventType: "check"})
			}
			_ = in.Stats()
		}()
	}
	wg.Wait()

	st := in.Stats()
	if got := st.Dropped + int64(st.Buffered); got != 50_000 {
		t.Fatalf("dropped+buffered = %d, want 50000 — events were lost without being counted", got)
	}
}

// BenchmarkRecord measures the cost the hot path actually pays to log an
// event. It must be far below the millisecond budget of a limit check.
func BenchmarkRecord(b *testing.B) {
	in := NewIngester(nil, silentLogger(), Config{BufferSize: 1 << 20})
	e := Event{TS: time.Now(), ClientID: "c", Resource: "r", EventType: "check", Allowed: true, Mode: "global"}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			in.Record(e)
		}
	})
}

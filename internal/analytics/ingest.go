// Package analytics records every decision for billing and dashboards
// WITHOUT slowing the limiter down.
//
// The rule this package is built around: the hot path must never wait on
// Postgres. Recording an event is a non-blocking send on a buffered
// channel — a few hundred nanoseconds. Background workers drain the
// channel, batch events, and write them with COPY.
//
// If the buffer fills (Postgres down, or a traffic spike), events are
// DROPPED and counted, not blocked on. Losing analytics rows is an
// acceptable degradation; adding milliseconds to every rate limit check
// is not. The drop counter is exported so the loss is visible rather
// than silent.
package analytics

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Event is one recorded decision or outcome.
type Event struct {
	TS        time.Time
	ClientID  string
	Resource  string
	EventType string // "check" (limiter decision) or "outcome" (upstream result)
	Allowed   bool
	Mode      string // "global" | "local"
	Status    int    // upstream HTTP status, outcome events only
	LatencyUS int    // upstream latency in microseconds, outcome events only
	Instance  string
}

// Ingester buffers events and flushes them to Postgres in batches.
type Ingester struct {
	db  *pgxpool.Pool
	log *slog.Logger
	ch  chan Event

	batchSize int
	flushIval time.Duration

	dropped  atomic.Int64
	written  atomic.Int64
	failures atomic.Int64

	wg sync.WaitGroup
}

type Config struct {
	BufferSize  int
	Workers     int
	BatchSize   int
	FlushPeriod time.Duration
}

func NewIngester(db *pgxpool.Pool, log *slog.Logger, cfg Config) *Ingester {
	if cfg.BufferSize <= 0 {
		cfg.BufferSize = 100_000
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 1000
	}
	if cfg.FlushPeriod <= 0 {
		cfg.FlushPeriod = time.Second
	}
	return &Ingester{
		db:        db,
		log:       log,
		ch:        make(chan Event, cfg.BufferSize),
		batchSize: cfg.BatchSize,
		flushIval: cfg.FlushPeriod,
	}
}

// Record enqueues an event. Non-blocking by construction: the default
// branch fires the instant the buffer is full, so a stalled database can
// never apply back-pressure to the limiter.
func (i *Ingester) Record(e Event) {
	select {
	case i.ch <- e:
	default:
		i.dropped.Add(1)
	}
}

// Start launches the drain workers.
func (i *Ingester) Start(ctx context.Context, workers int) {
	if workers <= 0 {
		workers = 2
	}
	for w := 0; w < workers; w++ {
		i.wg.Add(1)
		go func() {
			defer i.wg.Done()
			i.loop(ctx)
		}()
	}
}

// loop accumulates events until the batch is full or the timer fires,
// whichever comes first. Batching by size keeps throughput high; batching
// by time keeps latency-to-dashboard bounded on a quiet system.
func (i *Ingester) loop(ctx context.Context) {
	batch := make([]Event, 0, i.batchSize)
	t := time.NewTicker(i.flushIval)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			// Drain whatever is still buffered so a graceful shutdown
			// does not throw away billable events.
			for {
				select {
				case e := <-i.ch:
					batch = append(batch, e)
					if len(batch) >= i.batchSize {
						i.flush(context.Background(), batch)
						batch = batch[:0]
					}
				default:
					i.flush(context.Background(), batch)
					return
				}
			}

		case e := <-i.ch:
			batch = append(batch, e)
			if len(batch) >= i.batchSize {
				i.flush(ctx, batch)
				batch = batch[:0]
			}

		case <-t.C:
			if len(batch) > 0 {
				i.flush(ctx, batch)
				batch = batch[:0]
			}
		}
	}
}

// flush writes a batch with COPY, which is an order of magnitude faster
// than individual INSERTs at this volume.
func (i *Ingester) flush(ctx context.Context, batch []Event) {
	if len(batch) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	_, err := i.db.CopyFrom(ctx,
		pgx.Identifier{"request_events"},
		[]string{"ts", "client_id", "resource", "event_type", "allowed", "mode", "status_code", "latency_us", "instance"},
		pgx.CopyFromSlice(len(batch), func(n int) ([]any, error) {
			e := batch[n]
			return []any{e.TS, e.ClientID, e.Resource, e.EventType, e.Allowed, e.Mode, e.Status, e.LatencyUS, e.Instance}, nil
		}),
	)
	if err != nil {
		// The batch is lost. We deliberately do not retry forever or
		// re-queue: that would grow memory during a long outage and
		// eventually take the limiter down with the database.
		i.failures.Add(1)
		i.dropped.Add(int64(len(batch)))
		i.log.Error("analytics flush failed, batch dropped", "events", len(batch), "err", err)
		return
	}
	i.written.Add(int64(len(batch)))
}

// Stop waits for workers to drain (call after cancelling their context).
func (i *Ingester) Stop() { i.wg.Wait() }

type IngestStats struct {
	Buffered int   `json:"buffered"`
	Capacity int   `json:"capacity"`
	Written  int64 `json:"written"`
	Dropped  int64 `json:"dropped"`
	Failures int64 `json:"flush_failures"`
}

func (i *Ingester) Stats() IngestStats {
	return IngestStats{
		Buffered: len(i.ch),
		Capacity: cap(i.ch),
		Written:  i.written.Load(),
		Dropped:  i.dropped.Load(),
		Failures: i.failures.Load(),
	}
}

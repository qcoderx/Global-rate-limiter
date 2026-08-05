package analytics

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Roller compacts raw request_events into per-minute buckets.
//
// Why pre-aggregate: the dashboard asks for "the last 30 days" with
// filters and trend graphs. Scanning tens of millions of raw rows per
// page load would be slow and would put the analytics workload in
// competition with the ingest workload. Rolling up once, incrementally,
// turns every dashboard query into a scan of at most ~43k narrow rows
// per client/resource, which Postgres answers in milliseconds.
//
// Raw events are still kept (for audit and billing disputes) and pruned
// on a retention schedule.
type Roller struct {
	db        *pgxpool.Pool
	log       *slog.Logger
	interval  time.Duration
	retention time.Duration // how long raw events are kept
}

func NewRoller(db *pgxpool.Pool, log *slog.Logger, interval, retention time.Duration) *Roller {
	if interval <= 0 {
		interval = 30 * time.Second
	}
	if retention <= 0 {
		retention = 7 * 24 * time.Hour
	}
	return &Roller{db: db, log: log, interval: interval, retention: retention}
}

func (r *Roller) Run(ctx context.Context) {
	t := time.NewTicker(r.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := r.once(ctx); err != nil {
				r.log.Warn("rollup failed", "err", err)
			}
		}
	}
}

func (r *Roller) once(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()

	conn, err := r.db.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()

	// Every cluster instance runs this loop, but only one should do the
	// work. A Postgres advisory lock is the cheapest possible leader
	// election here — no extra coordination service, and the lock is
	// released automatically if the holder dies.
	var got bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock(778001)`).Scan(&got); err != nil {
		return err
	}
	if !got {
		return nil // another instance is rolling up
	}
	defer conn.Exec(context.Background(), `SELECT pg_advisory_unlock(778001)`)

	// The aggregate and the watermark advance must be one atomic unit.
	// Without the transaction, an INSERT that commits followed by a
	// failed UPDATE would re-aggregate the same window on the next tick,
	// and because the conflict clause ADDS, every count would be
	// inflated. Billing data must not double-count.
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background()) // no-op once committed

	// Watermark: the last minute already aggregated. Everything strictly
	// after it and before the current (still-filling) minute is fair game.
	var watermark time.Time
	if err := tx.QueryRow(ctx,
		`SELECT value FROM analytics_watermark WHERE name = 'usage_1m'`).Scan(&watermark); err != nil {
		return err
	}

	// Compute the upper boundary ONCE and reuse it for both the
	// aggregate and the watermark advance.
	//
	// Evaluating now() separately in each statement is a subtle data
	// loss bug: if a minute boundary falls between the two, the INSERT
	// consumes up to 13:59:00 while the watermark jumps to 14:00:00, and
	// every event in that minute is skipped forever.
	var boundary time.Time
	if err := tx.QueryRow(ctx, `SELECT date_trunc('minute', now())`).Scan(&boundary); err != nil {
		return err
	}

	// The in-progress minute is excluded, so a bucket is never written
	// while it is still filling.
	tag, err := tx.Exec(ctx, `
		INSERT INTO usage_1m (bucket, client_id, resource, allowed_count, denied_count,
		                      degraded_count, latency_sum_us, latency_count, latency_max_us)
		SELECT date_trunc('minute', ts)                                             AS bucket,
		       client_id,
		       resource,
		       count(*) FILTER (WHERE event_type = 'check' AND allowed)             AS allowed_count,
		       count(*) FILTER (WHERE event_type = 'check' AND NOT allowed)         AS denied_count,
		       count(*) FILTER (WHERE event_type = 'check' AND mode = 'local')      AS degraded_count,
		       coalesce(sum(latency_us) FILTER (WHERE event_type = 'outcome'), 0)   AS latency_sum_us,
		       count(*) FILTER (WHERE event_type = 'outcome')                       AS latency_count,
		       coalesce(max(latency_us) FILTER (WHERE event_type = 'outcome'), 0)   AS latency_max_us
		FROM request_events
		WHERE ts > $1
		  AND ts < $2
		GROUP BY 1, 2, 3
		ON CONFLICT (bucket, client_id, resource) DO UPDATE SET
		    allowed_count  = usage_1m.allowed_count  + EXCLUDED.allowed_count,
		    denied_count   = usage_1m.denied_count   + EXCLUDED.denied_count,
		    degraded_count = usage_1m.degraded_count + EXCLUDED.degraded_count,
		    latency_sum_us = usage_1m.latency_sum_us + EXCLUDED.latency_sum_us,
		    latency_count  = usage_1m.latency_count  + EXCLUDED.latency_count,
		    latency_max_us = greatest(usage_1m.latency_max_us, EXCLUDED.latency_max_us)`,
		watermark, boundary)
	if err != nil {
		return err
	}

	// Advance the watermark to exactly the boundary we just consumed.
	if _, err := tx.Exec(ctx, `
		UPDATE analytics_watermark SET value = $1 WHERE name = 'usage_1m'`,
		boundary); err != nil {
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return err
	}

	if tag.RowsAffected() > 0 {
		r.log.Debug("rollup applied", "buckets", tag.RowsAffected())
	}

	// Retention: drop raw events we have already aggregated.
	if _, err := conn.Exec(ctx,
		`DELETE FROM request_events WHERE ts < now() - $1::interval`,
		r.retention.String()); err != nil {
		r.log.Warn("retention prune failed", "err", err)
	}
	return nil
}

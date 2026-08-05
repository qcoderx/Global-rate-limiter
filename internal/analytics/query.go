package analytics

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Querier serves the dashboard. Everything here reads the pre-aggregated
// usage_1m table, never raw events, so a heavy dashboard user cannot
// affect ingest throughput.
type Querier struct{ db *pgxpool.Pool }

func NewQuerier(db *pgxpool.Pool) *Querier { return &Querier{db: db} }

// Filter is the set of dashboard filters. Zero values mean "no filter".
type Filter struct {
	ClientID string
	Resource string // "" = all resources
	Days     int    // look-back window: 10, 15, 30, ...
	Bucket   string // "minute" | "hour" | "day"

	// MinAvgLatencyMS keeps only buckets whose average upstream response
	// time is at least this — "show me when the provider got slow".
	MinAvgLatencyMS float64
	// OnlyDegraded keeps only buckets that contain degraded (local-mode)
	// decisions — "show me when we were running without Redis".
	OnlyDegraded bool
}

// Normalize applies defaults and clamps to safe ranges. Called before
// any SQL is built so untrusted query params can never reach the query.
func (f *Filter) Normalize() error {
	if strings.TrimSpace(f.ClientID) == "" {
		return fmt.Errorf("client_id is required")
	}
	if f.Days <= 0 {
		f.Days = 30
	}
	if f.Days > 365 {
		f.Days = 365
	}
	switch f.Bucket {
	case "minute", "hour", "day":
	case "":
		// Pick a sensible granularity for the range so the graph never
		// tries to render 43k points.
		switch {
		case f.Days <= 1:
			f.Bucket = "minute"
		case f.Days <= 15:
			f.Bucket = "hour"
		default:
			f.Bucket = "day"
		}
	default:
		return fmt.Errorf("bucket must be one of: minute, hour, day")
	}
	return nil
}

// Point is one row of the trend graph.
type Point struct {
	Bucket       time.Time `json:"bucket"`
	Allowed      int64     `json:"allowed"`
	Denied       int64     `json:"denied"`
	Degraded     int64     `json:"degraded"`
	AvgLatencyMS float64   `json:"avg_latency_ms"`
	MaxLatencyMS float64   `json:"max_latency_ms"`
}

// Series runs the trend query.
//
// Note the parameterisation: `f.Bucket` is validated against a fixed
// allow-list in Normalize before being interpolated, because Postgres
// does not accept a bind parameter for date_trunc's field argument.
// Every other value is a bind parameter.
func (q *Querier) Series(ctx context.Context, f Filter) ([]Point, error) {
	if err := f.Normalize(); err != nil {
		return nil, err
	}

	args := []any{f.ClientID, fmt.Sprintf("%d days", f.Days)}
	where := []string{"client_id = $1", "bucket >= now() - $2::interval"}

	if f.Resource != "" {
		args = append(args, f.Resource)
		where = append(where, fmt.Sprintf("resource = $%d", len(args)))
	}

	having := []string{}
	if f.MinAvgLatencyMS > 0 {
		args = append(args, f.MinAvgLatencyMS*1000) // ms -> us
		having = append(having, fmt.Sprintf(
			"sum(latency_sum_us)::float8 / nullif(sum(latency_count),0) >= $%d", len(args)))
	}
	if f.OnlyDegraded {
		having = append(having, "sum(degraded_count) > 0")
	}

	sql := fmt.Sprintf(`
		SELECT date_trunc('%s', bucket)                                        AS b,
		       sum(allowed_count)                                              AS allowed,
		       sum(denied_count)                                               AS denied,
		       sum(degraded_count)                                             AS degraded,
		       coalesce(sum(latency_sum_us)::float8 / nullif(sum(latency_count),0), 0) / 1000 AS avg_ms,
		       coalesce(max(latency_max_us), 0)::float8 / 1000                 AS max_ms
		FROM usage_1m
		WHERE %s
		GROUP BY 1
		%s
		ORDER BY 1`,
		f.Bucket,
		strings.Join(where, " AND "),
		havingClause(having),
	)

	rows, err := q.db.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []Point{}
	for rows.Next() {
		var p Point
		if err := rows.Scan(&p.Bucket, &p.Allowed, &p.Denied, &p.Degraded, &p.AvgLatencyMS, &p.MaxLatencyMS); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func havingClause(h []string) string {
	if len(h) == 0 {
		return ""
	}
	return "HAVING " + strings.Join(h, " AND ")
}

// Summary is the headline row of the dashboard.
type Summary struct {
	Allowed      int64   `json:"allowed"`
	Denied       int64   `json:"denied"`
	Degraded     int64   `json:"degraded"`
	RejectRate   float64 `json:"reject_rate"`
	AvgLatencyMS float64 `json:"avg_latency_ms"`
	MaxLatencyMS float64 `json:"max_latency_ms"`
}

func (q *Querier) Summary(ctx context.Context, f Filter) (Summary, error) {
	if err := f.Normalize(); err != nil {
		return Summary{}, err
	}

	args := []any{f.ClientID, fmt.Sprintf("%d days", f.Days)}
	where := []string{"client_id = $1", "bucket >= now() - $2::interval"}
	if f.Resource != "" {
		args = append(args, f.Resource)
		where = append(where, fmt.Sprintf("resource = $%d", len(args)))
	}

	var s Summary
	err := q.db.QueryRow(ctx, `
		SELECT coalesce(sum(allowed_count),0),
		       coalesce(sum(denied_count),0),
		       coalesce(sum(degraded_count),0),
		       coalesce(sum(latency_sum_us)::float8 / nullif(sum(latency_count),0), 0) / 1000,
		       coalesce(max(latency_max_us),0)::float8 / 1000
		FROM usage_1m WHERE `+strings.Join(where, " AND "),
		args...,
	).Scan(&s.Allowed, &s.Denied, &s.Degraded, &s.AvgLatencyMS, &s.MaxLatencyMS)
	if err != nil {
		return Summary{}, err
	}
	if total := s.Allowed + s.Denied; total > 0 {
		s.RejectRate = float64(s.Denied) / float64(total)
	}
	return s, nil
}

// ResourceRow breaks usage down per third-party resource.
type ResourceRow struct {
	Resource     string  `json:"resource"`
	Allowed      int64   `json:"allowed"`
	Denied       int64   `json:"denied"`
	AvgLatencyMS float64 `json:"avg_latency_ms"`
}

func (q *Querier) ByResource(ctx context.Context, f Filter) ([]ResourceRow, error) {
	if err := f.Normalize(); err != nil {
		return nil, err
	}
	rows, err := q.db.Query(ctx, `
		SELECT resource,
		       sum(allowed_count),
		       sum(denied_count),
		       coalesce(sum(latency_sum_us)::float8 / nullif(sum(latency_count),0), 0) / 1000
		FROM usage_1m
		WHERE client_id = $1 AND bucket >= now() - $2::interval
		GROUP BY resource
		ORDER BY sum(allowed_count) + sum(denied_count) DESC`,
		f.ClientID, fmt.Sprintf("%d days", f.Days))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []ResourceRow{}
	for rows.Next() {
		var r ResourceRow
		if err := rows.Scan(&r.Resource, &r.Allowed, &r.Denied, &r.AvgLatencyMS); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// Package rules owns client limit configuration.
//
// Configuration lives in Postgres (durable, editable via the admin API)
// but the hot path must never touch Postgres. So the whole rule set is
// held in an immutable in-memory snapshot swapped atomically by a
// background refresher. A lookup is one map read — no lock, no I/O.
//
// The rule set is small by nature (clients x resources), so keeping all
// of it resident is trivial even at tens of thousands of entries.
package rules

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vegait/ratelimiter/internal/limiter"
)

// Store holds the current snapshot and refreshes it from Postgres.
type Store struct {
	db      *pgxpool.Pool
	log     *slog.Logger
	snap    atomic.Pointer[snapshot]
	refresh time.Duration

	// defaultRule applies when a client has no explicit rule for a
	// resource. Without it, an unconfigured resource would either be
	// unlimited (dangerous) or blocked (breaks onboarding).
	defaultLimit  int
	defaultWindow time.Duration
}

type snapshot struct {
	rules   map[string]limiter.Rule // key: clientID|resource
	clients map[string]Client       // key: clientID
	byKey   map[string]Client       // key: api_key — O(1) auth on the hot path
	loadedAt time.Time
}

// Client is an API consumer of this service.
type Client struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	APIKey string `json:"-"` // never serialised back out
	Active bool   `json:"active"`
}

// RuleView is the JSON shape of a rule for the admin API / dashboard.
type RuleView struct {
	ClientID      string `json:"client_id"`
	Resource      string `json:"resource"`
	Limit         int    `json:"limit"`
	WindowSeconds int    `json:"window_seconds"`
}

func NewStore(db *pgxpool.Pool, log *slog.Logger, refresh time.Duration, defLimit int, defWindow time.Duration) *Store {
	if refresh <= 0 {
		refresh = 10 * time.Second
	}
	s := &Store{db: db, log: log, refresh: refresh, defaultLimit: defLimit, defaultWindow: defWindow}
	s.snap.Store(&snapshot{rules: map[string]limiter.Rule{}, clients: map[string]Client{}, byKey: map[string]Client{}})
	return s
}

func key(clientID, resource string) string { return clientID + "|" + resource }

// Lookup returns the effective rule for a (client, resource) pair.
// Hot path: single atomic load plus map reads.
func (s *Store) Lookup(clientID, resource string) limiter.Rule {
	snap := s.snap.Load()

	if r, ok := snap.rules[key(clientID, resource)]; ok {
		return r
	}
	// A client-wide rule ("*" resource) lets an operator cap a client
	// across every third party with one row.
	if r, ok := snap.rules[key(clientID, "*")]; ok {
		r.Resource = resource
		return r
	}
	return limiter.Rule{
		ClientID: clientID,
		Resource: resource,
		Limit:    s.defaultLimit,
		Window:   s.defaultWindow,
	}
}

// Authenticate resolves an API key to a client. Served from a
// pre-built api_key -> client index in the snapshot, so it is a single
// O(1) map lookup on the hot path regardless of how many clients exist.
func (s *Store) Authenticate(apiKey string) (Client, bool) {
	if apiKey == "" {
		return Client{}, false
	}
	c, ok := s.snap.Load().byKey[apiKey]
	if !ok || !c.Active {
		return Client{}, false
	}
	return c, true
}

func (s *Store) Client(id string) (Client, bool) {
	c, ok := s.snap.Load().clients[id]
	return c, ok
}

func (s *Store) Clients() []Client {
	snap := s.snap.Load()
	out := make([]Client, 0, len(snap.clients))
	for _, c := range snap.clients {
		out = append(out, c)
	}
	return out
}

func (s *Store) Rules() []RuleView {
	snap := s.snap.Load()
	out := make([]RuleView, 0, len(snap.rules))
	for _, r := range snap.rules {
		out = append(out, RuleView{r.ClientID, r.Resource, r.Limit, int(r.Window.Seconds())})
	}
	return out
}

// Reload pulls the full configuration and swaps the snapshot in one go.
// A partial failure leaves the previous snapshot in place — stale config
// is much better than no config.
func (s *Store) Reload(ctx context.Context) error {
	next := &snapshot{
		rules:    make(map[string]limiter.Rule),
		clients:  make(map[string]Client),
		byKey:    make(map[string]Client),
		loadedAt: time.Now(),
	}

	rows, err := s.db.Query(ctx, `SELECT id, name, api_key, active FROM clients`)
	if err != nil {
		return fmt.Errorf("load clients: %w", err)
	}
	for rows.Next() {
		var c Client
		if err := rows.Scan(&c.ID, &c.Name, &c.APIKey, &c.Active); err != nil {
			rows.Close()
			return err
		}
		next.clients[c.ID] = c
		if c.APIKey != "" {
			next.byKey[c.APIKey] = c
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}

	rows, err = s.db.Query(ctx, `SELECT client_id, resource, max_requests, window_seconds FROM rate_limits`)
	if err != nil {
		return fmt.Errorf("load rules: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var r limiter.Rule
		var win int
		if err := rows.Scan(&r.ClientID, &r.Resource, &r.Limit, &win); err != nil {
			return err
		}
		r.Window = time.Duration(win) * time.Second
		next.rules[key(r.ClientID, r.Resource)] = r
	}
	if err := rows.Err(); err != nil {
		return err
	}

	s.snap.Store(next)
	return nil
}

// Run refreshes the snapshot periodically until ctx is cancelled.
// Config edits therefore propagate to every cluster instance within one
// refresh interval without any inter-instance coordination.
func (s *Store) Run(ctx context.Context) {
	t := time.NewTicker(s.refresh)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := s.Reload(ctx); err != nil {
				// Non-fatal by design: keep serving the old snapshot.
				s.log.Warn("rules reload failed, serving stale snapshot", "err", err)
			}
		}
	}
}

// --- admin writes ------------------------------------------------------

func (s *Store) UpsertClient(ctx context.Context, c Client) error {
	if strings.TrimSpace(c.ID) == "" {
		return fmt.Errorf("client id required")
	}
	_, err := s.db.Exec(ctx, `
		INSERT INTO clients (id, name, api_key, active) VALUES ($1,$2,$3,$4)
		ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name,
		                               api_key = EXCLUDED.api_key,
		                               active = EXCLUDED.active`,
		c.ID, c.Name, c.APIKey, c.Active)
	if err != nil {
		return err
	}
	return s.Reload(ctx) // make the change visible on this instance now
}

func (s *Store) UpsertRule(ctx context.Context, v RuleView) error {
	if v.Limit <= 0 || v.WindowSeconds <= 0 {
		return fmt.Errorf("limit and window_seconds must be positive")
	}
	_, err := s.db.Exec(ctx, `
		INSERT INTO rate_limits (client_id, resource, max_requests, window_seconds)
		VALUES ($1,$2,$3,$4)
		ON CONFLICT (client_id, resource) DO UPDATE SET max_requests  = EXCLUDED.max_requests,
		                                                window_seconds = EXCLUDED.window_seconds`,
		v.ClientID, v.Resource, v.Limit, v.WindowSeconds)
	if err != nil {
		return err
	}
	return s.Reload(ctx)
}

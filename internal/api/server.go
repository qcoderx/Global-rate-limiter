// Package api exposes the HTTP surface: the hot-path check endpoint, the
// analytics/dashboard endpoints, and the admin configuration endpoints.
package api

import (
	"context"
	"embed"
	"encoding/json"
	"io/fs"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/vegait/ratelimiter/internal/analytics"
	"github.com/vegait/ratelimiter/internal/limiter"
	"github.com/vegait/ratelimiter/internal/rules"
)

// webFS holds the dashboard. Embedding it means the container ships one
// static binary with no asset volume to mount.
//
//go:embed web
var webFS embed.FS

type Server struct {
	svc      *limiter.Service
	rules    *rules.Store
	ingest   *analytics.Ingester
	query    *analytics.Querier
	log      *slog.Logger
	instance string
	adminTok string
}

func NewServer(svc *limiter.Service, rs *rules.Store, in *analytics.Ingester, q *analytics.Querier,
	log *slog.Logger, instance, adminToken string) *Server {
	return &Server{svc: svc, rules: rs, ingest: in, query: q, log: log, instance: instance, adminTok: adminToken}
}

func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()

	// --- hot path ---
	mux.HandleFunc("POST /v1/check", s.handleCheck)
	mux.HandleFunc("POST /v1/report", s.handleReport)

	// --- client-facing reads ---
	mux.HandleFunc("GET /v1/limits", s.handleLimits)
	mux.HandleFunc("GET /v1/usage/live", s.handleLive)
	mux.HandleFunc("GET /v1/analytics/series", s.handleSeries)
	mux.HandleFunc("GET /v1/analytics/summary", s.handleSummary)
	mux.HandleFunc("GET /v1/analytics/resources", s.handleResources)

	// --- admin ---
	mux.HandleFunc("GET /admin/clients", s.admin(s.handleListClients))
	mux.HandleFunc("POST /admin/clients", s.admin(s.handleUpsertClient))
	mux.HandleFunc("GET /admin/limits", s.admin(s.handleListRules))
	mux.HandleFunc("POST /admin/limits", s.admin(s.handleUpsertRule))

	// --- ops ---
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /readyz", s.handleReady)
	mux.HandleFunc("GET /metrics", s.handleMetrics)

	// --- dashboard ---
	sub, _ := fs.Sub(webFS, "web")
	mux.Handle("/", http.FileServer(http.FS(sub)))

	return withCORS(mux)
}

// --- hot path ---------------------------------------------------------

type checkRequest struct {
	Resource string `json:"resource"`
	Cost     int    `json:"cost"` // optional, defaults to 1
	// ClientID is honoured only for admin-token callers (e.g. a gateway
	// checking on behalf of many clients). Normal callers are identified
	// by their API key.
	ClientID string `json:"client_id"`
}

type checkResponse struct {
	Allowed      bool   `json:"allowed"`
	ClientID     string `json:"client_id"`
	Resource     string `json:"resource"`
	Limit        int    `json:"limit"`
	Remaining    int    `json:"remaining"`
	Used         int    `json:"used"`
	RetryAfterMS int64  `json:"retry_after_ms"`
	Mode         string `json:"mode"`
	CheckUS      int64  `json:"check_us"` // how long the decision took
	Instance     string `json:"instance"`
}

// handleCheck is the endpoint everything else exists to support.
//
// Ordering matters: authenticate (in-memory), look up the rule
// (in-memory), decide (one Redis round trip), respond. Analytics is
// recorded after the response is written to the buffer — it never
// contributes to the caller's latency.
func (s *Server) handleCheck(w http.ResponseWriter, r *http.Request) {
	var req checkRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<10)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}

	clientID, ok := s.identify(r, req.ClientID)
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unknown or inactive API key")
		return
	}
	if strings.TrimSpace(req.Resource) == "" {
		writeErr(w, http.StatusBadRequest, "resource is required")
		return
	}
	cost := req.Cost
	if cost <= 0 {
		cost = 1
	}

	rule := s.rules.Lookup(clientID, req.Resource)
	d := s.svc.Check(r.Context(), rule, cost)

	// Standard rate limit headers so callers can back off without
	// parsing the body.
	h := w.Header()
	h.Set("X-RateLimit-Limit", strconv.Itoa(d.Limit))
	h.Set("X-RateLimit-Remaining", strconv.Itoa(d.Remaining))
	h.Set("X-RateLimit-Mode", string(d.Mode))
	if !d.Allowed {
		h.Set("Retry-After", strconv.Itoa(int(d.RetryAfter.Seconds()+1)))
	}

	status := http.StatusOK
	if !d.Allowed {
		status = http.StatusTooManyRequests
	}
	writeJSON(w, status, checkResponse{
		Allowed:      d.Allowed,
		ClientID:     clientID,
		Resource:     req.Resource,
		Limit:        d.Limit,
		Remaining:    d.Remaining,
		Used:         d.Used,
		RetryAfterMS: d.RetryAfter.Milliseconds(),
		Mode:         string(d.Mode),
		CheckUS:      d.Latency.Microseconds(),
		Instance:     s.instance,
	})

	// Fire-and-forget. The brief requires every approved request to be
	// logged; we log denials too, since a client's 429 rate is exactly
	// what the dashboard needs to show.
	s.ingest.Record(analytics.Event{
		TS:        time.Now(),
		ClientID:  clientID,
		Resource:  req.Resource,
		EventType: "check",
		Allowed:   d.Allowed,
		Mode:      string(d.Mode),
		Instance:  s.instance,
	})
}

type reportRequest struct {
	Resource  string  `json:"resource"`
	Status    int     `json:"status"`     // third party's HTTP status
	LatencyMS float64 `json:"latency_ms"` // third party's response time
	ClientID  string  `json:"client_id"`
}

// handleReport records what actually happened upstream after a request
// was approved. This is how the dashboard gets "average response time"
// without the limiter ever proxying traffic — the limiter stays a pure
// decision service.
func (s *Server) handleReport(w http.ResponseWriter, r *http.Request) {
	var req reportRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<10)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	clientID, ok := s.identify(r, req.ClientID)
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unknown or inactive API key")
		return
	}
	if strings.TrimSpace(req.Resource) == "" {
		writeErr(w, http.StatusBadRequest, "resource is required")
		return
	}

	s.ingest.Record(analytics.Event{
		TS:        time.Now(),
		ClientID:  clientID,
		Resource:  req.Resource,
		EventType: "outcome",
		Allowed:   req.Status < 400,
		Mode:      "global",
		Status:    req.Status,
		LatencyUS: int(req.LatencyMS * 1000),
		Instance:  s.instance,
	})
	w.WriteHeader(http.StatusAccepted)
}

// --- reads ------------------------------------------------------------

func (s *Server) handleLimits(w http.ResponseWriter, r *http.Request) {
	clientID, ok := s.identify(r, r.URL.Query().Get("client_id"))
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unknown or inactive API key")
		return
	}
	out := []rules.RuleView{}
	for _, rv := range s.rules.Rules() {
		if rv.ClientID == clientID {
			out = append(out, rv)
		}
	}
	writeJSON(w, http.StatusOK, out)
}

// handleLive reads current consumption straight from Redis with cost 0,
// so the dashboard's "right now" gauge reflects the true cluster state
// rather than the (up to one minute stale) rollup.
func (s *Server) handleLive(w http.ResponseWriter, r *http.Request) {
	clientID, ok := s.identify(r, r.URL.Query().Get("client_id"))
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unknown or inactive API key")
		return
	}
	resource := r.URL.Query().Get("resource")
	if resource == "" {
		writeErr(w, http.StatusBadRequest, "resource is required")
		return
	}

	rule := s.rules.Lookup(clientID, resource)
	peeker, ok := s.svc.Primary().(interface {
		Peek(context.Context, limiter.Rule, time.Time) (int, error)
	})
	if !ok {
		writeErr(w, http.StatusNotImplemented, "backend does not support peek")
		return
	}
	used, err := peeker.Peek(r.Context(), rule, time.Now())
	if err != nil {
		// Redis down: report it honestly instead of inventing a number.
		writeJSON(w, http.StatusOK, map[string]any{
			"resource": resource, "limit": rule.Limit, "available": false,
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"resource":       resource,
		"limit":          rule.Limit,
		"window_seconds": int(rule.Window.Seconds()),
		"used":           used,
		"remaining":      max(0, rule.Limit-used),
		"available":      true,
	})
}

func (s *Server) handleSeries(w http.ResponseWriter, r *http.Request) {
	clientID, ok := s.identify(r, r.URL.Query().Get("client_id"))
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unknown or inactive API key")
		return
	}
	f := s.filterFrom(r, clientID)
	pts, err := s.query.Series(r.Context(), f)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, pts)
}

func (s *Server) handleSummary(w http.ResponseWriter, r *http.Request) {
	clientID, ok := s.identify(r, r.URL.Query().Get("client_id"))
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unknown or inactive API key")
		return
	}
	sum, err := s.query.Summary(r.Context(), s.filterFrom(r, clientID))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, sum)
}

func (s *Server) handleResources(w http.ResponseWriter, r *http.Request) {
	clientID, ok := s.identify(r, r.URL.Query().Get("client_id"))
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unknown or inactive API key")
		return
	}
	rows, err := s.query.ByResource(r.Context(), s.filterFrom(r, clientID))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, rows)
}

// filterFrom translates dashboard query params into a validated Filter.
func (s *Server) filterFrom(r *http.Request, clientID string) analytics.Filter {
	q := r.URL.Query()
	days, _ := strconv.Atoi(q.Get("days"))
	minLat, _ := strconv.ParseFloat(q.Get("min_avg_latency_ms"), 64)
	return analytics.Filter{
		ClientID:        clientID,
		Resource:        q.Get("resource"),
		Days:            days,
		Bucket:          q.Get("bucket"),
		MinAvgLatencyMS: minLat,
		OnlyDegraded:    q.Get("only_degraded") == "true",
	}
}

// --- admin ------------------------------------------------------------

func (s *Server) admin(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Admin-Token") != s.adminTok {
			writeErr(w, http.StatusForbidden, "admin token required")
			return
		}
		next(w, r)
	}
}

func (s *Server) handleListClients(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.rules.Clients())
}

func (s *Server) handleUpsertClient(w http.ResponseWriter, r *http.Request) {
	var body struct {
		ID     string `json:"id"`
		Name   string `json:"name"`
		APIKey string `json:"api_key"`
		Active *bool  `json:"active"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	active := true
	if body.Active != nil {
		active = *body.Active
	}
	if err := s.rules.UpsertClient(r.Context(), rules.Client{
		ID: body.ID, Name: body.Name, APIKey: body.APIKey, Active: active,
	}); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleListRules(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.rules.Rules())
}

func (s *Server) handleUpsertRule(w http.ResponseWriter, r *http.Request) {
	var v rules.RuleView
	if err := json.NewDecoder(r.Body).Decode(&v); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if err := s.rules.UpsertRule(r.Context(), v); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// --- ops --------------------------------------------------------------

// handleHealth is the liveness probe: the process is up and serving.
// It intentionally ignores Redis — an instance running in degraded mode
// is still doing its job and must not be killed by the orchestrator.
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"status":   "ok",
		"instance": s.instance,
		"limiter":  s.svc.Stats(),
	})
}

// handleReady reports dependency health for humans and dashboards. It
// still returns 200 while Redis is down, for the same reason as above;
// the payload carries the detail.
func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 500*time.Millisecond)
	defer cancel()
	writeJSON(w, http.StatusOK, map[string]any{
		"redis_reachable": s.svc.Healthy(ctx),
		"breaker":         s.svc.Stats().Breaker,
		"analytics":       s.ingest.Stats(),
		"instance":        s.instance,
	})
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"instance":  s.instance,
		"limiter":   s.svc.Stats(),
		"analytics": s.ingest.Stats(),
	})
}

// --- helpers ----------------------------------------------------------

// identify resolves the caller. An API key identifies a client directly;
// an admin token allows acting on behalf of any client (gateway mode).
func (s *Server) identify(r *http.Request, requested string) (string, bool) {
	if r.Header.Get("X-Admin-Token") == s.adminTok && requested != "" {
		return requested, true
	}
	c, ok := s.rules.Authenticate(r.Header.Get("X-API-Key"))
	if !ok {
		return "", false
	}
	return c.ID, true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

// withCORS lets the dashboard be opened from a different origin during
// development without a proxy.
func withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Access-Control-Allow-Origin", "*")
		h.Set("Access-Control-Allow-Headers", "Content-Type, X-API-Key, X-Admin-Token")
		h.Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

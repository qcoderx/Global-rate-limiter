// Command server runs one instance of the Global Rate Limiter.
//
// Every instance is identical and stateless with respect to limits — all
// shared state lives in Redis. That is what makes horizontal scaling and
// HA work: put N of these behind a load balancer and a client's limit is
// still enforced globally, no matter which instance answers.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vegait/ratelimiter/internal/analytics"
	"github.com/vegait/ratelimiter/internal/api"
	"github.com/vegait/ratelimiter/internal/config"
	"github.com/vegait/ratelimiter/internal/limiter"
	"github.com/vegait/ratelimiter/internal/rules"
)

func main() {
	cfg := config.Load()
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	log = log.With("instance", cfg.InstanceID)

	// Root context cancelled on SIGINT/SIGTERM so every background loop
	// (rule refresh, rollup, analytics drain) unwinds together.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// --- Postgres ------------------------------------------------------
	// Used for configuration and analytics only; never on the hot path.
	pool, err := connectPostgres(ctx, cfg.DatabaseURL, log)
	if err != nil {
		log.Error("postgres unavailable at startup", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	// --- Rule cache ----------------------------------------------------
	ruleStore := rules.NewStore(pool, log, cfg.RulesRefresh, cfg.DefaultLimit, cfg.DefaultWindow)
	if err := ruleStore.Reload(ctx); err != nil {
		log.Error("initial rule load failed", "err", err)
		os.Exit(1)
	}
	go ruleStore.Run(ctx)

	// --- Limiter -------------------------------------------------------
	redisBackend := limiter.NewRedisBackend(cfg.RedisAddrs, cfg.RedisPassword, cfg.RedisPoolSize)
	defer redisBackend.Close()

	// A Redis that is down at boot is NOT fatal: we start in degraded
	// mode and the breaker will close as soon as Redis appears.
	pingCtx, cancelPing := context.WithTimeout(ctx, 2*time.Second)
	if err := redisBackend.Ping(pingCtx); err != nil {
		log.Warn("redis unreachable at startup — starting in degraded mode", "err", err)
	}
	cancelPing()

	svc := limiter.NewService(
		redisBackend,
		limiter.NewLocalBackend(cfg.InstanceCount, cfg.LocalShareFactor),
		limiter.NewBreaker(cfg.BreakerThreshold, cfg.BreakerCooldown),
		cfg.CheckTimeout,
	)

	// --- Analytics -----------------------------------------------------
	ingester := analytics.NewIngester(pool, log, analytics.Config{
		BufferSize:  cfg.AnalyticsBuffer,
		BatchSize:   cfg.AnalyticsBatch,
		FlushPeriod: cfg.AnalyticsFlush,
	})
	ingester.Start(ctx, cfg.AnalyticsWorkers)

	go analytics.NewRoller(pool, log, cfg.RollupInterval, cfg.RawRetention).Run(ctx)

	// --- HTTP ----------------------------------------------------------
	srv := &http.Server{
		Addr:    cfg.Addr,
		Handler: api.NewServer(svc, ruleStore, ingester, analytics.NewQuerier(pool), log, cfg.InstanceID, cfg.AdminToken).Routes(),

		ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      30 * time.Second, // analytics queries can be slower than checks
		IdleTimeout:       120 * time.Second,
	}

	go func() {
		log.Info("listening", "addr", cfg.Addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server failed", "err", err)
			stop()
		}
	}()

	<-ctx.Done()
	log.Info("shutdown requested, draining")

	// Stop accepting first, then let the analytics workers flush what is
	// still buffered so we do not lose billable events on a deploy.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	ingester.Stop()

	log.Info("shutdown complete")
}

// connectPostgres retries briefly so that `docker compose up` works
// regardless of whether Postgres finished starting first.
func connectPostgres(ctx context.Context, url string, log *slog.Logger) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = 20
	cfg.MinConns = 2
	cfg.MaxConnLifetime = time.Hour

	var lastErr error
	for attempt := 0; attempt < 30; attempt++ {
		pool, err := pgxpool.NewWithConfig(ctx, cfg)
		if err == nil {
			pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			err = pool.Ping(pingCtx)
			cancel()
			if err == nil {
				return pool, nil
			}
			pool.Close()
		}
		lastErr = err
		log.Info("waiting for postgres", "attempt", attempt+1)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return nil, lastErr
}

// Package config loads runtime settings from the environment so the same
// image can run in dev, CI and production without a rebuild.
package config

import (
	"os"
	"strconv"
	"time"
)

type Config struct {
	// HTTP
	Addr       string
	InstanceID string

	// Redis
	RedisAddrs    []string
	RedisPassword string
	RedisPoolSize int

	// Postgres
	DatabaseURL string

	// Limiter behaviour
	CheckTimeout     time.Duration // per-check budget for the Redis call
	BreakerThreshold int           // consecutive failures before opening
	BreakerCooldown  time.Duration // how long the circuit stays open
	InstanceCount    int           // cluster size, used to size local fallback
	LocalShareFactor float64       // safety factor for the degraded budget

	// Rule cache
	RulesRefresh  time.Duration
	DefaultLimit  int           // applied to clients with no rule
	DefaultWindow time.Duration

	// Analytics
	AnalyticsBuffer  int
	AnalyticsWorkers int
	AnalyticsBatch   int
	AnalyticsFlush   time.Duration
	RollupInterval   time.Duration
	RawRetention     time.Duration

	// Admin API
	AdminToken string
}

func Load() Config {
	host, _ := os.Hostname()
	return Config{
		Addr:       env("ADDR", ":8080"),
		InstanceID: env("INSTANCE_ID", host),

		RedisAddrs:    []string{env("REDIS_ADDR", "redis:6379")},
		RedisPassword: env("REDIS_PASSWORD", ""),
		RedisPoolSize: envInt("REDIS_POOL_SIZE", 100),

		DatabaseURL: env("DATABASE_URL", "postgres://ratelimiter:ratelimiter@postgres:5432/ratelimiter?sslmode=disable"),

		CheckTimeout:     envDur("CHECK_TIMEOUT", 50*time.Millisecond),
		BreakerThreshold: envInt("BREAKER_THRESHOLD", 5),
		BreakerCooldown:  envDur("BREAKER_COOLDOWN", 3*time.Second),
		InstanceCount:    envInt("INSTANCE_COUNT", 3),
		LocalShareFactor: envFloat("LOCAL_SHARE_FACTOR", 0.9),

		RulesRefresh:  envDur("RULES_REFRESH", 10*time.Second),
		DefaultLimit:  envInt("DEFAULT_LIMIT", 60),
		DefaultWindow: envDur("DEFAULT_WINDOW", time.Minute),

		AnalyticsBuffer:  envInt("ANALYTICS_BUFFER", 200_000),
		AnalyticsWorkers: envInt("ANALYTICS_WORKERS", 4),
		AnalyticsBatch:   envInt("ANALYTICS_BATCH", 2000),
		AnalyticsFlush:   envDur("ANALYTICS_FLUSH", time.Second),
		RollupInterval:   envDur("ROLLUP_INTERVAL", 20*time.Second),
		RawRetention:     envDur("RAW_RETENTION", 7*24*time.Hour),

		AdminToken: env("ADMIN_TOKEN", "admin-secret"),
	}
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envInt(k string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(k)); err == nil {
		return v
	}
	return def
}

func envFloat(k string, def float64) float64 {
	if v, err := strconv.ParseFloat(os.Getenv(k), 64); err == nil {
		return v
	}
	return def
}

func envDur(k string, def time.Duration) time.Duration {
	if v, err := time.ParseDuration(os.Getenv(k)); err == nil {
		return v
	}
	return def
}

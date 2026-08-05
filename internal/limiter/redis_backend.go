package limiter

import (
	"context"
	_ "embed"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// slidingWindowScript is the Lua source embedded at compile time so the
// binary has no runtime file dependency. See script.lua for the algorithm.
//
//go:embed script.lua
var slidingWindowScript string

// RedisBackend is the authoritative limiter. All cluster instances talk
// to the same Redis, which is what makes limits global.
type RedisBackend struct {
	rdb    redis.UniversalClient
	script *redis.Script
}

// NewRedisBackend wires a client. `addrs` may hold one address (single
// node / Sentinel-fronted primary) or several (Redis Cluster).
func NewRedisBackend(addrs []string, password string, poolSize int) *RedisBackend {
	return &RedisBackend{
		rdb: redis.NewUniversalClient(&redis.UniversalOptions{
			Addrs:    addrs,
			Password: password,
			PoolSize: poolSize,

			// Aggressive timeouts are deliberate. The requirement is a
			// check in "a few milliseconds"; we would rather fail fast
			// and fall back to the local limiter than let a slow Redis
			// drag the whole hot path with it.
			DialTimeout:  200 * time.Millisecond,
			ReadTimeout:  150 * time.Millisecond,
			WriteTimeout: 150 * time.Millisecond,

			MaxRetries: 1,
		}),
		script: redis.NewScript(slidingWindowScript),
	}
}

// Key builds the Redis key for a (client, resource) pair.
//
// The braces are a Redis Cluster hash tag: only the text between them is
// hashed, so "rl:{acme:stripe}:1700000000" and
// "rl:{acme:stripe}:1699999940" always land in the same slot — required
// because the script touches both the current and previous bucket.
func Key(clientID, resource string) string {
	return fmt.Sprintf("rl:{%s:%s}", clientID, resource)
}

func (b *RedisBackend) Check(ctx context.Context, r Rule, cost int, now time.Time) (Decision, error) {
	start := time.Now()

	res, err := b.script.Run(ctx, b.rdb,
		[]string{Key(r.ClientID, r.Resource)},
		r.Limit,
		r.Window.Milliseconds(),
		now.UnixMilli(),
		cost,
	).Int64Slice()
	if err != nil {
		return Decision{}, err
	}
	if len(res) != 5 {
		return Decision{}, fmt.Errorf("limiter: unexpected script reply length %d", len(res))
	}

	return Decision{
		Allowed:    res[0] == 1,
		Limit:      int(res[1]),
		Remaining:  int(res[2]),
		RetryAfter: time.Duration(res[3]) * time.Millisecond,
		Used:       int(res[4]),
		Mode:       ModeGlobal,
		Latency:    time.Since(start),
	}, nil
}

// Peek reports current usage without consuming budget — used by the
// dashboard's "live" panel, never by the hot path.
func (b *RedisBackend) Peek(ctx context.Context, r Rule, now time.Time) (used int, err error) {
	// Cost 0 leaves the counters untouched but still returns the
	// interpolated usage.
	d, err := b.Check(ctx, r, 0, now)
	if err != nil {
		return 0, err
	}
	return d.Used, nil
}

func (b *RedisBackend) Ping(ctx context.Context) error { return b.rdb.Ping(ctx).Err() }
func (b *RedisBackend) Close() error                   { return b.rdb.Close() }

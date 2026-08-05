// Command loadgen is the load & performance test harness.
//
// It drives the cluster through the load balancer exactly the way real
// clients would, then reports throughput and latency percentiles plus the
// allowed/denied split. Written in Go rather than pulled in as a k6/JMeter
// dependency so `docker compose run loadtest` needs nothing extra.
//
// Usage:
//
//	loadgen -url http://nginx/v1/check -key key-client-b -resource bench \
//	        -concurrency 200 -duration 30s
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	var (
		url         = flag.String("url", "http://localhost:8080/v1/check", "check endpoint")
		apiKey      = flag.String("key", "key-client-b", "X-API-Key of the client to drive")
		resource    = flag.String("resource", "bench", "third-party resource name")
		concurrency = flag.Int("concurrency", 100, "concurrent workers")
		duration    = flag.Duration("duration", 20*time.Second, "test duration")
		warmup      = flag.Duration("warmup", 2*time.Second, "warmup period excluded from stats")
		maxP99      = flag.Duration("max-p99", 0, "fail (exit 1) if end-to-end p99 exceeds this; 0 disables")
		maxCheckP99 = flag.Duration("max-check-p99", 0, "fail (exit 1) if server-side decision p99 exceeds this; 0 disables")
	)
	flag.Parse()

	body, _ := json.Marshal(map[string]any{"resource": *resource, "cost": 1})

	// One shared transport with a generous connection pool: we are
	// measuring the server, not Go's dialer.
	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        *concurrency * 2,
			MaxIdleConnsPerHost: *concurrency * 2,
			MaxConnsPerHost:     *concurrency * 2,
			IdleConnTimeout:     90 * time.Second,
		},
	}

	var (
		allowed, denied, errs atomic.Int64
		degraded              atomic.Int64
		mu                    sync.Mutex
		samples               = make([]time.Duration, 0, 1<<20) // end-to-end, as the client sees it
		checks                = make([]time.Duration, 0, 1<<20) // server-side decision only
	)

	ctx, cancel := context.WithTimeout(context.Background(), *warmup+*duration)
	defer cancel()
	measureFrom := time.Now().Add(*warmup)

	fmt.Printf("loadgen: %d workers -> %s for %s (after %s warmup)\n",
		*concurrency, *url, *duration, *warmup)

	var wg sync.WaitGroup
	for i := 0; i < *concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := make([]time.Duration, 0, 4096)
			localChecks := make([]time.Duration, 0, 4096)

			for ctx.Err() == nil {
				req, err := http.NewRequestWithContext(ctx, http.MethodPost, *url, bytes.NewReader(body))
				if err != nil {
					return
				}
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("X-API-Key", *apiKey)

				start := time.Now()
				resp, err := client.Do(req)
				elapsed := time.Since(start)
				if err != nil {
					if ctx.Err() == nil {
						errs.Add(1)
					}
					continue
				}
				mode := resp.Header.Get("X-RateLimit-Mode")

				// The server reports how long the decision itself took
				// (check_us). That is the number the requirement is
				// about — end-to-end latency additionally includes the
				// load balancer, the network and this client's own
				// queueing at high concurrency.
				var payload struct {
					CheckUS int64 `json:"check_us"`
				}
				json.NewDecoder(resp.Body).Decode(&payload)
				io.Copy(io.Discard, resp.Body) // drain so the connection is reused
				resp.Body.Close()

				switch resp.StatusCode {
				case http.StatusOK:
					allowed.Add(1)
				case http.StatusTooManyRequests:
					denied.Add(1)
				default:
					errs.Add(1)
				}
				if mode == "local" {
					degraded.Add(1)
				}

				// Only record once the warmup has passed, so JIT-ish
				// effects (connection setup, pool growth) do not skew p99.
				if time.Now().After(measureFrom) {
					local = append(local, elapsed)
					localChecks = append(localChecks, time.Duration(payload.CheckUS)*time.Microsecond)
				}
			}

			mu.Lock()
			samples = append(samples, local...)
			checks = append(checks, localChecks...)
			mu.Unlock()
		}()
	}
	wg.Wait()

	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	sort.Slice(checks, func(i, j int) bool { return checks[i] < checks[j] })

	total := allowed.Load() + denied.Load()
	rps := float64(len(samples)) / duration.Seconds()

	fmt.Println("\n--- results ------------------------------------------")
	fmt.Printf("requests     : %d (allowed %d / denied %d / errors %d)\n",
		total, allowed.Load(), denied.Load(), errs.Load())
	fmt.Printf("degraded     : %d responses served in local mode\n", degraded.Load())
	fmt.Printf("throughput   : %.0f req/s (measured window)\n", rps)
	fmt.Println()
	fmt.Println("rate limit decision (server-side, the SLA that matters):")
	fmt.Printf("  p50 %-12v p95 %-12v p99 %-12v max %v\n",
		pct(checks, 50), pct(checks, 95), pct(checks, 99), pct(checks, 100))
	fmt.Println()
	fmt.Println("end-to-end (includes LB, network and client queueing):")
	fmt.Printf("  p50 %-12v p95 %-12v p99 %-12v max %v\n",
		pct(samples, 50), pct(samples, 95), pct(samples, 99), pct(samples, 100))
	fmt.Println("------------------------------------------------------")

	fail := false
	if *maxCheckP99 > 0 && pct(checks, 99) > *maxCheckP99 {
		fmt.Fprintf(os.Stderr, "FAIL: decision p99 %v exceeds threshold %v\n", pct(checks, 99), *maxCheckP99)
		fail = true
	}
	if *maxP99 > 0 && pct(samples, 99) > *maxP99 {
		fmt.Fprintf(os.Stderr, "FAIL: end-to-end p99 %v exceeds threshold %v\n", pct(samples, 99), *maxP99)
		fail = true
	}
	if fail {
		os.Exit(1)
	}
}

func pct(sorted []time.Duration, p int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := (len(sorted) - 1) * p / 100
	return sorted[i]
}

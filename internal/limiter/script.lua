-- =====================================================================
-- Sliding Window Counter — atomic rate limit check.
--
-- Why this algorithm:
--   * Fixed windows allow a 2x burst across the window boundary
--     (100 req at 11:59:59.9 + 100 req at 12:00:00.1).
--   * A sliding window *log* (sorted set of timestamps) is exact but
--     costs O(N) memory per client — 5000 req/min = 5000 members.
--   * The sliding window *counter* keeps two integers per client and
--     interpolates the previous window's contribution. Error is well
--     under 1% for real traffic, memory is O(1), and the whole check
--     is a handful of Redis ops inside one atomic script.
--
-- Atomicity: Redis executes a Lua script single-threaded, so the
--   read-decide-increment sequence cannot interleave with another
--   instance's check. This is what makes the limit *global* and
--   correct across the whole cluster (no read-modify-write race).
--
-- Determinism: `now` is passed in as ARGV rather than read from
--   redis.call('TIME'), so the script stays deterministic and is safe
--   to replicate / run on read replicas of older Redis versions.
--
-- KEYS[1] : base key, e.g. rl:{clientID:resource}
-- ARGV[1] : limit          (max requests per window)
-- ARGV[2] : window_ms      (window size in milliseconds)
-- ARGV[3] : now_ms         (caller's wall clock, ms since epoch)
-- ARGV[4] : cost           (how many units this request consumes)
--
-- Returns: { allowed(0|1), limit, remaining, retry_after_ms, used }
-- =====================================================================

local limit   = tonumber(ARGV[1])
local window  = tonumber(ARGV[2])
local now     = tonumber(ARGV[3])
local cost    = tonumber(ARGV[4])

-- Align to the start of the current fixed bucket.
local cur_start = now - (now % window)
local prev_start = cur_start - window

-- NOTE: the hash tag lives inside KEYS[1] (e.g. "rl:{acme:stripe}"), so
-- appending the bucket suffix here keeps both keys in the same Redis
-- Cluster slot. Without that, a multi-key script would be rejected.
local cur_key  = KEYS[1] .. ':' .. cur_start
local prev_key = KEYS[1] .. ':' .. prev_start

local cur  = tonumber(redis.call('GET', cur_key)  or '0')
local prev = tonumber(redis.call('GET', prev_key) or '0')

-- Fraction of the current window that has already elapsed (0.0 .. 1.0).
local elapsed = (now - cur_start) / window

-- Weighted usage: the previous window decays out as the current one fills.
local used = prev * (1 - elapsed) + cur

if used + cost > limit then
  -- Estimate when enough of the previous window will have decayed for
  -- this request to fit. If the current window alone already exceeds the
  -- limit, the caller must wait for the whole remainder of the window.
  local retry_after
  if prev > 0 and cur + cost <= limit then
    -- Solve: prev * (1 - e) + cur + cost = limit  for e, then convert
    -- the elapsed fraction back into milliseconds from `now`.
    local needed_e = (prev + cur + cost - limit) / prev
    retry_after = math.ceil((needed_e * window) - (now - cur_start))
  else
    retry_after = (cur_start + window) - now
  end
  if retry_after < 1 then retry_after = 1 end
  return { 0, limit, 0, retry_after, math.floor(used) }
end

-- Admit the request and account for it.
local new_cur = redis.call('INCRBY', cur_key, cost)
if new_cur == cost then
  -- First write into this bucket: give it a TTL of two windows so the
  -- previous-window lookup still finds it, then let Redis reclaim it.
  redis.call('PEXPIRE', cur_key, window * 2)
end

local remaining = math.floor(limit - (used + cost))
if remaining < 0 then remaining = 0 end

return { 1, limit, remaining, 0, math.floor(used + cost) }

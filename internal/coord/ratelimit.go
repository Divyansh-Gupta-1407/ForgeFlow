package coord

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// RateLimit allows Count jobs of Type to start per Per, fleet-wide, with
// bursts of up to Count.
type RateLimit struct {
	Type  string
	Count int
	Per   time.Duration
}

func (r RateLimit) String() string { return fmt.Sprintf("%s=%d/%s", r.Type, r.Count, r.Per) }

// ParseRateLimits parses "email.send=10/s,report.generate=100/m" (units s,
// m, h). Empty input means no limits.
func ParseRateLimits(s string) ([]RateLimit, error) {
	var out []RateLimit
	seen := map[string]bool{}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		typ, spec, ok := strings.Cut(part, "=")
		count, unit, ok2 := strings.Cut(spec, "/")
		n, err := strconv.Atoi(strings.TrimSpace(count))
		per := map[string]time.Duration{"s": time.Second, "m": time.Minute, "h": time.Hour}[strings.TrimSpace(unit)]
		typ = strings.TrimSpace(typ)
		if !ok || !ok2 || err != nil || n < 1 || per == 0 || typ == "" {
			return nil, fmt.Errorf("rate limit %q: want <type>=<count>/<s|m|h>, e.g. email.send=10/s", part)
		}
		if seen[typ] {
			return nil, fmt.Errorf("rate limit for %q given twice", typ)
		}
		seen[typ] = true
		out = append(out, RateLimit{Type: typ, Count: n, Per: per})
	}
	return out, nil
}

// Limiter enforces RateLimits with one token bucket per job type in Redis,
// shared by every worker. Starting a job costs one token; tokens refill
// continuously at Count/Per up to Count.
//
// Why Redis and not each worker on its own: a per-process limit of 10/s
// becomes 10/s × (number of workers), and changes whenever the fleet scales.
// The downstream being protected (an email provider's quota, a partner
// API) sees the fleet's total, so the bucket must be the fleet's.
type Limiter struct {
	rdb    *redis.Client
	prefix string
	limits map[string]RateLimit
}

func NewLimiter(rdb *redis.Client, prefix string, limits []RateLimit) *Limiter {
	m := make(map[string]RateLimit, len(limits))
	for _, l := range limits {
		m[l.Type] = l
	}
	return &Limiter{rdb: rdb, prefix: prefix + "ratelimit:", limits: m}
}

// take refills each bucket for the time elapsed (on Redis's clock, so
// worker clock skew does not matter), then takes one token from each that
// has one. All in one script: atomic, and one round trip for any number of
// types. Returns the 1-based indexes of the buckets that granted a token and
// the shortest wait (ms) until a denied bucket has a token.
var take = redis.NewScript(`
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local granted, wait = {}, -1
for i, key in ipairs(KEYS) do
  local cap = tonumber(ARGV[2*i-1])
  local rate = tonumber(ARGV[2*i])  -- tokens per ms
  local b = redis.call('HMGET', key, 'tokens', 'ts')
  local tokens = tonumber(b[1]) or cap
  local ts = tonumber(b[2]) or now
  tokens = math.min(cap, tokens + math.max(0, now - ts) * rate)
  if tokens >= 1 then
    tokens = tokens - 1
    granted[#granted + 1] = i
  else
    local w = math.ceil((1 - tokens) / rate)
    if wait < 0 or w < wait then wait = w end
  end
  redis.call('HSET', key, 'tokens', tostring(tokens), 'ts', now)
  -- an idle bucket refills completely in cap/rate ms; after that it is
  -- indistinguishable from no bucket, so let Redis drop it
  redis.call('PEXPIRE', key, math.ceil(cap / rate) + 1000)
end
return {granted, wait}`)

// refund returns unused tokens. The cap is re-applied on the next take.
var refund = redis.NewScript(`
for _, key in ipairs(KEYS) do
  if redis.call('EXISTS', key) == 1 then redis.call('HINCRBYFLOAT', key, 'tokens', 1) end
end
return 0`)

// Acquire decides which of types may be claimed now. allowed holds every
// unlimited type plus each limited type that granted a token; held is the
// limited subset, whose tokens the caller must Refund for every type it did
// not end up starting. retryAfter (when some type was denied) is when the
// first denied bucket will have a token again.
//
// On a Redis error it fails open: every type is allowed, nothing is held,
// and the error is returned for the caller to log. Over-running a limit for
// the length of a Redis outage was judged better than stopping those job
// types entirely; a downstream that enforces its own quota will push back
// with errors, which the retry machinery already handles.
func (l *Limiter) Acquire(ctx context.Context, types []string) (allowed, held []string, retryAfter time.Duration, err error) {
	var keys []string
	var args []any
	var limited []string
	for _, t := range types {
		if lim, ok := l.limits[t]; ok {
			limited = append(limited, t)
			keys = append(keys, l.prefix+t)
			args = append(args, lim.Count, float64(lim.Count)/float64(lim.Per.Milliseconds()))
		} else {
			allowed = append(allowed, t)
		}
	}
	if len(limited) == 0 {
		return types, nil, 0, nil
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	res, err := take.Run(ctx, l.rdb, keys, args...).Slice()
	if err != nil {
		return types, nil, 0, fmt.Errorf("rate limiter: %w", err)
	}
	for _, idx := range res[0].([]any) {
		held = append(held, limited[idx.(int64)-1])
	}
	if w := res[1].(int64); w >= 0 {
		retryAfter = time.Duration(w) * time.Millisecond
	}
	allowed = append(allowed, held...)
	// keep the caller's order (it may matter for logs and tests)
	slices.SortStableFunc(allowed, func(a, b string) int {
		return slices.Index(types, a) - slices.Index(types, b)
	})
	return allowed, held, retryAfter, nil
}

// Refund returns one token to each of types' buckets.
func (l *Limiter) Refund(ctx context.Context, types []string) error {
	if len(types) == 0 {
		return nil
	}
	keys := make([]string, len(types))
	for i, t := range types {
		keys[i] = l.prefix + t
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	if err := refund.Run(ctx, l.rdb, keys).Err(); err != nil {
		return fmt.Errorf("rate limiter refund: %w", err)
	}
	return nil
}

package ratelimit

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// KEYS[1] = Redis key (ex: "rate_limit:client-abc")
// ARGV[1] = Elapsed time in second
var rateLimitScript = redis.NewScript(`
	local current = redis.call("INCR", KEYS[1])
	if current == 1 then
		redis.call("EXPIRE", KEYS[1], ARGV[1])
	end
	return current
`)

type Limiter struct {
	client *redis.Client
	limit  int
	window time.Duration
}

func NewLimiter(client *redis.Client, limit int, window time.Duration) *Limiter {
	return &Limiter{
		client: client,
		limit:  limit,
		window: window,
	}
}

func (l *Limiter) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		apiKey := r.Header.Get("X-API-Key")
		if apiKey == "" {
			http.Error(w, `{"error":"X-API-Key header missing"}`, http.StatusUnauthorized)
			return
		}

		redisKey := fmt.Sprintf("rate_limit:%s", apiKey)
		windowSeconds := int(l.window.Seconds())

		count, err := rateLimitScript.Run(r.Context(), l.client, []string{redisKey}, windowSeconds).Int()
		if err != nil {
			http.Error(w, `{"error":"Rate-limiter internal error"}`, http.StatusInternalServerError)
			return
		}

		remaining := max(0, l.limit-count)
		w.Header().Set("X-RateLimit-Limit", strconv.Itoa(l.limit))
		w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(remaining))

		if count > l.limit {
			w.Header().Set("Retry-After", strconv.Itoa(windowSeconds))
			http.Error(w, `{"error":"Too many request, rate exceeded"}`, http.StatusTooManyRequests)
			return
		}

		next.ServeHTTP(w, r)
	})
}

func Ping(ctx context.Context, client *redis.Client) error {
	return client.Ping(ctx).Err()
}

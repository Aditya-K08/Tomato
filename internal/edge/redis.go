// Package edge holds the state shared by HTTP replicas in Redis.
package edge

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"tomato/internal/telemetry"
)

// The expiry and increment must be atomic across all API instances. The
// window starts on the first request, independently of application clocks.
var count = redis.NewScript(`
local n = redis.call('INCR', KEYS[1])
local ttl = redis.call('PTTL', KEYS[1])
if ttl < 0 then
  ttl = 60000
  redis.call('PEXPIRE', KEYS[1], ttl)
end
return {n, ttl}
`)

type Redis struct {
	client  *redis.Client
	trusted []netip.Prefix
	rpm     int
}

func Open(ctx context.Context, url, proxies string, rpm int) (*Redis, error) {
	opts, err := redis.ParseURL(url)
	if err != nil {
		return nil, fmt.Errorf("invalid REDIS_URL")
	}
	r := &Redis{rpm: rpm}
	for _, cidr := range strings.Split(proxies, ",") {
		cidr = strings.TrimSpace(cidr)
		if cidr == "" {
			continue
		}
		p, err := netip.ParsePrefix(cidr)
		if err != nil || p.Bits() == 0 {
			return nil, fmt.Errorf("invalid trusted proxy prefix %q", cidr)
		}
		r.trusted = append(r.trusted, p)
	}
	opts.DialTimeout = time.Second
	opts.ReadTimeout = time.Second
	opts.WriteTimeout = time.Second
	opts.MaxRetries = -1
	opts.ContextTimeoutEnabled = true
	r.client = redis.NewClient(opts)
	if err = r.Ping(ctx); err != nil {
		r.Close()
		return nil, fmt.Errorf("Redis connection failed: %w", err)
	}
	return r, nil
}

func (r *Redis) Close() error { return r.client.Close() }
func (r *Redis) Ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	return r.client.Ping(ctx).Err()
}

func (r *Redis) trustedPeer(addr netip.Addr) bool {
	for _, prefix := range r.trusted {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

func (r *Redis) clientIP(req *http.Request) string {
	host, _, err := net.SplitHostPort(req.RemoteAddr)
	if err != nil {
		host = req.RemoteAddr
	}
	peer, err := netip.ParseAddr(host)
	if err != nil {
		return "unknown"
	}
	peer = peer.Unmap()
	if r.trustedPeer(peer) {
		chain := strings.Split(strings.Join(req.Header.Values("X-Forwarded-For"), ","), ",")
		for i := len(chain) - 1; i >= 0 && r.trustedPeer(peer); i-- {
			addr, err := netip.ParseAddr(strings.TrimSpace(chain[i]))
			if err != nil {
				break
			}
			peer = addr.Unmap()
		}
	}
	if peer.Is6() {
		return netip.PrefixFrom(peer, 64).Masked().String()
	}
	return peer.String()
}

func (r *Redis) Limit(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		group, limit := "api", r.rpm
		switch req.Pattern {
		case "GET /healthz", "GET /readyz":
			next.ServeHTTP(w, req)
			return
		case "POST /api/auth/admin", "POST /api/eval/actors", "POST /api/admin/riders", "POST /api/admin/restaurants", "POST /api/admin/customers":
			group, limit = "provision", min(30, limit)
		case "POST /api/payments/webhook":
			group = "payments"
		case "POST /api/orders":
			group = "orders"
		case "GET /api/orders/{id}/track":
			group, limit = "tracking", min(60, limit)
		}
		key := fmt.Sprintf("tomato:limit:%s:%x", group, sha256.Sum256([]byte(r.clientIP(req))))
		ctx, cancel := context.WithTimeout(req.Context(), 500*time.Millisecond)
		values, err := count.Run(ctx, r.client, []string{key}).Int64Slice()
		cancel()
		if err != nil || len(values) != 2 {
			telemetry.RedisErrors.WithLabelValues("limit").Inc()
			w.Header().Set("Retry-After", "1")
			reject(w, 503, "rate limiter unavailable")
			return
		}
		w.Header().Set("X-RateLimit-Limit", strconv.Itoa(limit))
		w.Header().Set("X-RateLimit-Remaining", strconv.FormatInt(max(0, int64(limit)-values[0]), 10))
		if values[0] > int64(limit) {
			w.Header().Set("Retry-After", strconv.FormatInt(max(1, (values[1]+999)/1000), 10))
			reject(w, 429, "rate limit exceeded")
			return
		}
		next.ServeHTTP(w, req)
	})
}

func reject(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, `{"error":%q}`, message)
}

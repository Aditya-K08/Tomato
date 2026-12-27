package edge

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
)

func TestSharedWindowAndTracking(t *testing.T) {
	// CI can use a dedicated Redis instance. Local runs need no daemon.
	address := os.Getenv("TEST_REDIS_URL")
	var server *miniredis.Miniredis
	if address == "" {
		server = miniredis.RunT(t)
		address = "redis://" + server.Addr()
	}
	open := func() *Redis {
		r, err := Open(t.Context(), address, "10.0.0.0/8", 2)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { r.Close() })
		return r
	}
	first, second := open(), open()
	request := func(r *Redis, remote, forwarded string, expected int) {
		t.Helper()
		req := httptest.NewRequest("GET", "/api/orders/1", nil)
		req.Pattern = "GET /api/orders/{id}"
		req.RemoteAddr = remote
		req.Header.Set("X-Forwarded-For", forwarded)
		res := httptest.NewRecorder()
		r.Limit(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })).ServeHTTP(res, req)
		if res.Code != expected {
			t.Fatalf("got %d want %d: %s", res.Code, expected, res.Body.String())
		}
		if expected == 429 && res.Header().Get("Retry-After") == "" {
			t.Fatal("no retry window")
		}
	}
	request(first, "10.0.0.1:90", "192.0.2.1", 204)
	request(second, "192.0.2.1:80", "192.0.2.2", 204)
	request(first, "10.0.0.2:90", "192.0.2.3, 192.0.2.1", 429)
	request(second, "192.0.2.2:80", "", 204)
	if server != nil {
		server.FastForward(time.Minute)
		request(first, "192.0.2.1:80", "", 204)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sender, receiver := first.Tracking(ctx), second.Tracking(ctx)
	changed, stop := receiver.Watch("one")
	defer stop()
	unrelated, stop2 := receiver.Watch("two")
	defer stop2()
	deadline := time.After(3 * time.Second)
	for {
		sender.Notify("one")
		select {
		case <-deadline:
			t.Fatal("notification missing")
		case <-unrelated:
			t.Fatal("cross-order notification")
		case <-changed:
			return
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func TestRedisUnavailableFailsClosed(t *testing.T) {
	server := miniredis.RunT(t)
	r, err := Open(t.Context(), "redis://"+server.Addr(), "", 10)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	server.Close()
	res := httptest.NewRecorder()
	r.Limit(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Fatal("request bypassed limiter") })).ServeHTTP(res, httptest.NewRequest("POST", "/api/orders", nil))
	if res.Code != 503 {
		t.Fatalf("got %d", res.Code)
	}
}

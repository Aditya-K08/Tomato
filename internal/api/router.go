package api

import (
	"context"
	"net/http"

	"tomato/internal/telemetry"
)

// Dispatcher accepts work without performing dispatch in an HTTP handler.
type Dispatcher interface{ Enqueue(orderID string) }

type Tracker interface {
	Watch(string) (<-chan struct{}, func())
	Notify(...string)
}

type HandlerOptions struct {
	JWTKey             []byte
	MaxTrackingStreams int
	Tracker            Tracker
	Limit              func(http.Handler) http.Handler
	RedisPing          func(context.Context) error
	Shutdown           context.Context
	Store              Repository
	Dispatcher         Dispatcher
	EnableEvalActors   bool
	PaymentSecret      string
	AdminToken         string
}

func NewHandler(options HandlerOptions) http.Handler {
	if len(options.JWTKey) < 32 {
		panic("JWT key must contain at least 32 bytes")
	}
	mux := http.NewServeMux()
	register := func(pattern string, h http.HandlerFunc) {
		var next http.Handler = h
		if options.Limit != nil {
			next = options.Limit(next)
		}
		mux.Handle(pattern, next)
	}
	register("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	register("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if options.Shutdown != nil && options.Shutdown.Err() != nil {
			writeError(w, 503, "draining")
			return
		}
		if options.RedisPing != nil && options.RedisPing(context.Background()) != nil {
			writeError(w, 503, "Redis unavailable")
			return
		}
		if checker, ok := options.Store.(interface{ Ping() error }); ok {
			if err := checker.Ping(); err != nil {
				writeError(w, http.StatusServiceUnavailable, "database is unavailable")
				return
			}
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	})
	auth := options.protect
	register("POST /api/orders", auth(createOrder(options), "customer"))
	register("GET /api/orders/{id}", auth(getOrder(options), "customer", "restaurant", "rider", "admin"))
	register("POST /api/orders/{id}/status", auth(updateStatus(options), "customer", "restaurant", "rider", "admin"))
	register("POST /api/riders/{id}/location", auth(updateLocation(options.Store), "rider"))
	register("GET /api/riders/{id}/offers", auth(listOffers(options.Store), "rider"))
	register("POST /api/riders/{id}/offers/{offerId}/accept", auth(acceptOffer(options), "rider"))
	register("GET /api/orders/{id}/timeline", auth(options.timeline, "customer", "admin"))
	register("GET /api/orders/{id}/track", auth(trackOrder(options), "customer", "admin"))
	register("POST /api/payments/webhook", paymentWebhook(options))
	register("POST /api/support/ask", auth(options.support, "customer", "admin"))
	register("POST /api/auth/refresh", auth(options.refresh, "customer", "restaurant", "rider", "admin"))
	register("GET /docs", docsPage)
	register("GET /openapi.yaml", openAPIDocument)
	if options.EnableEvalActors {
		register("POST /api/eval/actors", seedActors(options))
	}
	if options.AdminToken != "" {
		register("POST /api/auth/admin", options.adminLogin)
		register("POST /api/admin/customers", auth(provisionCustomer(options), "admin"))
		register("POST /api/admin/riders", auth(provisionRider(options), "admin"))
		register("POST /api/admin/restaurants", auth(provisionRestaurant(options), "admin"))
	}
	return telemetry.Observe(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if _, pattern := mux.Handler(r); pattern == "" {
			for _, method := range []string{"GET", "POST"} {
				probe := r.Clone(r.Context())
				probe.Method = method
				if _, match := mux.Handler(probe); match != "" {
					w.Header().Set("Allow", method)
					writeError(w, 405, "method not allowed")
					return
				}
			}
			writeError(w, 404, "route not found")
			return
		}
		mux.ServeHTTP(w, r)
	}))
}

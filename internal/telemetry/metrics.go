// Package telemetry exposes bounded labels. Only ServeMux patterns reach Prometheus.
package telemetry

import (
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	StreamRejections = promauto.NewCounter(prometheus.CounterOpts{Name: "tomato_tracking_rejections_total", Help: "Tracking requests rejected due to concurrent stream capacity."})
	Unassigned       = promauto.NewGauge(prometheus.GaugeOpts{Name: "tomato_unassigned_orders", Help: "Ready orders waiting for an accepted offer, including pending reservations."})
	UnassignedAge    = promauto.NewGauge(prometheus.GaugeOpts{Name: "tomato_unassigned_oldest_seconds", Help: "Oldest ready order without a rider."})
	Offline          = promauto.NewGauge(prometheus.GaugeOpts{Name: "tomato_offline_assignments", Help: "Active orders with no fresh position for their assigned rider."})
	Integrity        = promauto.NewGaugeVec(prometheus.GaugeOpts{Name: "tomato_dispatch_integrity_violations", Help: "Current reservation, assignment or outbox inconsistencies in the shared database."}, []string{"check"})
	LastSample       = promauto.NewGauge(prometheus.GaugeOpts{Name: "tomato_dispatch_sample_timestamp_seconds", Help: "Time of last successful database invariant check."})
	Expired          = promauto.NewCounter(prometheus.CounterOpts{Name: "tomato_expired_offers_total", Help: "Expired offers released and requeued by this replica."})
	SurgeOffers      = promauto.NewCounter(prometheus.CounterOpts{Name: "tomato_surge_offers_total", Help: "Offers made while the expanded search radius was active."})
	Support          = promauto.NewCounterVec(prometheus.CounterOpts{Name: "tomato_support_inquiries_total", Help: "Order support inquiries by observed stage."}, []string{"reason"})
	requests         = promauto.NewCounterVec(prometheus.CounterOpts{Name: "tomato_http_requests_total", Help: "Completed HTTP requests."}, []string{"route", "code"})
	duration         = promauto.NewHistogramVec(prometheus.HistogramOpts{Name: "tomato_http_duration_seconds", Help: "HTTP latency excluding streaming requests.", Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2, 5, 10, 30}}, []string{"route"})
	Streams          = promauto.NewGauge(prometheus.GaugeOpts{Name: "tomato_tracking_streams", Help: "Open order streams."})
	Dispatch         = promauto.NewCounterVec(prometheus.CounterOpts{Name: "tomato_dispatch_total", Help: "Dispatch worker outcomes."}, []string{"outcome"})
	OfferDelay       = promauto.NewHistogram(prometheus.HistogramOpts{Name: "tomato_ready_to_offer_seconds", Help: "Time from ready to first offer.", Buckets: []float64{.05, .1, .25, .5, 1, 2, 3, 5, 10, 30, 60, 300}})
	QueueDepth       = promauto.NewGauge(prometheus.GaugeOpts{Name: "tomato_dispatch_jobs", Help: "Shared outstanding dispatch jobs. Use max across replicas."})
	QueueAge         = promauto.NewGauge(prometheus.GaugeOpts{Name: "tomato_dispatch_oldest_seconds", Help: "Age of the oldest outstanding ready order."})
	RedisErrors      = promauto.NewCounterVec(prometheus.CounterOpts{Name: "tomato_redis_errors_total", Help: "Failed Redis operations."}, []string{"operation"})
)

func Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.Handler())
	return mux
}

type recorder struct {
	http.ResponseWriter
	code int
}

func (w *recorder) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *recorder) WriteHeader(code int) {
	if w.code == 0 {
		w.code = code
	}
	w.ResponseWriter.WriteHeader(code)
}
func (w *recorder) Write(b []byte) (int, error) {
	if w.code == 0 {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(b)
}

func Observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		// Generate our own identifier. Never log arbitrary URLs, query values,
		// credentials, customer data or untrusted correlation IDs.
		var id [16]byte
		rand.Read(id[:])
		requestID := hex.EncodeToString(id[:])
		w.Header().Set("X-Request-ID", requestID)
		rw := &recorder{ResponseWriter: w}
		defer func() {
			route := r.Pattern
			if route == "" {
				route = "unmatched"
			}
			if rw.code == 0 {
				rw.code = 200
			}
			elapsed := time.Since(start)
			if rw.code >= 500 || (route != "GET /api/orders/{id}/track" && elapsed >= time.Second) {
				slog.WarnContext(r.Context(), "slow or failed HTTP request", "request_id", requestID, "route", route, "status", rw.code, "duration_ms", elapsed.Milliseconds())
			}
			requests.WithLabelValues(route, strconv.Itoa(rw.code)).Inc()
			if route != "GET /api/orders/{id}/track" {
				duration.WithLabelValues(route).Observe(elapsed.Seconds())
			}
		}()
		next.ServeHTTP(rw, r)
	})
}

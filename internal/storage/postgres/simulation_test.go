package postgres

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"tomato/internal/api"
	"tomato/internal/dispatch"
	"tomato/internal/edge"
	"tomato/internal/simulator"
)

func TestReplicaWorkload(t *testing.T) {
	if os.Getenv("TOMATO_LOAD_TEST") != "1" {
		t.Skip("set TOMATO_LOAD_TEST=1 for full two-replica simulation")
	}
	s, dsn := database(t)
	second, err := Open(t.Context(), dsn)
	must(t, err)
	defer second.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	redisURL := os.Getenv("TEST_REDIS_URL")
	if redisURL == "" {
		redisURL = "redis://" + miniredis.RunT(t).Addr()
	}
	var replicas []http.Handler
	// Both HTTP handlers remain active. Retire one consumer during the run
	// to prove that jobs written by either handler are recovered by its peer.
	firstCtx, stopFirst := context.WithCancel(ctx)
	defer stopFirst()
	firstDone := make(chan struct{})
	for i, store := range []*Store{s, second} {
		shared, err := edge.Open(ctx, redisURL, "", 30000)
		must(t, err)
		t.Cleanup(func() { shared.Close() })
		tracker := shared.Tracking(ctx)
		store.Notify = tracker.Notify
		worker := dispatch.NewDurableWorker(store, store)
		if i == 0 {
			wg.Go(func() { defer close(firstDone); worker.Run(firstCtx) })
		} else {
			wg.Go(func() { worker.Run(ctx) })
		}
		replicas = append(replicas, api.NewHandler(api.HandlerOptions{Store: store, Dispatcher: worker, Limit: shared.Limit, Tracker: tracker, JWTKey: make([]byte, 32), EnableEvalActors: true, PaymentSecret: "whsec_aiopen_r2_test", Shutdown: ctx}))
	}
	var n atomic.Uint64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { replicas[n.Add(1)%2].ServeHTTP(w, r) }))
	defer server.Close()
	start := time.Now()
	timer := time.AfterFunc(30*time.Second, stopFirst)
	defer timer.Stop()
	var samples atomic.Int64
	wg.Go(func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				h, err := s.dispatchHealth(ctx)
				if ctx.Err() != nil {
					return
				}
				if err != nil || h.capacityDrift != 0 || h.assignmentDrift != 0 || h.outboxDrift != 0 {
					t.Errorf("in-flight consistency failure: %+v %v", h, err)
					cancel()
					return
				}
				samples.Add(1)
			}
		}
	})
	stats, err := simulator.Run(ctx, simulator.Config{BaseURL: server.URL, Orders: 300, Riders: 100, Spread: 85 * time.Second})
	t.Logf("%+v", stats)
	must(t, err)
	elapsed := time.Since(start)
	select {
	case <-firstDone:
	default:
		t.Fatal("first consumer still running")
	}
	var total, assigned, unique, used int
	must(t, s.db.QueryRow("SELECT count(*) FROM orders WHERE status='DELIVERED'").Scan(&total))
	must(t, s.db.QueryRow("SELECT count(*),count(DISTINCT order_id) FROM offers WHERE status='accepted'").Scan(&assigned, &unique))
	must(t, s.db.QueryRow("SELECT sum(used_capacity) FROM riders").Scan(&used))
	if total != 300 || assigned != 300 || unique != 300 || used != 0 {
		t.Fatalf("delivered=%d accepted=%d unique=%d reserved=%d", total, assigned, unique, used)
	}
	// Measure from database times, independent of simulator polling and clocks.
	var p95Offer, p95Accept float64
	var complete int
	must(t, s.db.QueryRow(`WITH timings AS (
  SELECT order_id,
    min(occurred_at) FILTER (WHERE kind='READY') AS ready_at,
    min(occurred_at) FILTER (WHERE kind='OFFERED') AS offered_at,
    min(occurred_at) FILTER (WHERE kind='ASSIGNED') AS assigned_at
  FROM order_events GROUP BY order_id
  HAVING count(*) FILTER(WHERE kind='PAYMENT_SUCCEEDED')=1
     AND count(*) FILTER(WHERE kind='ASSIGNED')=1
     AND count(*) FILTER(WHERE kind='DELIVERED')=1
 )
 SELECT count(*),
  percentile_cont(.95) WITHIN GROUP(ORDER BY extract(epoch FROM offered_at-ready_at)),
  percentile_cont(.95) WITHIN GROUP(ORDER BY extract(epoch FROM assigned_at-ready_at))
 FROM timings WHERE ready_at<=offered_at AND offered_at<=assigned_at`).Scan(&complete, &p95Offer, &p95Accept))
	h := health(t, s)
	if complete != 300 || h.waiting != 0 || h.capacityDrift != 0 || h.assignmentDrift != 0 || h.outboxDrift != 0 || samples.Load() < 1 {
		t.Fatalf("complete timelines=%d samples=%d health=%+v", complete, samples.Load(), h)
	}
	report := fmt.Sprintf("### Dispatch workload\n\nTwo handlers, 100 riders and 300 orders. One worker stopped at 30 seconds.\n\n| Check | Result |\n|---|---:|\n| Completed orders | %d |\n| Unique assignments | %d |\n| Ready to first offer, p95 | %.3f s |\n| Ready to acceptance, p95 | %.3f s |\n| Elapsed | %.2f s |\n| In-flight consistency checks | %d |\n| Slots still reserved | %d |\n", total, unique, p95Offer, p95Accept, elapsed.Seconds(), samples.Load(), used)
	t.Log(report)
	if path := os.Getenv("GITHUB_STEP_SUMMARY"); path != "" {
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0600)
		must(t, err)
		_, err = f.WriteString(report)
		closeErr := f.Close()
		must(t, err)
		must(t, closeErr)
	}
	if p95Offer > 3 || elapsed > 120*time.Second {
		t.Fatal("dispatch workload missed its latency budget")
	}
}

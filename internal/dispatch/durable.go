package dispatch

import (
	"context"
	"log"
	"time"

	"tomato/internal/telemetry"
)

// DurableJobs is backed by the PostgreSQL dispatch_jobs table. Claims use
// leases, so crashed workers become retryable without losing queued orders.
type DurableJobs interface {
	ClaimDispatch(context.Context, time.Duration) (orderID string, leaseToken string, attempts int, found bool, err error)
	FinishDispatch(context.Context, string, string, time.Duration, error) error
}

// DurableWorker also implements api.Dispatcher. The database outbox is the
// source of truth; Enqueue only wakes this process for lower latency.
type DurableWorker struct {
	jobs  DurableJobs
	store Store
	wake  chan struct{}
}

func NewDurableWorker(jobs DurableJobs, store Store) *DurableWorker {
	return &DurableWorker{jobs: jobs, store: store, wake: make(chan struct{}, 1)}
}

func (w *DurableWorker) Enqueue(string) {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *DurableWorker) Run(ctx context.Context) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if w.process(ctx) {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-w.wake:
		case <-ticker.C:
		}
	}
}

func (w *DurableWorker) process(ctx context.Context) bool {
	id, lease, attempts, found, err := w.jobs.ClaimDispatch(ctx, 15*time.Second)
	if err != nil {
		if ctx.Err() == nil {
			log.Printf("claim dispatch job: %v", err)
			telemetry.Dispatch.WithLabelValues("claim_error").Inc()
		}
		return false
	}
	if !found {
		return false
	}
	outcome, retry, err := w.offer(id)
	if err != nil {
		outcome = "error"
		retry = backoff(attempts)
		log.Printf("dispatch order %s: %v", id, err)
	}
	telemetry.Dispatch.WithLabelValues(outcome).Inc()
	if err = w.jobs.FinishDispatch(ctx, id, lease, retry, err); err != nil {
		telemetry.Dispatch.WithLabelValues("finish_error").Inc()
		log.Printf("finish dispatch: %v", err)
		return false
	}
	return true
}

func (w *DurableWorker) offer(id string) (string, time.Duration, error) {
	created, err := w.store.OfferNearest(id, time.Now())
	if err != nil || created {
		return "offered", 0, err
	}
	active, err := w.store.HasActiveOffer(id)
	if err != nil || active {
		return "existing", 0, err
	}
	order, exists, err := w.store.Get(id)
	if err != nil || !exists || order.Status != "READY" || order.RiderID != "" {
		return "inactive", 0, err
	}
	// Capacity changes are observed on the next attempt. No rider ping needs
	// to touch every queued job or steal work already claimed by another pod.
	return "waiting", time.Second, nil
}

func backoff(attempt int) time.Duration { return time.Second << min(max(attempt-1, 0), 4) }

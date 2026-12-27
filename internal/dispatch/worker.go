package dispatch

import (
	"context"
	"log"
	"sync"
	"time"

	"tomato/internal/api"
	"tomato/internal/telemetry"
)

// Queue is a process-local unbounded work queue. Enqueue only records work and
// signals the worker; order and rider HTTP handlers never run dispatch logic.
type Queue struct {
	mu    sync.Mutex
	items []string
	wake  chan struct{}
}

func NewQueue() *Queue { return &Queue{wake: make(chan struct{}, 1)} }

func (q *Queue) Enqueue(orderID string) {
	q.mu.Lock()
	q.items = append(q.items, orderID)
	q.mu.Unlock()
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

func (q *Queue) next(ctx context.Context) (string, bool) {
	for {
		if ctx.Err() != nil {
			return "", false
		}
		q.mu.Lock()
		if len(q.items) > 0 {
			item := q.items[0]
			q.items[0] = ""
			q.items = q.items[1:]
			q.mu.Unlock()
			return item, true
		}
		q.mu.Unlock()
		select {
		case <-ctx.Done():
			return "", false
		case <-q.wake:
		}
	}
}

// Worker asynchronously creates an offer for the nearest eligible rider.
type Worker struct {
	queue *Queue
	store Store
}

type Store interface {
	OfferNearest(string, time.Time) (bool, error)
	Get(string) (api.Order, bool, error)
	HasActiveOffer(string) (bool, error)
}

func NewWorker(queue *Queue, store Store) *Worker {
	return &Worker{queue: queue, store: store}
}

func (w *Worker) Run(ctx context.Context) {
	for {
		orderID, ok := w.queue.next(ctx)
		if !ok {
			return
		}
		if orderID == "" {
			continue
		}
		if created, err := w.store.OfferNearest(orderID, time.Now()); err != nil {
			telemetry.Dispatch.WithLabelValues("error").Inc()
			log.Printf("dispatch order %s: %v", orderID, err)
		} else if created {
			telemetry.Dispatch.WithLabelValues("offered").Inc()
		}
	}
}

// Retry reaps expired reservations on the development store. Production uses
// the database job table instead.
func (w *Worker) Retry(ctx context.Context, store *api.OrderStore) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			ids, _ := store.ReadyOrderIDs()
			for _, id := range ids {
				w.queue.Enqueue(id)
			}
		}
	}
}

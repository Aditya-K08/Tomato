package edge

import (
	"context"
	"sync"
	"time"

	"tomato/internal/telemetry"
)

const updatesChannel = "tomato:order-changes"

// A message only invalidates a snapshot. PostgreSQL remains authoritative,
// including after Redis reconnects or a subscriber coalesces several pings.
type Tracking struct {
	redis     *Redis
	mu        sync.Mutex
	listeners map[string]map[chan struct{}]struct{}
}

func (r *Redis) Tracking(ctx context.Context) *Tracking {
	t := &Tracking{redis: r, listeners: make(map[string]map[chan struct{}]struct{})}
	sub := r.client.Subscribe(ctx, updatesChannel)
	go func() {
		defer sub.Close()
		messages := sub.Channel()
		for {
			select {
			case <-ctx.Done():
				return
			case msg, open := <-messages:
				if !open {
					return
				}
				t.mu.Lock()
				for ch := range t.listeners[msg.Payload] {
					select {
					case ch <- struct{}{}:
					default:
					}
				}
				t.mu.Unlock()
			}
		}
	}()
	return t
}

func (t *Tracking) Watch(id string) (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	t.mu.Lock()
	if t.listeners[id] == nil {
		t.listeners[id] = make(map[chan struct{}]struct{})
	}
	t.listeners[id][ch] = struct{}{}
	t.mu.Unlock()
	return ch, func() {
		t.mu.Lock()
		delete(t.listeners[id], ch)
		if len(t.listeners[id]) == 0 {
			delete(t.listeners, id)
		}
		t.mu.Unlock()
	}
}

func (t *Tracking) Notify(ids ...string) {
	if len(ids) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	pipe := t.redis.client.Pipeline()
	for _, id := range ids {
		pipe.Publish(ctx, updatesChannel, id)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		telemetry.RedisErrors.WithLabelValues("publish").Inc()
	}
}

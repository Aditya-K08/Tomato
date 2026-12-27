// Package simulator drives the public evaluation API using synthetic actors.
package simulator

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"tomato/internal/api"
)

type Config struct {
	BaseURL        string
	Orders, Riders int
	Spread         time.Duration
}

type Stats struct {
	Delivered, Pings, Batched int
	P95Accept                 time.Duration
}

type simulation struct {
	Config
	client    *http.Client
	slots     chan struct{}
	mu        sync.Mutex
	ready     map[string]time.Time
	assigned  map[string]string
	latencies []time.Duration
	stats     Stats
}

func (s *simulation) call(ctx context.Context, path, token, key string, body, out any) error {
	method := http.MethodGet
	var data []byte
	if body != nil {
		method = http.MethodPost
		var err error
		data, err = json.Marshal(body)
		if err != nil {
			return err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(s.BaseURL, "/")+"/api/"+path, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	if path == "payments/webhook" {
		ts := time.Now().Unix()
		mac := hmac.New(sha256.New, []byte("whsec_aiopen_r2_test"))
		fmt.Fprintf(mac, "%d.", ts)
		mac.Write(data)
		req.Header.Set("X-Signature", fmt.Sprintf("t=%d,v1=%x", ts, mac.Sum(nil)))
	}
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	case <-ctx.Done():
		return ctx.Err()
	}
	res, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		b, _ := io.ReadAll(io.LimitReader(res.Body, 512))
		return fmt.Errorf("%s %s: %s %s", method, path, res.Status, b)
	}
	if out != nil {
		return json.NewDecoder(res.Body).Decode(out)
	}
	_, err = io.Copy(io.Discard, res.Body)
	return err
}

func (s *simulation) status(ctx context.Context, id, token, status string) error {
	return s.call(ctx, "orders/"+id+"/status", token, "", map[string]string{"status": status}, nil)
}

func (s *simulation) place(ctx context.Context, i int, a api.ActorsResponse, near api.Location) error {
	c, r := a.Customers[i], a.Restaurants[i%len(a.Restaurants)]
	var o api.Order
	pickup := near
	pickup.Lat += float64(i%10) * 0.001
	drop := pickup
	drop.Lng += 0.005
	err := s.call(ctx, "orders", c.Token, c.ID, api.CreateOrderRequest{RestaurantID: r.ID, Total: 2550, Load: 1, RestaurantLocation: &pickup, DeliveryLocation: &drop}, &o)
	if err != nil {
		return err
	}
	if o.ID == "" || o.Status != api.Placed || o.Total != 2550 {
		return fmt.Errorf("bad order response for %d", i)
	}
	event := map[string]any{"id": "pay-" + o.ID, "type": "payment.succeeded", "data": map[string]any{"order_id": o.ID, "amount": o.Total}}
	if err = s.call(ctx, "payments/webhook", "", "", event, nil); err != nil {
		return err
	}
	if err = s.status(ctx, o.ID, r.Token, api.Accepted); err != nil {
		return err
	}
	s.mu.Lock()
	s.ready[o.ID] = time.Now()
	s.mu.Unlock()
	return s.status(ctx, o.ID, r.Token, api.Ready)
}

func (s *simulation) ping(ctx context.Context, r api.Actor, i, step int, near api.Location) error {
	theta := float64(i)*2.4 + float64(step)*0.04
	near.Lat += float64(i%10)*.001 + .002*math.Sin(theta)
	near.Lng += .002 * math.Cos(theta)
	if err := s.call(ctx, "riders/"+r.ID+"/location", r.Token, "", near, nil); err != nil {
		return err
	}
	s.mu.Lock()
	s.stats.Pings++
	s.mu.Unlock()
	return nil
}

func (s *simulation) drive(ctx context.Context, i int, r api.Actor, near api.Location) error {
	prefix := "riders/" + r.ID + "/offers"
	cargo := map[string]time.Time{}
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	step := 0
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
		step++
		if step%5 == 0 {
			if err := s.ping(ctx, r, i, step/5, near); err != nil {
				return err
			}
		}
		for id, until := range cargo {
			if time.Now().Before(until) {
				continue
			}
			if err := s.status(ctx, id, r.Token, api.Delivered); err != nil {
				return err
			}
			delete(cargo, id)
			s.mu.Lock()
			s.stats.Delivered++
			done := s.stats.Delivered == s.Orders
			s.mu.Unlock()
			if done {
				return nil
			}
		}
		var result struct {
			Offers []api.Offer `json:"offers"`
		}
		if err := s.call(ctx, prefix, r.Token, "", nil, &result); err != nil {
			return err
		}
		if len(cargo)+len(result.Offers) > r.Capacity {
			return fmt.Errorf("rider %s exceeded capacity", r.ID)
		}
		for _, offer := range result.Offers {
			id := offer.OrderID
			var o api.Order
			if err := s.call(ctx, prefix+"/"+offer.OfferID+"/accept", r.Token, "", struct{}{}, &o); err != nil {
				return err
			}
			if o.ID != id || o.RiderID != r.ID || o.ETASeconds == nil {
				return fmt.Errorf("invalid assignment %s", id)
			}
			s.mu.Lock()
			prev, ready := s.assigned[id], s.ready[id]
			s.assigned[id] = r.ID
			s.latencies = append(s.latencies, time.Since(ready))
			if len(cargo) > 0 {
				s.stats.Batched++
			}
			s.mu.Unlock()
			if prev != "" || ready.IsZero() {
				return fmt.Errorf("duplicate or unexpected assignment %s", id)
			}
			if err := s.status(ctx, id, r.Token, api.PickedUp); err != nil {
				return err
			}
			cargo[id] = time.Now().Add(5 * time.Second)
		}
	}
}

// Run requires a dedicated evaluation environment and stops on the first
// invariant violation. Each rider has one sequential delivery loop.
func Run(ctx context.Context, c Config) (Stats, error) {
	if c.Riders < 1 || c.Riders > 5000 || c.Orders < 1 || c.Orders > 4990 || c.Spread < 0 {
		return Stats{}, fmt.Errorf("invalid workload")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s := &simulation{Config: c, client: &http.Client{Timeout: 15 * time.Second}, slots: make(chan struct{}, 16), ready: make(map[string]time.Time), assigned: make(map[string]string)}
	near := api.Location{Lat: 12.97, Lng: 77.59}
	var a api.ActorsResponse
	seed := map[string]any{"riders": c.Riders, "restaurants": 10, "customers": c.Orders, "near": near, "rider_capacity": 2}
	if err := s.call(ctx, "eval/actors", "", "", seed, &a); err != nil {
		return Stats{}, err
	}
	if len(a.Customers) != c.Orders || len(a.Riders) != c.Riders || len(a.Restaurants) != 10 {
		return Stats{}, fmt.Errorf("wrong actor counts")
	}
	var wg sync.WaitGroup
	var once sync.Once
	var failure error
	stop := func(err error) { once.Do(func() { failure = err; cancel() }) }
	for i, r := range a.Riders {
		wg.Go(func() {
			if err := s.ping(ctx, r, i, 0, near); err != nil {
				stop(err)
			}
		})
	}
	wg.Wait()
	if failure != nil {
		return s.stats, failure
	}
	for i, r := range a.Riders {
		wg.Go(func() { stop(s.drive(ctx, i, r, near)) })
	}
	for i := range c.Orders {
		wg.Go(func() {
			select {
			case <-ctx.Done():
				return
			case <-time.After(c.Spread * time.Duration(i) / time.Duration(c.Orders)):
			}
			if err := s.place(ctx, i, a, near); err != nil {
				stop(err)
			}
		})
	}
	wg.Wait()
	if len(s.latencies) > 0 {
		slices.Sort(s.latencies)
		s.stats.P95Accept = s.latencies[(len(s.latencies)*95-1)/100]
	}
	return s.stats, failure
}

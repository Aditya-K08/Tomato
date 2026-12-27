package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"tomato/internal/api"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// Each test uses a fresh schema. Never migrate or truncate an existing one.
func testSchema(t *testing.T) string {
	t.Helper()
	raw := os.Getenv("TEST_DATABASE_URL")
	if raw == "" {
		t.Skip("set TEST_DATABASE_URL for PostgreSQL integration tests")
	}
	u, err := url.Parse(raw)
	must(t, err)
	admin, err := sql.Open("pgx", raw)
	must(t, err)
	t.Cleanup(func() { admin.Close() })
	id, err := newID()
	must(t, err)
	schema := "test_" + id
	_, err = admin.Exec("CREATE SCHEMA " + schema)
	must(t, err)
	t.Cleanup(func() {
		_, err := admin.Exec("DROP SCHEMA " + schema + " CASCADE")
		if err != nil {
			t.Error(err)
		}
	})
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	return u.String()
}

func database(t *testing.T) (*Store, string) {
	t.Helper()
	dsn := testSchema(t)
	store, err := Open(t.Context(), dsn)
	must(t, err)
	t.Cleanup(func() { store.Close() })
	return store, dsn
}

func ready(t *testing.T, s *Store, key string, loc api.Location) string {
	t.Helper()
	order, _, err := s.Create(key, api.CreateOrderRequest{CustomerID: "buyer", RestaurantID: "cafe", RestaurantLocation: &loc, DeliveryLocation: &loc, Total: 2025, Load: 1})
	must(t, err)
	if _, err = s.UpdateStatus(order.ID, api.Accepted); !errors.Is(err, api.ErrInvalidTransition) {
		t.Fatal("accepted unpaid order", err)
	}
	_, err = s.ApplyPayment("event-"+key, order.ID, 2025)
	must(t, err)
	_, err = s.UpdateStatus(order.ID, api.Accepted)
	must(t, err)
	_, err = s.UpdateStatus(order.ID, api.Ready)
	must(t, err)
	return order.ID
}

func race(n int, f func(int)) {
	gate := make(chan struct{})
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() { <-gate; f(i) })
	}
	close(gate)
	wg.Wait()
}

func TestConcurrentReservationsAndAcceptance(t *testing.T) {
	s, dsn := database(t)
	other, err := Open(t.Context(), dsn)
	must(t, err)
	defer other.Close()
	stores := []*Store{s, other}
	loc := api.Location{Lat: 12.9, Lng: 77.5}
	actors, err := s.SeedActors(1, 0, 0, 2, loc)
	must(t, err)
	rider := actors.Riders[0].ID
	ids := make([]string, 10)
	for i := range ids {
		ids[i] = ready(t, s, fmt.Sprint(i), loc)
	}
	var offers atomic.Int32
	race(40, func(i int) {
		ok, err := stores[i%2].OfferNearest(ids[(i/2)%len(ids)], time.Now())
		if err != nil {
			t.Error(err)
		}
		if ok {
			offers.Add(1)
		}
	})
	pending, err := s.OffersForRider(rider)
	must(t, err)
	if offers.Load() != 2 || len(pending) != 2 || pending[0].OrderID == pending[1].OrderID {
		t.Fatalf("reservations %d %+v", offers.Load(), pending)
	}
	var wins atomic.Int32
	race(32, func(i int) {
		o, err := stores[(i/2)%2].AcceptOffer(rider, pending[i%2].OfferID)
		if err == nil {
			wins.Add(1)
			if o.RiderID != rider || o.Status != api.Ready {
				t.Error("incorrect assignment")
			}
		} else if !errors.Is(err, api.ErrOfferUnavailable) {
			t.Error(err)
		}
	})
	if wins.Load() != 2 {
		t.Fatalf("%d accepts, want 2", wins.Load())
	}
	for _, p := range pending {
		_, err = s.UpdateStatus(p.OrderID, api.PickedUp)
		must(t, err)
		_, err = s.UpdateStatus(p.OrderID, api.Delivered)
		must(t, err)
		if _, err = s.UpdateStatus(p.OrderID, api.Delivered); !errors.Is(err, api.ErrInvalidTransition) {
			t.Error("duplicate delivery")
		}
	}
	var used int
	must(t, s.db.QueryRow("SELECT used_capacity FROM riders WHERE id=$1", rider).Scan(&used))
	if used != 0 {
		t.Fatalf("capacity leaked, used=%d", used)
	}
}

func TestNearestExpiryAndLeases(t *testing.T) {
	s, _ := database(t)
	loc := api.Location{Lat: 12.9, Lng: 77.5}
	id := ready(t, s, "expiry", loc)
	actors, err := s.SeedActors(4, 0, 0, 1, loc)
	must(t, err)
	rs := actors.Riders
	for i, offset := range []float64{0, 0.001, 0.01, 0.1} {
		must(t, s.SetLocation(rs[i].ID, api.Location{Lat: loc.Lat + offset, Lng: loc.Lng}, time.Now()))
	}
	_, err = s.db.Exec("UPDATE riders SET location_at=now()-interval '61 seconds' WHERE id=$1", rs[0].ID)
	must(t, err)
	claim := func() string {
		got, token, _, ok, err := s.ClaimDispatch(context.Background(), time.Minute)
		must(t, err)
		if !ok || got != id {
			t.Fatal("missing durable job", got)
		}
		return token
	}
	stale := claim()
	_, err = s.db.Exec("UPDATE dispatch_jobs SET locked_until=now()-interval '1 second'")
	must(t, err)
	lease := claim()
	must(t, s.FinishDispatch(t.Context(), id, stale, 0, nil))
	check := func(i int) api.Offer {
		ok, err := s.OfferNearest(id, time.Now())
		must(t, err)
		offers, err := s.OffersForRider(rs[i].ID)
		must(t, err)
		if !ok || len(offers) != 1 || offers[0].OrderID != id {
			t.Fatalf("expected offer for rider %d", i)
		}
		must(t, s.FinishDispatch(t.Context(), id, lease, 0, nil))
		return offers[0]
	}
	first := check(1)
	var lifetime float64
	must(t, s.db.QueryRow("SELECT extract(epoch FROM expires_at-created_at) FROM offers WHERE id=$1", first.OfferID).Scan(&lifetime))
	if lifetime < 29.9 || lifetime > 32 {
		t.Fatalf("lifetime %v", lifetime)
	}
	_, err = s.db.Exec("UPDATE offers SET expires_at=now()-interval '1 second'")
	must(t, err)
	if _, err = s.AcceptOffer(rs[1].ID, first.OfferID); !errors.Is(err, api.ErrOfferUnavailable) {
		t.Fatal("accepted expired offer", err)
	}
	lease = claim()
	next := check(2)
	if _, err = s.AcceptOffer(rs[1].ID, next.OfferID); !errors.Is(err, api.ErrOfferUnavailable) {
		t.Fatal("another rider accepted")
	}
	_, err = s.AcceptOffer(rs[2].ID, next.OfferID)
	must(t, err)
	checkHistory(t, s, id, "PLACED", "PAYMENT_SUCCEEDED", "ACCEPTED", "READY", "OFFERED", "OFFER_EXPIRED", "OFFERED", "ASSIGNED")
	_, err = s.db.Exec("UPDATE riders SET location_at=now()-interval '61 seconds' WHERE id<>$1", rs[3].ID)
	must(t, err)
	id = ready(t, s, "far", loc)
	ok, err := s.OfferNearest(id, time.Now())
	must(t, err)
	if ok {
		t.Fatal("a stale or distant rider received an offer")
	}
}

func TestConcurrentOrderAndPaymentRetries(t *testing.T) {
	s, _ := database(t)
	var created, paid atomic.Int32
	var ids [20]string
	race(len(ids), func(i int) {
		order, duplicate, err := s.Create("same", api.CreateOrderRequest{CustomerID: "buyer", RestaurantID: "cafe", Total: 999, Load: 1})
		if err != nil {
			t.Error(err)
			return
		}
		ids[i] = order.ID
		if !duplicate {
			created.Add(1)
		}
		duplicate, err = s.ApplyPayment("event", order.ID, order.Total)
		if err != nil {
			t.Error(err)
			return
		}
		if !duplicate {
			paid.Add(1)
		}
	})
	for _, id := range ids {
		if id != ids[0] {
			t.Fatal("multiple order ids")
		}
	}
	if created.Load() != 1 || paid.Load() != 1 {
		t.Fatalf("created=%d paid=%d", created.Load(), paid.Load())
	}
	if _, err := s.ApplyPayment("second", ids[0], 999); !errors.Is(err, api.ErrPaymentEventConflict) {
		t.Fatalf("second payment %v", err)
	}
}

func TestSurgeAndRoutePreference(t *testing.T) {
	s, _ := database(t)
	loc := api.Location{Lat: 12.9, Lng: 77.5}
	far := api.Location{Lat: 12.955, Lng: 77.5}
	actors, err := s.SeedActors(2, 0, 0, 2, far)
	must(t, err)
	id := ready(t, s, "first", loc)
	if ok, err := s.OfferNearest(id, time.Now()); err != nil || ok {
		t.Fatalf("normal radius: %t %v", ok, err)
	}
	for i := range 19 {
		ready(t, s, fmt.Sprint(i), loc)
	}
	_, err = s.db.Exec("UPDATE dispatch_jobs SET ready_at=now()-interval '11 seconds'")
	must(t, err)
	rs := actors.Riders
	if rs[0].ID > rs[1].ID {
		rs[0], rs[1] = rs[1], rs[0]
	}
	_, err = s.db.Exec("UPDATE riders SET location_at=now()-interval '61 seconds' WHERE id=$1", rs[0].ID)
	must(t, err)
	ok, err := s.OfferNearest(id, time.Now())
	must(t, err)
	if !ok {
		t.Fatal("surge did not expand radius")
	}
	offers, err := s.OffersForRider(rs[1].ID)
	must(t, err)
	if len(offers) != 1 {
		t.Fatal(offers)
	}
	_, err = s.AcceptOffer(rs[1].ID, offers[0].OfferID)
	must(t, err)
	for _, r := range rs {
		must(t, s.SetLocation(r.ID, loc, time.Now()))
	}
	second := ready(t, s, "same route", loc)
	ok, err = s.OfferNearest(second, time.Now())
	must(t, err)
	offers, err = s.OffersForRider(rs[1].ID)
	must(t, err)
	if !ok || len(offers) != 1 || offers[0].OrderID != second {
		t.Fatal("missed compatible route")
	}
}

package postgres

import (
	"crypto/sha256"
	"database/sql"
	"errors"
	"slices"
	"testing"
	"time"

	"tomato/internal/api"
)

func health(t *testing.T, s *Store) dispatchHealth {
	t.Helper()
	h, err := s.dispatchHealth(t.Context())
	must(t, err)
	return h
}

func checkHistory(t *testing.T, s *Store, id string, want ...string) {
	t.Helper()
	history, ok, err := s.History(id)
	must(t, err)
	if !ok || history.Order.ID != id || history.Truncated {
		t.Fatalf("incomplete timeline %#v", history)
	}
	var got []string
	for _, event := range history.Events {
		if event.At.IsZero() {
			t.Fatal("missing event time")
		}
		got = append(got, event.Type)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("history %v want %v", got, want)
	}
}

func TestWorkerCrashAfterReservation(t *testing.T) {
	s, dsn := database(t)
	loc := api.Location{Lat: 12, Lng: 77}
	_, err := s.SeedActors(1, 0, 0, 1, loc)
	must(t, err)
	id := ready(t, s, "crash", loc)
	ctx := t.Context()
	got, lease, _, ok, err := s.ClaimDispatch(ctx, time.Minute)
	must(t, err)
	if !ok || got != id {
		t.Fatal("job missing")
	}
	offered, err := s.OfferNearest(id, time.Now())
	must(t, err)
	if !offered {
		t.Fatal("reservation missing")
	}
	// The first worker dies after commit and before acknowledging the job.
	_, err = s.db.Exec("UPDATE dispatch_jobs SET locked_until=now()-interval '1 second'")
	must(t, err)
	other, err := Open(ctx, dsn)
	must(t, err)
	defer other.Close()
	got, newLease, attempts, ok, err := other.ClaimDispatch(ctx, time.Minute)
	must(t, err)
	if !ok || got != id || newLease == lease || attempts != 2 {
		t.Fatalf("bad reclaim %t %s %d", ok, got, attempts)
	}
	must(t, s.FinishDispatch(ctx, id, lease, 0, nil))
	var token string
	must(t, other.db.QueryRow("SELECT lease_token FROM dispatch_jobs WHERE order_id=$1", id).Scan(&token))
	if token != newLease {
		t.Fatal("old worker acknowledged a new lease")
	}
	if made, err := other.OfferNearest(id, time.Now()); err != nil || made {
		t.Fatalf("replay %t %v", made, err)
	}
	must(t, other.FinishDispatch(ctx, id, newLease, 0, nil))
	checkHistory(t, other, id, "PLACED", "PAYMENT_SUCCEEDED", "ACCEPTED", "READY", "OFFERED")
	h := health(t, other)
	if h.queued != 0 || h.waiting != 1 || h.capacityDrift != 0 || h.assignmentDrift != 0 || h.outboxDrift != 0 {
		t.Fatalf("pending reservation %+v", h)
	}
}

func TestExpirySkipsLockedOffers(t *testing.T) {
	s, _ := database(t)
	loc := api.Location{Lat: 10, Lng: 10}
	riders, err := s.SeedActors(1, 0, 0, 2, loc)
	must(t, err)
	rider := riders.Riders[0].ID
	for _, key := range []string{"a", "b"} {
		id := ready(t, s, key, loc)
		ok, err := s.OfferNearest(id, time.Now())
		must(t, err)
		if !ok {
			t.Fatal("missing offer")
		}
	}
	_, err = s.db.Exec("UPDATE offers SET expires_at=now()-interval '1 second'")
	must(t, err)
	tx, err := s.db.Begin()
	must(t, err)
	defer tx.Rollback()
	var held string
	must(t, tx.QueryRow("SELECT id FROM offers ORDER BY id LIMIT 1 FOR UPDATE").Scan(&held))
	_, _, _, _, err = s.ClaimDispatch(t.Context(), time.Minute)
	must(t, err)
	var used int
	must(t, s.db.QueryRow("SELECT used_capacity FROM riders WHERE id=$1", rider).Scan(&used))
	if used != 1 {
		t.Fatalf("wanted one released slot, used=%d", used)
	}
	must(t, tx.Rollback())
	_, _, _, _, err = s.ClaimDispatch(t.Context(), time.Minute)
	must(t, err)
	must(t, s.db.QueryRow("SELECT used_capacity FROM riders WHERE id=$1", rider).Scan(&used))
	if used != 0 {
		t.Fatalf("leaked %d units", used)
	}
	if _, err = s.AcceptOffer(rider, held); !errors.Is(err, api.ErrOfferUnavailable) {
		t.Fatal(err)
	}
}

func TestMonitorDetectsDriftAndOfflineAssignment(t *testing.T) {
	s, _ := database(t)
	loc := api.Location{Lat: 12, Lng: 77}
	id := ready(t, s, "drift", loc)
	actors, err := s.SeedActors(2, 0, 0, 2, loc)
	must(t, err)
	_, err = s.db.Exec("UPDATE dispatch_jobs SET state='done'")
	must(t, err)
	if h := health(t, s); h.outboxDrift != 1 || h.waiting != 1 {
		t.Fatalf("undetected lost job %+v", h)
	}
	ok, err := s.OfferNearest(id, time.Now())
	must(t, err)
	if !ok {
		t.Fatal("offer missing")
	}
	var offer, rider string
	must(t, s.db.QueryRow("SELECT id,rider_id FROM offers WHERE order_id=$1", id).Scan(&offer, &rider))
	_, err = s.AcceptOffer(rider, offer)
	must(t, err)
	_, err = s.db.Exec("UPDATE riders SET location_at=now()-interval '61 seconds' WHERE id=$1", rider)
	must(t, err)
	if h := health(t, s); h.offline != 1 || h.waiting != 0 || h.capacityDrift != 0 || h.assignmentDrift != 0 || h.outboxDrift != 0 {
		t.Fatalf("wrong assigned counts %+v", h)
	}
	// Deliberate fault injection stays inside this test's isolated schema.
	_, err = s.db.Exec("UPDATE riders SET used_capacity=0")
	must(t, err)
	other := actors.Riders[0].ID
	if other == rider {
		other = actors.Riders[1].ID
	}
	_, err = s.db.Exec("UPDATE offers SET rider_id=$1 WHERE id=$2", other, offer)
	must(t, err)
	if h := health(t, s); h.capacityDrift != 1 || h.assignmentDrift != 1 {
		t.Fatalf("undetected drift %+v", h)
	}
}

func TestTimelineRollsBackWithOrder(t *testing.T) {
	s, _ := database(t)
	id := ready(t, s, "rollback", api.Location{})
	tx, err := s.db.Begin()
	must(t, err)
	defer tx.Rollback()
	_, err = tx.Exec("UPDATE orders SET rider_id='test' WHERE id=$1", id)
	must(t, err)
	must(t, tx.Rollback())
	checkHistory(t, s, id, "PLACED", "PAYMENT_SUCCEEDED", "ACCEPTED", "READY")
}

// Exercise an in-place v2 upgrade with an existing request digest from
// the old decimal JSON representation and concurrent replica starts.
func TestUpgradePreservesPaymentAndIdempotency(t *testing.T) {
	dsn := testSchema(t)
	db, err := sql.Open("pgx", dsn)
	must(t, err)
	defer db.Close()
	_, err = db.Exec(schema)
	must(t, err)
	_, err = db.Exec(`CREATE TABLE tomato_migrations(version int PRIMARY KEY);
 INSERT INTO tomato_migrations VALUES(2)`)
	must(t, err)
	legacy := sha256.Sum256([]byte(`{"customer_id":"buyer","restaurant_id":"cafe","total":10.1,"restaurant_location":{"lat":0,"lng":0},"load":1}`))
	_, err = db.Exec(`INSERT INTO orders(id,idempotency_key,request_hash,status,total,customer_id,restaurant_id,restaurant_lat,restaurant_lng,load,payment_status)
 VALUES('old','buyer:meal',$1,'PLACED',10.10,'buyer','cafe',0,0,1,'succeeded')`, legacy[:])
	must(t, err)
	_, err = db.Exec(`INSERT INTO payment_events(id,order_id,amount_cents) VALUES('paid','old',1010)`)
	must(t, err)
	race(3, func(_ int) {
		worker, err := Open(t.Context(), dsn)
		if err != nil {
			t.Error(err)
			return
		}
		worker.Close()
	})
	s := &Store{db: db}
	order, duplicate, err := s.Create("buyer:meal", api.CreateOrderRequest{CustomerID: "buyer", RestaurantID: "cafe", Total: 1010, Load: 1})
	must(t, err)
	if !duplicate || order.ID != "old" || order.Total != 1010 || order.PaymentStatus != "succeeded" {
		t.Fatal("lost historical order")
	}
	duplicate, err = s.ApplyPayment("paid", "old", 1010)
	must(t, err)
	if !duplicate {
		t.Fatal("lost payment replay protection")
	}
	_, err = s.UpdateStatus("old", api.Accepted)
	must(t, err)
	h, found, err := s.History("old")
	must(t, err)
	if !found || !h.Truncated || len(h.Events) != 1 || h.Events[0].Type != api.Accepted {
		t.Fatalf("fabricated history %+v", h)
	}
}

func TestBoundedTimeline(t *testing.T) {
	s, _ := database(t)
	id := ready(t, s, "history", api.Location{})
	_, err := s.db.Exec(`INSERT INTO order_events(order_id,kind) SELECT $1,'OFFER_EXPIRED' FROM generate_series(1,55)`, id)
	must(t, err)
	h, found, err := s.History(id)
	must(t, err)
	if !found || !h.Truncated || len(h.Events) != api.HistoryLimit || h.Events[0].Type != "OFFER_EXPIRED" {
		t.Fatalf("unexpected timeline %+v", h)
	}
}

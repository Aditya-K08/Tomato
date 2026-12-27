package postgres

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"tomato/internal/api"
	"tomato/internal/telemetry"
)

//go:embed schema.sql
var schema string

//go:embed 003_history.sql
var historySchema string

const orderColumns = `o.id,o.status,(o.total*100)::bigint,o.customer_id,o.restaurant_id,o.restaurant_lat,o.restaurant_lng,o.delivery_lat,o.delivery_lng,o.load,
 COALESCE(o.rider_id,''),r.lat,r.lng,COALESCE(o.payment_status,'pending'),o.created_at,r.location_at`
const snapshotFrom = ` FROM orders o LEFT JOIN riders r ON r.id=o.rider_id AND o.status IN ('READY','PICKED_UP') `

// Store implements the API repository and persists state in PostgreSQL.
type Store struct {
	db     *sql.DB
	Notify func(...string)
}

func Open(ctx context.Context, databaseURL string) (*Store, error) {
	db, err := sql.Open("pgx", databaseURL)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(12)
	db.SetMaxIdleConns(4)
	db.SetConnMaxLifetime(30 * time.Minute)
	db.SetConnMaxIdleTime(5 * time.Minute)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("connect to PostgreSQL: %w", err)
	}
	if err := migrate(ctx, db); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("apply PostgreSQL schema: %w", err)
	}
	return &Store{db: db}, nil
}

// Serialize first start across replicas. Subsequent starts avoid locking live
// order tables when this schema revision has already been applied.
func migrate(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(188942311)`); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS tomato_migrations(version int PRIMARY KEY)`); err != nil {
		return err
	}
	// Send each version as a complete, parameterless SQL script. Function
	// bodies may contain semicolons. A failure rolls back the version marker too.
	for _, migration := range []struct {
		version int
		script  string
	}{{2, schema}, {3, historySchema}} {
		var applied bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM tomato_migrations WHERE version=$1)`, migration.version).Scan(&applied); err != nil {
			return err
		}
		if applied {
			continue
		}
		if _, err = tx.ExecContext(ctx, migration.script); err != nil {
			return fmt.Errorf("migration %d: %w", migration.version, err)
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO tomato_migrations(version) VALUES($1)`, migration.version); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) Ping() error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	return s.db.PingContext(ctx)
}

func (s *Store) ClaimDispatch(ctx context.Context, lease time.Duration) (string, string, int, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	leaseToken, err := newID()
	if err != nil {
		return "", "", 0, false, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", "", 0, false, err
	}
	defer tx.Rollback()
	// Limit the recovery work per claim. Skip an offer currently being
	// accepted, and take multi-rider locks in a consistent order.
	result, err := tx.ExecContext(ctx, `WITH due AS (
  SELECT id FROM offers WHERE status='pending' AND expires_at<=statement_timestamp()
  ORDER BY expires_at,id LIMIT 64 FOR UPDATE SKIP LOCKED
 ), expired AS (
  UPDATE offers o SET status='expired' FROM due WHERE o.id=due.id
  RETURNING o.order_id,o.rider_id,o.load
	), released AS (
		SELECT rider_id,SUM(load) AS load FROM expired GROUP BY rider_id
	), locked AS MATERIALIZED (
        SELECT r.id,x.load FROM riders r JOIN released x ON x.rider_id=r.id
        ORDER BY r.id FOR UPDATE OF r
    ), release_capacity AS (
        UPDATE riders r SET used_capacity=r.used_capacity-locked.load
        FROM locked WHERE r.id=locked.id RETURNING r.id
	)
	INSERT INTO dispatch_jobs(order_id,state,available_at,locked_until,last_error,updated_at)
	SELECT order_id,'queued',now(),NULL,NULL,now() FROM expired
	ON CONFLICT(order_id) DO UPDATE SET state='queued',available_at=now(),locked_until=NULL,lease_token=NULL,last_error=NULL,updated_at=now()
	`)
	if err != nil {
		return "", "", 0, false, err
	}
	var orderID string
	var attempts int
	err = tx.QueryRowContext(ctx, `WITH candidate AS (
		SELECT order_id FROM dispatch_jobs
		WHERE state<>'done' AND ((state='queued' AND available_at<=now()) OR (state='processing' AND locked_until<=now()))
		ORDER BY available_at,updated_at,order_id
		LIMIT 1 FOR UPDATE SKIP LOCKED
	)
	UPDATE dispatch_jobs j SET state='processing',attempts=j.attempts+1,
		locked_until=now()+$1::bigint * interval '1 millisecond',lease_token=$2,updated_at=now()
	FROM candidate c WHERE j.order_id=c.order_id
	RETURNING j.order_id,j.attempts`, lease.Milliseconds(), leaseToken).Scan(&orderID, &attempts)
	found := !errors.Is(err, sql.ErrNoRows)
	if err != nil && found {
		return "", "", 0, false, err
	}
	if err = tx.Commit(); err != nil {
		return "", "", 0, false, err
	}
	if expired, _ := result.RowsAffected(); expired > 0 {
		telemetry.Expired.Add(float64(expired))
	}
	if !found {
		return "", "", 0, false, nil
	}
	return orderID, leaseToken, attempts, true, nil
}

func (s *Store) FinishDispatch(ctx context.Context, orderID, leaseToken string, retryAfter time.Duration, failure error) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if retryAfter <= 0 {
		_, err := s.db.ExecContext(ctx, `UPDATE dispatch_jobs SET state='done',locked_until=NULL,lease_token=NULL,last_error=NULL,updated_at=now() WHERE order_id=$1 AND state='processing' AND lease_token=$2`, orderID, leaseToken)
		return err
	}
	message := ""
	if failure != nil {
		message = failure.Error()
		if len(message) > 500 {
			message = message[:500]
		}
	}
	_, err := s.db.ExecContext(ctx, `UPDATE dispatch_jobs SET state='queued',available_at=now()+$3::bigint * interval '1 millisecond',
		locked_until=NULL,lease_token=NULL,last_error=NULLIF($4,''),updated_at=now() WHERE order_id=$1 AND state='processing' AND lease_token=$2`, orderID, leaseToken, retryAfter.Milliseconds(), message)
	return err
}

func (s *Store) Create(key string, input api.CreateOrderRequest) (api.Order, bool, error) {
	if input.RestaurantLocation == nil {
		input.RestaurantLocation = &api.Location{}
	}
	if input.Load == 0 {
		input.Load = 1
	}
	canonical, err := json.Marshal(input)
	if err != nil {
		return api.Order{}, false, err
	}
	requestHash := sha256.Sum256(canonical)
	id, err := newID()
	if err != nil {
		return api.Order{}, false, err
	}
	ctx, cancel := opContext()
	defer cancel()
	result, err := s.db.ExecContext(ctx, `INSERT INTO orders
		(id,idempotency_key,request_hash,status,total,customer_id,restaurant_id,restaurant_lat,restaurant_lng,delivery_lat,delivery_lng,load)
		VALUES($1,$2,$3,'PLACED',$4::bigint / 100.0,$5,$6,$7,$8,$9,$10,$11) ON CONFLICT(idempotency_key) DO NOTHING`,
		id, key, requestHash[:], input.Total, input.CustomerID, input.RestaurantID,
		input.RestaurantLocation.Lat, input.RestaurantLocation.Lng, locationLat(input.DeliveryLocation),
		locationLng(input.DeliveryLocation), input.Load)
	if err != nil {
		return api.Order{}, false, err
	}
	affected, _ := result.RowsAffected()
	order, existingHash, err := s.getWithHash(ctx, key)
	if err != nil {
		return api.Order{}, false, err
	}
	if !equalBytes(existingHash, requestHash[:]) {
		return api.Order{}, false, api.ErrIdempotencyConflict
	}
	return order, affected == 0, nil
}

func (s *Store) getWithHash(ctx context.Context, key string) (api.Order, []byte, error) {
	var hash []byte
	order, err := scanOrder(s.db.QueryRowContext(ctx, `SELECT `+orderColumns+`,request_hash`+snapshotFrom+`WHERE o.idempotency_key=$1`, key), &hash)
	return order, hash, err
}

// Read the current order and its bounded event history at the same MVCC
// snapshot, including when another replica is accepting or delivering.
func (s *Store) History(id string) (api.History, bool, error) {
	ctx, cancel := opContext()
	defer cancel()
	var raw []byte
	row := s.db.QueryRowContext(ctx, `SELECT `+orderColumns+`,
 COALESCE((SELECT json_agg(json_build_object('type',e.kind,'at',e.occurred_at) ORDER BY e.seq)
 FROM (SELECT seq,kind,occurred_at FROM order_events WHERE order_id=o.id ORDER BY seq DESC LIMIT $2) e),'[]')`+snapshotFrom+`WHERE o.id=$1`, id, api.HistoryLimit)
	order, err := scanOrder(row, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return api.History{}, false, nil
	}
	if err != nil {
		return api.History{}, false, err
	}
	var events []api.Event
	if err = json.Unmarshal(raw, &events); err != nil {
		return api.History{}, false, err
	}
	return api.NewHistory(order, events), true, nil
}

func (s *Store) Get(id string) (api.Order, bool, error) {
	ctx, cancel := opContext()
	defer cancel()
	order, err := scanOrder(s.db.QueryRowContext(ctx, `SELECT `+orderColumns+snapshotFrom+`WHERE o.id=$1`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return api.Order{}, false, nil
	}
	return order, err == nil, err
}

func (s *Store) UpdateStatus(id, next string) (api.Order, error) {
	ctx, cancel := opContext()
	defer cancel()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return api.Order{}, err
	}
	defer tx.Rollback()
	var current, riderID, payment string
	var load int
	err = tx.QueryRowContext(ctx, `SELECT status,COALESCE(rider_id,''),load,COALESCE(payment_status,'pending') FROM orders WHERE id=$1 FOR UPDATE`, id).Scan(&current, &riderID, &load, &payment)
	if errors.Is(err, sql.ErrNoRows) {
		return api.Order{}, api.ErrNotFound
	}
	if err != nil {
		return api.Order{}, err
	}
	if !api.LegalTransition(current, next, payment, riderID) {
		return api.Order{}, api.ErrInvalidTransition
	}
	if _, err = tx.ExecContext(ctx, `UPDATE orders SET status=$2,updated_at=now() WHERE id=$1`, id, next); err != nil {
		return api.Order{}, err
	}
	if next == api.Ready {
		if _, err = tx.ExecContext(ctx, `INSERT INTO dispatch_jobs(order_id) VALUES($1) ON CONFLICT(order_id) DO NOTHING`, id); err != nil {
			return api.Order{}, err
		}
	}
	if next == api.Delivered && riderID != "" {
		if _, err = tx.ExecContext(ctx, `UPDATE riders SET used_capacity=used_capacity-$2 WHERE id=$1`, riderID, load); err != nil {
			return api.Order{}, err
		}
	}
	if err = tx.Commit(); err != nil {
		return api.Order{}, err
	}
	order, ok, err := s.Get(id)
	if err != nil {
		return api.Order{}, err
	}
	if !ok {
		return api.Order{}, api.ErrNotFound
	}
	return order, nil
}

func (s *Store) AuthenticateRider(id, token string) (bool, error) {
	ctx, cancel := opContext()
	defer cancel()
	var tokenHash []byte
	if err := s.db.QueryRowContext(ctx, `SELECT token_hash FROM riders WHERE id=$1`, id).Scan(&tokenHash); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return false, err
	}
	digest := sha256.Sum256([]byte(token))
	return equalBytes(tokenHash, digest[:]), nil
}

func (s *Store) AuthenticateCustomer(id, token string) (bool, error) {
	ctx, cancel := opContext()
	defer cancel()
	var hash []byte
	err := s.db.QueryRowContext(ctx, `SELECT token_hash FROM customers WHERE id=$1`, id).Scan(&hash)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	digest := sha256.Sum256([]byte(token))
	return equalBytes(hash, digest[:]), nil
}

func (s *Store) ActorLocations(restaurant, customer string) (*api.Location, *api.Location, bool, error) {
	ctx, cancel := opContext()
	defer cancel()
	var a, b, c, d sql.NullFloat64
	var known bool
	err := s.db.QueryRowContext(ctx, `SELECT r.lat,r.lng,c.lat,c.lng,r.id IS NOT NULL AND c.id IS NOT NULL
  FROM (VALUES(1)) AS seed(n)
  LEFT JOIN restaurants r ON r.id=$1 LEFT JOIN customers c ON c.id=$2`, restaurant, customer).Scan(&a, &b, &c, &d, &known)
	if err != nil {
		return nil, nil, false, err
	}
	var pickup, delivery *api.Location
	if a.Valid && b.Valid {
		pickup = &api.Location{Lat: a.Float64, Lng: b.Float64}
	}
	if c.Valid && d.Valid {
		delivery = &api.Location{Lat: c.Float64, Lng: d.Float64}
	}
	return pickup, delivery, known, nil
}

func (s *Store) AuthenticateRestaurant(id, token string) (bool, error) {
	ctx, cancel := opContext()
	defer cancel()
	var tokenHash []byte
	if err := s.db.QueryRowContext(ctx, `SELECT token_hash FROM restaurants WHERE id=$1`, id).Scan(&tokenHash); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return false, err
	}
	digest := sha256.Sum256([]byte(token))
	return equalBytes(tokenHash, digest[:]), nil
}

// Store one row per ping. Active snapshots read the location from riders,
// so pings never rewrite dispatch leases or take an order lock.
func (s *Store) SetLocation(id string, location api.Location, _ time.Time) error {
	ctx, cancel := opContext()
	defer cancel()
	result, err := s.db.ExecContext(ctx, `UPDATE riders SET lat=$2,lng=$3,location_at=clock_timestamp() WHERE id=$1`, id, location.Lat, location.Lng)
	if err != nil {
		return err
	}
	if affected, _ := result.RowsAffected(); affected == 0 {
		return api.ErrNotFound
	}
	if s.Notify != nil {
		s.notifyRiderOrders(ctx, id)
	}
	return nil
}

func (s *Store) notifyRiderOrders(ctx context.Context, id string) {
	rows, err := s.db.QueryContext(ctx, `SELECT id FROM orders WHERE rider_id=$1 AND status IN ('READY','PICKED_UP')`, id)
	if err != nil {
		return
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var orderID string
		if rows.Scan(&orderID) != nil {
			return
		}
		ids = append(ids, orderID)
	}
	if rows.Err() == nil {
		s.Notify(ids...)
	}
}

func (s *Store) OfferNearest(orderID string, _ time.Time) (bool, error) {
	ctx, cancel := opContext()
	defer cancel()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var status string
	var load int
	var orderLocation api.Location
	var unavailable, surge bool
	err = tx.QueryRowContext(ctx, `SELECT status,load,restaurant_lat,restaurant_lng,
  rider_id IS NOT NULL OR payment_status IS DISTINCT FROM 'succeeded',
  EXISTS (SELECT 1 FROM dispatch_jobs WHERE state<>'done'
          AND ready_at <= statement_timestamp()-interval '10 seconds' OFFSET 19)
 FROM orders WHERE id=$1 FOR UPDATE`, orderID).
		Scan(&status, &load, &orderLocation.Lat, &orderLocation.Lng, &unavailable, &surge)
	if errors.Is(err, sql.ErrNoRows) {
		return false, api.ErrNotFound
	}
	if err != nil {
		return false, err
	}
	if status != api.Ready || unavailable {
		return false, nil
	}
	var active bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM offers WHERE order_id=$1 AND status IN ('pending','accepted'))`, orderID).Scan(&active); err != nil {
		return false, err
	}
	if active {
		return false, tx.Commit()
	}
	// Bound the GiST search first, then rank by exact spherical distance.
	// Try every eligible rider before revisiting expired offers, oldest first.
	const rad = math.Pi / 180
	radius := api.DispatchRadiusMeters
	if surge {
		radius = 8000
	}
	angle := float64(radius) / 6371000
	lat, lng := orderLocation.Lat, orderLocation.Lng
	west, east := -180.0, 180.0
	if math.Abs(lat)*rad+angle < math.Pi/2 {
		delta := math.Asin(math.Sin(angle)/math.Cos(lat*rad)) / rad
		if math.Abs(lng)+delta < 180 {
			west, east = lng-delta, lng+delta
		}
	}
	// Between equidistant riders prefer a shared pickup with deliveries
	// within about 500 metres (conservative degree bound).
	var riderID string
	const haversine = `power(sin(radians(lat-$2::float8)/2),2)
   +cos(radians($2))*cos(radians(lat))*power(sin(radians(lng-$3::float8)/2),2)`
	err = tx.QueryRowContext(ctx, `SELECT r.id FROM riders r
 WHERE location_at > statement_timestamp() - interval '60 seconds' AND used_capacity + $1 <= capacity
 AND point(lng,lat) <@ box(point($4,$5),point($6,$7))
 AND `+haversine+` <= $8
 ORDER BY (SELECT max(expires_at) FROM offers WHERE order_id=$9 AND rider_id=r.id AND status='expired') NULLS FIRST,
 `+haversine+`,
 EXISTS (SELECT 1 FROM orders a JOIN orders b ON b.id=$9
  WHERE a.rider_id=r.id AND a.status='READY' AND a.restaurant_id=b.restaurant_id
  AND a.restaurant_lat=b.restaurant_lat AND a.restaurant_lng=b.restaurant_lng
  AND (point(a.delivery_lng,a.delivery_lat) <-> point(b.delivery_lng,b.delivery_lat)) <= 0.0044) DESC,
 r.id LIMIT 1 FOR UPDATE OF r`, load, lat, lng, west, lat-angle/rad, east, lat+angle/rad, math.Pow(math.Sin(angle/2), 2), orderID).Scan(&riderID)
	if errors.Is(err, sql.ErrNoRows) {
		return false, tx.Commit()
	}
	if err != nil {
		return false, err
	}
	offerID, err := newID()
	if err != nil {
		return false, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE riders SET used_capacity=used_capacity+$2 WHERE id=$1`, riderID, load); err != nil {
		return false, err
	}
	var age float64
	var first bool
	err = tx.QueryRowContext(ctx, `INSERT INTO offers(id,order_id,rider_id,load,status,expires_at)
  VALUES($1,$2,$3,$4,'pending',clock_timestamp()+interval '30 seconds')
  RETURNING (SELECT EXTRACT(epoch FROM clock_timestamp()-ready_at) FROM dispatch_jobs WHERE order_id=$2),NOT EXISTS(SELECT 1 FROM offers WHERE order_id=$2 AND status='expired')`,
		offerID, orderID, riderID, load).Scan(&age, &first)
	if err != nil {
		return false, err
	}
	if err = tx.Commit(); err != nil {
		return false, err
	}
	if surge {
		telemetry.SurgeOffers.Inc()
	}
	if first {
		telemetry.OfferDelay.Observe(age)
	}
	return true, nil
}

func (s *Store) HasActiveOffer(orderID string) (bool, error) {
	ctx, cancel := opContext()
	defer cancel()
	var active bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM offers WHERE order_id=$1 AND
		(status='accepted' OR (status='pending' AND expires_at>now())))`, orderID).Scan(&active)
	return active, err
}

func (s *Store) OffersForRider(riderID string) ([]api.Offer, error) {
	ctx, cancel := opContext()
	defer cancel()
	rows, err := s.db.QueryContext(ctx, `SELECT id,order_id FROM offers WHERE rider_id=$1 AND status='pending' AND expires_at>now() ORDER BY created_at,id`, riderID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	offers := make([]api.Offer, 0)
	for rows.Next() {
		var offer api.Offer
		if err := rows.Scan(&offer.OfferID, &offer.OrderID); err != nil {
			return nil, err
		}
		offers = append(offers, offer)
	}
	if rows.Err() != nil {
		return nil, rows.Err()
	}
	return offers, nil
}

func (s *Store) AcceptOffer(riderID, offerID string) (api.Order, error) {
	ctx, cancel := opContext()
	defer cancel()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return api.Order{}, err
	}
	defer tx.Rollback()
	var orderID string
	var status string
	err = tx.QueryRowContext(ctx, `SELECT order_id,status FROM offers WHERE id=$1 AND rider_id=$2 FOR UPDATE`, offerID, riderID).
		Scan(&orderID, &status)
	if errors.Is(err, sql.ErrNoRows) {
		return api.Order{}, api.ErrOfferUnavailable
	}
	if err != nil {
		return api.Order{}, err
	}
	if status != "pending" {
		return api.Order{}, api.ErrOfferUnavailable
	}
	var orderStatus string
	err = tx.QueryRowContext(ctx, `SELECT status FROM orders WHERE id=$1 AND rider_id IS NULL FOR UPDATE`, orderID).Scan(&orderStatus)
	if errors.Is(err, sql.ErrNoRows) {
		return api.Order{}, api.ErrOfferUnavailable
	}
	if err != nil {
		return api.Order{}, err
	}
	if orderStatus != api.Ready {
		return api.Order{}, api.ErrOfferUnavailable
	}
	result, err := tx.ExecContext(ctx, `UPDATE offers SET status='accepted'
  WHERE id=$1 AND expires_at>clock_timestamp() AND EXISTS
  (SELECT 1 FROM riders WHERE id=$2 AND location_at>clock_timestamp()-interval '60 seconds')`, offerID, riderID)
	if err != nil {
		return api.Order{}, err
	}
	if n, _ := result.RowsAffected(); n != 1 {
		return api.Order{}, api.ErrOfferUnavailable
	}
	if _, err = tx.ExecContext(ctx, `UPDATE orders SET rider_id=$2,updated_at=now() WHERE id=$1`, orderID, riderID); err != nil {
		return api.Order{}, err
	}
	if err = tx.Commit(); err != nil {
		return api.Order{}, err
	}
	order, ok, err := s.Get(orderID)
	if err != nil {
		return api.Order{}, err
	}
	if !ok {
		return api.Order{}, api.ErrNotFound
	}
	return order, nil
}

func (s *Store) ApplyPayment(eventID, orderID string, amount api.Cents) (bool, error) {
	ctx, cancel := opContext()
	defer cancel()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var total api.Cents
	var closed bool
	err = tx.QueryRowContext(ctx, `SELECT (total*100)::bigint, status='CANCELLED' OR COALESCE(payment_status,'')='succeeded' FROM orders WHERE id=$1 FOR UPDATE`, orderID).Scan(&total, &closed)
	if errors.Is(err, sql.ErrNoRows) {
		return false, api.ErrNotFound
	}
	if err != nil {
		return false, err
	}
	if amount != total {
		return false, api.ErrPaymentAmountMismatch
	}
	cents := int64(amount)
	result, err := tx.ExecContext(ctx, `INSERT INTO payment_events(id,order_id,amount_cents) VALUES($1,$2,$3) ON CONFLICT(id) DO NOTHING`, eventID, orderID, cents)
	if err != nil {
		return false, err
	}
	affected, _ := result.RowsAffected()
	if affected == 0 {
		var existingOrderID string
		var existingCents int64
		if err := tx.QueryRowContext(ctx, `SELECT order_id,amount_cents FROM payment_events WHERE id=$1`, eventID).Scan(&existingOrderID, &existingCents); err != nil {
			return false, err
		}
		if existingOrderID != orderID || existingCents != cents {
			return false, api.ErrPaymentEventConflict
		}
		return true, tx.Commit()
	}
	if closed {
		return false, api.ErrPaymentEventConflict
	}
	if _, err = tx.ExecContext(ctx, `UPDATE orders SET payment_status='succeeded',updated_at=now() WHERE id=$1`, orderID); err != nil {
		return false, err
	}
	return false, tx.Commit()
}

func (s *Store) SeedActors(riders, restaurants, customers, capacity int, near api.Location) (api.ActorsResponse, error) {
	ctx, cancel := opContext()
	defer cancel()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return api.ActorsResponse{}, err
	}
	defer tx.Rollback()
	result := api.ActorsResponse{Riders: make([]api.Actor, 0, riders), Restaurants: make([]api.Actor, 0, restaurants), Customers: make([]api.Actor, 0, customers)}
	for i := 0; i < riders; i++ {
		id, err := newID()
		if err != nil {
			return api.ActorsResponse{}, err
		}
		token, err := newID()
		if err != nil {
			return api.ActorsResponse{}, err
		}
		hash := sha256.Sum256([]byte(token))
		_, err = tx.ExecContext(ctx, `INSERT INTO riders(id,token_hash,capacity,lat,lng,location_at) VALUES($1,$2,$3,$4,$5,now())`, id, hash[:], capacity, near.Lat, near.Lng)
		if err != nil {
			return api.ActorsResponse{}, err
		}
		result.Riders = append(result.Riders, api.Actor{ID: id, Token: token, Capacity: capacity})
	}
	for i := 0; i < restaurants; i++ {
		id, err := newID()
		if err != nil {
			return api.ActorsResponse{}, err
		}
		token, err := newID()
		if err != nil {
			return api.ActorsResponse{}, err
		}
		hash := sha256.Sum256([]byte(token))
		if _, err := tx.ExecContext(ctx, `INSERT INTO restaurants(id,token_hash,lat,lng) VALUES($1,$2,$3,$4)`, id, hash[:], near.Lat, near.Lng); err != nil {
			return api.ActorsResponse{}, err
		}
		result.Restaurants = append(result.Restaurants, api.Actor{ID: id, Token: token})
	}
	for i := 0; i < customers; i++ {
		id, err := newID()
		if err != nil {
			return api.ActorsResponse{}, err
		}
		token, err := newID()
		if err != nil {
			return api.ActorsResponse{}, err
		}
		hash := sha256.Sum256([]byte(token))
		if _, err := tx.ExecContext(ctx, `INSERT INTO customers(id,token_hash,lat,lng) VALUES($1,$2,$3,$4)`, id, hash[:], near.Lat, near.Lng); err != nil {
			return api.ActorsResponse{}, err
		}
		result.Customers = append(result.Customers, api.Actor{ID: id, Token: token})
	}
	if err := tx.Commit(); err != nil {
		return api.ActorsResponse{}, err
	}
	return result, nil
}

func (s *Store) ProvisionRider(capacity int, location *api.Location) (api.Actor, error) {
	id, err := newID()
	if err != nil {
		return api.Actor{}, err
	}
	token, err := newID()
	if err != nil {
		return api.Actor{}, err
	}
	hash := sha256.Sum256([]byte(token))
	ctx, cancel := opContext()
	defer cancel()
	if location == nil {
		_, err = s.db.ExecContext(ctx, `INSERT INTO riders(id,token_hash,capacity) VALUES($1,$2,$3)`, id, hash[:], capacity)
	} else {
		_, err = s.db.ExecContext(ctx, `INSERT INTO riders(id,token_hash,capacity,lat,lng,location_at) VALUES($1,$2,$3,$4,$5,now())`, id, hash[:], capacity, location.Lat, location.Lng)
	}
	if err != nil {
		return api.Actor{}, err
	}
	return api.Actor{ID: id, Token: token, Capacity: capacity}, nil
}

func (s *Store) ProvisionCustomer() (api.Actor, error) {
	id, err := newID()
	if err != nil {
		return api.Actor{}, err
	}
	token, err := newID()
	if err != nil {
		return api.Actor{}, err
	}
	hash := sha256.Sum256([]byte(token))
	ctx, cancel := opContext()
	defer cancel()
	if _, err = s.db.ExecContext(ctx, `INSERT INTO customers(id,token_hash) VALUES($1,$2)`, id, hash[:]); err != nil {
		return api.Actor{}, err
	}
	return api.Actor{ID: id, Token: token}, nil
}

func (s *Store) ProvisionRestaurant() (api.Actor, error) {
	id, err := newID()
	if err != nil {
		return api.Actor{}, err
	}
	token, err := newID()
	if err != nil {
		return api.Actor{}, err
	}
	hash := sha256.Sum256([]byte(token))
	ctx, cancel := opContext()
	defer cancel()
	if _, err := s.db.ExecContext(ctx, `INSERT INTO restaurants(id,token_hash) VALUES($1,$2)`, id, hash[:]); err != nil {
		return api.Actor{}, err
	}
	return api.Actor{ID: id, Token: token}, nil
}

func scanOrder(row interface{ Scan(...any) error }, extra ...any) (api.Order, error) {
	var order api.Order
	var deliveryLat, deliveryLng, riderLat, riderLng sql.NullFloat64
	columns := []any{&order.ID, &order.Status, &order.Total, &order.CustomerID, &order.RestaurantID,
		&order.RestaurantLocation.Lat, &order.RestaurantLocation.Lng, &deliveryLat, &deliveryLng, &order.Load, &order.RiderID,
		&riderLat, &riderLng, &order.PaymentStatus, &order.PlacedAt, &order.RiderLocationAt}
	err := row.Scan(append(columns, extra...)...)
	if err != nil {
		return api.Order{}, err
	}
	if riderLat.Valid && riderLng.Valid {
		order.RiderLocation = &api.Location{Lat: riderLat.Float64, Lng: riderLng.Float64}
	}
	if deliveryLat.Valid && deliveryLng.Valid {
		order.DeliveryLocation = &api.Location{Lat: deliveryLat.Float64, Lng: deliveryLng.Float64}
	}
	return api.PopulateETA(order), nil
}

func locationLat(location *api.Location) any {
	if location == nil {
		return nil
	}
	return location.Lat
}

func locationLng(location *api.Location) any {
	if location == nil {
		return nil
	}
	return location.Lng
}

func opContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 5*time.Second)
}
func newID() (string, error) {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(value[:]), nil
}
func equalBytes(a, b []byte) bool { return subtle.ConstantTimeCompare(a, b) == 1 }

var _ api.Repository = (*Store)(nil)

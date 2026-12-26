package api

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

const locationMaxAge = 30 * time.Second

type Location struct {
	Lat float64 `json:"lat"`
	Lng float64 `json:"lng"`
}

// Order is the public order representation returned by the API.
type Order struct {
	ID                 string    `json:"id"`
	Status             string    `json:"status"`
	Total              float64   `json:"total"`
	CustomerID         string    `json:"customer_id"`
	RestaurantID       string    `json:"restaurant_id"`
	RestaurantLocation Location  `json:"restaurant_location"`
	Load               int       `json:"load"`
	RiderID            string    `json:"rider_id,omitempty"`
	RiderLocation      *Location `json:"rider_location,omitempty"`
	PaymentStatus      string    `json:"payment_status,omitempty"`
}

// CreateOrderRequest is the minimum order data needed for dispatch.
type CreateOrderRequest struct {
	CustomerID         string   `json:"customer_id"`
	RestaurantID       string   `json:"restaurant_id"`
	Total              float64  `json:"total"`
	RestaurantLocation Location `json:"restaurant_location"`
	Load               int      `json:"load"`
}

type orderRecord struct {
	order Order
	body  CreateOrderRequest
}

type Offer struct {
	OfferID string `json:"offer_id"`
	OrderID string `json:"order_id"`
	RiderID string `json:"-"`
	Load    int    `json:"-"`
	Status  string `json:"-"`
}

type Rider struct {
	ID          string
	Token       string
	Capacity    int
	Used        int
	Location    Location
	LocatedAt   time.Time
	HasLocation bool
}

type Actor struct {
	ID       string `json:"id"`
	Token    string `json:"token"`
	Capacity int    `json:"capacity,omitempty"`
}

type ActorsResponse struct {
	Riders      []Actor `json:"riders"`
	Restaurants []Actor `json:"restaurants"`
	Customers   []Actor `json:"customers"`
}

var (
	ErrIdempotencyConflict   = errors.New("idempotency key was already used with a different request")
	ErrInvalidTransition     = errors.New("invalid order status transition")
	ErrOfferUnavailable      = errors.New("offer is no longer available")
	ErrForbidden             = errors.New("invalid rider token")
	ErrPaymentAmountMismatch = errors.New("payment amount does not match order total")
)

// OrderStore is the concurrency-safe process-local domain store.
type OrderStore struct {
	mu             sync.RWMutex
	orders         map[string]orderRecord
	idempotencyMap map[string]string
	riders         map[string]*Rider
	offers         map[string]*Offer
	orderOffers    map[string]string
	watchers       map[string]map[chan Order]struct{}
	paymentEvents  map[string]struct{}
}

func NewOrderStore() *OrderStore {
	return &OrderStore{
		orders:         make(map[string]orderRecord),
		idempotencyMap: make(map[string]string),
		riders:         make(map[string]*Rider),
		offers:         make(map[string]*Offer),
		orderOffers:    make(map[string]string),
		watchers:       make(map[string]map[chan Order]struct{}),
		paymentEvents:  make(map[string]struct{}),
	}
}

func (s *OrderStore) Create(key string, input CreateOrderRequest) (Order, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if id, ok := s.idempotencyMap[key]; ok {
		record := s.orders[id]
		if record.body != input {
			return Order{}, false, ErrIdempotencyConflict
		}
		return record.order, true, nil
	}
	id, err := newID()
	if err != nil {
		return Order{}, false, err
	}
	if input.Load == 0 {
		input.Load = 1
	}
	order := Order{ID: id, Status: "created", Total: input.Total, CustomerID: input.CustomerID,
		RestaurantID: input.RestaurantID, RestaurantLocation: input.RestaurantLocation, Load: input.Load}
	s.orders[id] = orderRecord{order: order, body: input}
	s.idempotencyMap[key] = id
	return order, false, nil
}

func (s *OrderStore) Get(id string) (Order, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	record, ok := s.orders[id]
	return cloneOrder(record.order), ok
}

func (s *OrderStore) UpdateStatus(id, next string) (Order, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	record, ok := s.orders[id]
	if !ok {
		return Order{}, errNotFound
	}
	valid := false
	switch record.order.Status {
	case "created":
		valid = next == "preparing" || next == "ready" || next == "cancelled"
	case "preparing":
		valid = next == "ready" || next == "cancelled"
	case "assigned":
		valid = next == "picked_up"
	case "picked_up":
		valid = next == "delivered"
	}
	if !valid {
		return Order{}, ErrInvalidTransition
	}
	record.order.Status = next
	s.orders[id] = record
	s.publishLocked(record.order)
	return cloneOrder(record.order), nil
}

func (s *OrderStore) AddRider(id, token string, capacity int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.riders[id] = &Rider{ID: id, Token: token, Capacity: capacity}
}

func (s *OrderStore) AuthenticateRider(id, token string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rider, ok := s.riders[id]
	return ok && token != "" && rider.Token == token
}

func (s *OrderStore) SetLocation(id string, location Location, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	rider, ok := s.riders[id]
	if !ok {
		return errNotFound
	}
	rider.Location = location
	rider.LocatedAt = now
	rider.HasLocation = true
	for orderID, record := range s.orders {
		if record.order.RiderID == id {
			loc := location
			record.order.RiderLocation = &loc
			s.orders[orderID] = record
			s.publishLocked(record.order)
		}
	}
	return nil
}

// Subscribe returns a current snapshot, a stream of later order snapshots, and
// an idempotent cleanup function for an SSE client.
func (s *OrderStore) Subscribe(orderID string) (Order, <-chan Order, func(), bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	record, ok := s.orders[orderID]
	if !ok {
		return Order{}, nil, nil, false
	}
	ch := make(chan Order, 8)
	if s.watchers[orderID] == nil {
		s.watchers[orderID] = make(map[chan Order]struct{})
	}
	s.watchers[orderID][ch] = struct{}{}
	var once sync.Once
	cleanup := func() {
		once.Do(func() {
			s.mu.Lock()
			delete(s.watchers[orderID], ch)
			if len(s.watchers[orderID]) == 0 {
				delete(s.watchers, orderID)
			}
			close(ch)
			s.mu.Unlock()
		})
	}
	return cloneOrder(record.order), ch, cleanup, true
}

func (s *OrderStore) publishLocked(order Order) {
	for ch := range s.watchers[order.ID] {
		copy := cloneOrder(order)
		select {
		case ch <- copy:
		default:
			select {
			case <-ch:
			default:
			}
			select {
			case ch <- copy:
			default:
			}
		}
	}
}

func cloneOrder(order Order) Order {
	if order.RiderLocation != nil {
		location := *order.RiderLocation
		order.RiderLocation = &location
	}
	return order
}

func (s *OrderStore) ReadyOrderIDs() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ids := make([]string, 0)
	for id, record := range s.orders {
		if record.order.Status == "ready" {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	return ids
}

// OfferNearest atomically creates at most one outstanding offer for an order.
func (s *OrderStore) OfferNearest(orderID string, now time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	record, ok := s.orders[orderID]
	if !ok {
		return false, errNotFound
	}
	if record.order.Status != "ready" {
		return false, nil
	}
	if _, exists := s.orderOffers[orderID]; exists {
		return false, nil
	}
	var nearest *Rider
	nearestDistance := math.MaxFloat64
	for _, rider := range s.riders {
		if !rider.HasLocation || now.Sub(rider.LocatedAt) > locationMaxAge || rider.Used+record.order.Load > rider.Capacity {
			continue
		}
		distance := distanceMeters(rider.Location, record.order.RestaurantLocation)
		if nearest == nil || distance < nearestDistance || (distance == nearestDistance && rider.ID < nearest.ID) {
			nearest, nearestDistance = rider, distance
		}
	}
	if nearest == nil {
		return false, nil
	}
	offerID, err := newID()
	if err != nil {
		return false, err
	}
	nearest.Used += record.order.Load // reserve capacity while the offer is pending
	s.offers[offerID] = &Offer{OfferID: offerID, OrderID: orderID, RiderID: nearest.ID, Load: record.order.Load, Status: "pending"}
	s.orderOffers[orderID] = offerID
	return true, nil
}

func (s *OrderStore) OffersForRider(riderID string) []Offer {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := make([]Offer, 0)
	for _, offer := range s.offers {
		if offer.RiderID == riderID && offer.Status == "pending" {
			result = append(result, Offer{OfferID: offer.OfferID, OrderID: offer.OrderID})
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].OfferID < result[j].OfferID })
	return result
}

func (s *OrderStore) AcceptOffer(riderID, offerID string) (Order, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	offer, ok := s.offers[offerID]
	if !ok || offer.Status != "pending" || offer.RiderID != riderID {
		return Order{}, ErrOfferUnavailable
	}
	record, ok := s.orders[offer.OrderID]
	if !ok || record.order.Status != "ready" {
		return Order{}, ErrOfferUnavailable
	}
	// The load was reserved when the offer was issued. Accept changes ownership,
	// not the reservation, so capacity cannot be double-counted or exceeded.
	if record.order.Load > s.riders[riderID].Capacity {
		return Order{}, ErrOfferUnavailable
	}
	offer.Status = "accepted"
	record.order.Status = "assigned"
	record.order.RiderID = riderID
	if rider := s.riders[riderID]; rider.HasLocation {
		location := rider.Location
		record.order.RiderLocation = &location
	}
	s.orders[offer.OrderID] = record
	s.publishLocked(record.order)
	return cloneOrder(record.order), nil
}

func (s *OrderStore) ApplyPayment(eventID, orderID string, amount float64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.paymentEvents[eventID]; exists {
		return true, nil
	}
	record, ok := s.orders[orderID]
	if !ok {
		return false, errNotFound
	}
	if math.Round(amount*100) != math.Round(record.order.Total*100) {
		return false, ErrPaymentAmountMismatch
	}
	record.order.PaymentStatus = "succeeded"
	s.orders[orderID] = record
	s.paymentEvents[eventID] = struct{}{}
	s.publishLocked(record.order)
	return false, nil
}

func (s *OrderStore) SeedActors(riders, restaurants, customers, capacity int, near Location) (ActorsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	response := ActorsResponse{
		Riders: make([]Actor, 0, riders), Restaurants: make([]Actor, 0, restaurants), Customers: make([]Actor, 0, customers),
	}
	for i := 0; i < riders; i++ {
		id, err := newID()
		if err != nil {
			return ActorsResponse{}, err
		}
		token, err := newID()
		if err != nil {
			return ActorsResponse{}, err
		}
		rider := &Rider{ID: id, Token: token, Capacity: capacity, Location: near, LocatedAt: time.Now(), HasLocation: true}
		s.riders[id] = rider
		response.Riders = append(response.Riders, Actor{ID: id, Token: token, Capacity: capacity})
	}
	for i := 0; i < restaurants; i++ {
		id, err := newID()
		if err != nil {
			return ActorsResponse{}, err
		}
		token, err := newID()
		if err != nil {
			return ActorsResponse{}, err
		}
		response.Restaurants = append(response.Restaurants, Actor{ID: id, Token: token})
	}
	for i := 0; i < customers; i++ {
		id, err := newID()
		if err != nil {
			return ActorsResponse{}, err
		}
		token, err := newID()
		if err != nil {
			return ActorsResponse{}, err
		}
		response.Customers = append(response.Customers, Actor{ID: id, Token: token})
	}
	return response, nil
}

var errNotFound = errors.New("not found")

// Dispatcher accepts work without performing dispatch in an HTTP handler.
type Dispatcher interface{ Enqueue(orderID string) }

type HandlerOptions struct {
	Store            *OrderStore
	Dispatcher       Dispatcher
	EnableEvalActors bool
	PaymentSecret    string
}

func NewHandler(options HandlerOptions) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("POST /api/orders", createOrder(options.Store))
	mux.HandleFunc("GET /api/orders/{id}", getOrder(options.Store))
	mux.HandleFunc("POST /api/orders/{id}/status", updateStatus(options.Store, options.Dispatcher))
	mux.HandleFunc("POST /api/riders/{id}/location", updateLocation(options.Store, options.Dispatcher))
	mux.HandleFunc("GET /api/riders/{id}/offers", listOffers(options.Store))
	mux.HandleFunc("POST /api/riders/{id}/offers/{offerId}/accept", acceptOffer(options.Store))
	mux.HandleFunc("GET /api/orders/{id}/track", trackOrder(options.Store))
	mux.HandleFunc("POST /api/payments/webhook", paymentWebhook(options.Store, options.PaymentSecret))
	mux.HandleFunc("GET /docs", docsPage)
	mux.HandleFunc("GET /openapi.yaml", openAPIDocument)
	if options.EnableEvalActors {
		mux.HandleFunc("POST /api/eval/actors", seedActors(options.Store))
	}
	return mux
}

func createOrder(store *OrderStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
		if key == "" || len(key) > 200 {
			writeError(w, http.StatusBadRequest, "Idempotency-Key header is required and must be at most 200 characters")
			return
		}
		var input CreateOrderRequest
		if err := decodeJSON(w, r, &input); err != nil {
			writeError(w, http.StatusBadRequest, "request body must be a valid order JSON object")
			return
		}
		input.CustomerID, input.RestaurantID = strings.TrimSpace(input.CustomerID), strings.TrimSpace(input.RestaurantID)
		if input.CustomerID == "" || input.RestaurantID == "" || input.Total <= 0 || input.Load < 0 || !validLocation(input.RestaurantLocation) {
			writeError(w, http.StatusBadRequest, "customer_id and restaurant_id are required; total and load must be positive; restaurant_location must be valid")
			return
		}
		order, replayed, err := store.Create(key, input)
		if errors.Is(err, ErrIdempotencyConflict) {
			writeError(w, http.StatusConflict, err.Error())
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, "could not create order")
			return
		}
		status := http.StatusCreated
		if replayed {
			status = http.StatusOK
		}
		writeJSON(w, status, order)
	}
}

func getOrder(store *OrderStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		order, ok := store.Get(r.PathValue("id"))
		if !ok {
			writeError(w, http.StatusNotFound, "order not found")
			return
		}
		writeJSON(w, http.StatusOK, order)
	}
}

func updateStatus(store *OrderStore, dispatcher Dispatcher) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var input struct {
			Status string `json:"status"`
		}
		if err := decodeJSON(w, r, &input); err != nil {
			writeError(w, http.StatusBadRequest, "request body must contain a status")
			return
		}
		order, err := store.UpdateStatus(r.PathValue("id"), strings.TrimSpace(input.Status))
		if errors.Is(err, errNotFound) {
			writeError(w, http.StatusNotFound, "order not found")
			return
		}
		if errors.Is(err, ErrInvalidTransition) {
			writeError(w, http.StatusConflict, err.Error())
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, "could not update order")
			return
		}
		writeJSON(w, http.StatusOK, order)
		if order.Status == "ready" && dispatcher != nil {
			dispatcher.Enqueue(order.ID)
		}
	}
}

func updateLocation(store *OrderStore, dispatcher Dispatcher) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if !authorized(store, id, r) {
			writeError(w, http.StatusUnauthorized, ErrForbidden.Error())
			return
		}
		var location Location
		if err := decodeJSON(w, r, &location); err != nil || !validLocation(location) {
			writeError(w, http.StatusBadRequest, "lat and lng must be valid coordinates")
			return
		}
		if err := store.SetLocation(id, location, time.Now()); errors.Is(err, errNotFound) {
			writeError(w, http.StatusNotFound, "rider not found")
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]string{"status": "location_updated"})
		if dispatcher != nil {
			for _, orderID := range store.ReadyOrderIDs() {
				dispatcher.Enqueue(orderID)
			}
		}
	}
}

func listOffers(store *OrderStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if !authorized(store, id, r) {
			writeError(w, http.StatusUnauthorized, ErrForbidden.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string][]Offer{"offers": store.OffersForRider(id)})
	}
}

func acceptOffer(store *OrderStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if !authorized(store, id, r) {
			writeError(w, http.StatusUnauthorized, ErrForbidden.Error())
			return
		}
		order, err := store.AcceptOffer(id, r.PathValue("offerId"))
		if errors.Is(err, ErrOfferUnavailable) {
			writeError(w, http.StatusConflict, err.Error())
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, "could not accept offer")
			return
		}
		writeJSON(w, http.StatusOK, order)
	}
}

func seedActors(store *OrderStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var input struct {
			Riders        int      `json:"riders"`
			Restaurants   int      `json:"restaurants"`
			Customers     int      `json:"customers"`
			Near          Location `json:"near"`
			RiderCapacity int      `json:"rider_capacity"`
		}
		if err := decodeJSON(w, r, &input); err != nil || input.Riders < 0 || input.Restaurants < 0 || input.Customers < 0 || input.RiderCapacity <= 0 || !validLocation(input.Near) {
			writeError(w, http.StatusBadRequest, "invalid actor counts, rider_capacity, or near coordinates")
			return
		}
		if input.Riders+input.Restaurants+input.Customers > 10000 {
			writeError(w, http.StatusBadRequest, "at most 10000 actors may be created per request")
			return
		}
		actors, err := store.SeedActors(input.Riders, input.Restaurants, input.Customers, input.RiderCapacity, input.Near)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "could not create evaluation actors")
			return
		}
		writeJSON(w, http.StatusCreated, actors)
	}
}

func authorized(store *OrderStore, riderID string, r *http.Request) bool {
	token := strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
	if token == r.Header.Get("Authorization") {
		token = strings.TrimSpace(r.Header.Get("X-Rider-Token"))
	}
	return store.AuthenticateRider(riderID, token)
}

func validLocation(location Location) bool {
	return !math.IsNaN(location.Lat) && !math.IsNaN(location.Lng) && location.Lat >= -90 && location.Lat <= 90 && location.Lng >= -180 && location.Lng <= 180
}
func distanceMeters(a, b Location) float64 {
	// Haversine distance in meters accounts for longitude convergence by latitude.
	const earthRadiusMeters = 6371000
	toRadians := func(degrees float64) float64 { return degrees * math.Pi / 180 }
	dLat := toRadians(b.Lat - a.Lat)
	dLng := toRadians(b.Lng - a.Lng)
	lat1, lat2 := toRadians(a.Lat), toRadians(b.Lat)
	h := math.Sin(dLat/2)*math.Sin(dLat/2) + math.Cos(lat1)*math.Cos(lat2)*math.Sin(dLng/2)*math.Sin(dLng/2)
	return earthRadiusMeters * 2 * math.Asin(math.Sqrt(h))
}

func decodeJSON(w http.ResponseWriter, r *http.Request, destination any) error {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(destination); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return errors.New("request must contain one JSON value")
	}
	return nil
}

func newID() (string, error) {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(value[:]), nil
}
func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

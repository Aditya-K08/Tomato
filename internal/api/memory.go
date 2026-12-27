package api

import (
	"crypto/sha256"
	"crypto/subtle"
	"math"
	"reflect"
	"sort"
	"sync"
	"time"
)

type orderRecord struct {
	order Order
	body  CreateOrderRequest
}

type paymentEventRecord struct {
	orderID string
	cents   int64
}

type Rider struct {
	ID          string
	TokenHash   [32]byte
	Capacity    int
	Used        int
	Location    Location
	LocatedAt   time.Time
	HasLocation bool
}

// OrderStore is the concurrency-safe process-local domain store.
type OrderStore struct {
	mu             sync.RWMutex
	orders         map[string]orderRecord
	history        map[string][]Event
	idempotencyMap map[string]string
	riders         map[string]*Rider
	restaurants    map[string][32]byte
	customers      map[string][32]byte
	locations      map[string]Location
	offers         map[string]*Offer
	orderOffers    map[string]string
	lastExpired    map[string]map[string]time.Time
	paymentEvents  map[string]paymentEventRecord
}

func NewOrderStore() *OrderStore {
	return &OrderStore{
		orders:         make(map[string]orderRecord),
		history:        make(map[string][]Event),
		idempotencyMap: make(map[string]string),
		riders:         make(map[string]*Rider),
		restaurants:    make(map[string][32]byte),
		customers:      make(map[string][32]byte),
		locations:      make(map[string]Location),
		offers:         make(map[string]*Offer),
		orderOffers:    make(map[string]string),
		lastExpired:    make(map[string]map[string]time.Time),
		paymentEvents:  make(map[string]paymentEventRecord),
	}
}

func (s *OrderStore) Create(key string, input CreateOrderRequest) (Order, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if input.RestaurantLocation == nil {
		input.RestaurantLocation = &Location{}
	}
	if input.Load == 0 {
		input.Load = 1
	}
	if id, ok := s.idempotencyMap[key]; ok {
		record := s.orders[id]
		if !reflect.DeepEqual(record.body, input) {
			return Order{}, false, ErrIdempotencyConflict
		}
		return PopulateETA(record.order), true, nil
	}
	id, err := newID()
	if err != nil {
		return Order{}, false, err
	}
	order := Order{ID: id, Status: Placed, PlacedAt: time.Now().UTC(), PaymentStatus: "pending", Total: input.Total, CustomerID: input.CustomerID,
		RestaurantID: input.RestaurantID, RestaurantLocation: *input.RestaurantLocation,
		DeliveryLocation: cloneLocation(input.DeliveryLocation), Load: input.Load}
	s.orders[id] = orderRecord{order: order, body: input}
	s.idempotencyMap[key] = id
	s.record(id, Placed, order.PlacedAt)
	return PopulateETA(order), false, nil
}

func (s *OrderStore) HasActiveOffer(orderID string) (bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	offerID, ok := s.orderOffers[orderID]
	if !ok {
		return false, nil
	}
	offer := s.offers[offerID]
	return offer != nil && (offer.Status == "pending" || offer.Status == "accepted"), nil
}

func (s *OrderStore) Get(id string) (Order, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	record, ok := s.orders[id]
	return PopulateETA(record.order), ok, nil
}

func (s *OrderStore) UpdateStatus(id, next string) (Order, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	record, ok := s.orders[id]
	if !ok {
		return Order{}, ErrNotFound
	}
	if !LegalTransition(record.order.Status, next, record.order.PaymentStatus, record.order.RiderID) {
		return Order{}, ErrInvalidTransition
	}
	record.order.Status = next
	s.record(id, next, time.Now())
	if next == Delivered && record.order.RiderID != "" {
		if rider := s.riders[record.order.RiderID]; rider != nil {
			rider.Used -= record.order.Load
			if rider.Used < 0 {
				rider.Used = 0
			}
		}
	}
	s.orders[id] = record

	return PopulateETA(record.order), nil
}

func (s *OrderStore) ProvisionRider(capacity int, location *Location) (Actor, error) {
	id, err := newID()
	if err != nil {
		return Actor{}, err
	}
	token, err := newID()
	if err != nil {
		return Actor{}, err
	}
	rider := &Rider{ID: id, TokenHash: sha256.Sum256([]byte(token)), Capacity: capacity}
	if location != nil {
		rider.Location, rider.LocatedAt, rider.HasLocation = *location, time.Now(), true
	}
	s.mu.Lock()
	s.riders[id] = rider
	s.mu.Unlock()
	return Actor{ID: id, Token: token, Capacity: capacity}, nil
}

func (s *OrderStore) ProvisionRestaurant() (Actor, error) {
	id, err := newID()
	if err != nil {
		return Actor{}, err
	}
	token, err := newID()
	if err != nil {
		return Actor{}, err
	}
	hash := sha256.Sum256([]byte(token))
	s.mu.Lock()
	s.restaurants[id] = hash
	s.mu.Unlock()
	return Actor{ID: id, Token: token}, nil
}

func (s *OrderStore) AuthenticateRider(id, token string) (bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rider, ok := s.riders[id]
	digest := sha256.Sum256([]byte(token))
	return ok && token != "" && subtle.ConstantTimeCompare(rider.TokenHash[:], digest[:]) == 1, nil
}

func (s *OrderStore) AuthenticateRestaurant(id, token string) (bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	hash, ok := s.restaurants[id]
	if !ok || token == "" {
		return false, nil
	}
	provided := sha256.Sum256([]byte(token))
	return subtle.ConstantTimeCompare(hash[:], provided[:]) == 1, nil
}

func (s *OrderStore) AuthenticateCustomer(id, token string) (bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	hash, ok := s.customers[id]
	digest := sha256.Sum256([]byte(token))
	return ok && token != "" && subtle.ConstantTimeCompare(hash[:], digest[:]) == 1, nil
}

func (s *OrderStore) ActorLocations(restaurant, customer string) (*Location, *Location, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var pickup, dropoff *Location
	if v, ok := s.locations[restaurant]; ok {
		pickup = &v
	}
	if v, ok := s.locations[customer]; ok {
		dropoff = &v
	}
	_, knownRestaurant := s.restaurants[restaurant]
	_, knownCustomer := s.customers[customer]
	return pickup, dropoff, knownRestaurant && knownCustomer, nil
}

func (s *OrderStore) SetLocation(id string, location Location, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	rider, ok := s.riders[id]
	if !ok {
		return ErrNotFound
	}
	rider.Location = location
	rider.LocatedAt = now
	rider.HasLocation = true
	for orderID, record := range s.orders {
		if record.order.RiderID == id && (record.order.Status == Ready || record.order.Status == PickedUp) {
			loc := location
			record.order.RiderLocation = &loc
			record.order.RiderLocationAt = &now
			s.orders[orderID] = record

		}
	}
	return nil
}

func (s *OrderStore) ReadyOrderIDs() ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	ids := make([]string, 0)
	for id, record := range s.orders {
		if record.order.Status != Ready || record.order.RiderID != "" {
			continue
		}
		if offer := s.offers[s.orderOffers[id]]; offer != nil {
			if now.Before(offer.ExpiresAt) {
				continue
			}
			s.riders[offer.RiderID].Used -= offer.Load
			if s.lastExpired[id] == nil {
				s.lastExpired[id] = make(map[string]time.Time)
			}
			s.lastExpired[id][offer.RiderID] = offer.ExpiresAt
			s.record(id, "OFFER_EXPIRED", now)
			delete(s.offers, offer.OfferID)
			delete(s.orderOffers, id)
		}
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids, nil
}

// OfferNearest atomically creates at most one outstanding offer for an order.
func (s *OrderStore) OfferNearest(orderID string, now time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	record, ok := s.orders[orderID]
	if !ok {
		return false, ErrNotFound
	}
	if record.order.Status != Ready || record.order.RiderID != "" {
		return false, nil
	}
	if _, exists := s.orderOffers[orderID]; exists {
		return false, nil
	}
	var nearest *Rider
	nearestDistance := math.MaxFloat64
	var lastTried time.Time
	for _, rider := range s.riders {
		if !rider.HasLocation || now.Sub(rider.LocatedAt) >= LocationMaxAge || rider.Used+record.order.Load > rider.Capacity {
			continue
		}
		distance := distanceMeters(rider.Location, record.order.RestaurantLocation)
		if distance > DispatchRadiusMeters {
			continue
		}
		tried := s.lastExpired[orderID][rider.ID]
		if nearest == nil || tried.Before(lastTried) || (tried.Equal(lastTried) && (distance < nearestDistance || distance == nearestDistance && rider.ID < nearest.ID)) {
			lastTried, nearest, nearestDistance = tried, rider, distance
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
	s.offers[offerID] = &Offer{OfferID: offerID, OrderID: orderID, RiderID: nearest.ID, Load: record.order.Load, Status: "pending", ExpiresAt: now.Add(OfferLifetime)}
	s.orderOffers[orderID] = offerID
	s.record(orderID, "OFFERED", now)
	return true, nil
}

func (s *OrderStore) OffersForRider(riderID string) ([]Offer, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := make([]Offer, 0)
	for _, offer := range s.offers {
		if offer.RiderID == riderID && offer.Status == "pending" && time.Now().Before(offer.ExpiresAt) {
			result = append(result, Offer{OfferID: offer.OfferID, OrderID: offer.OrderID})
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].OfferID < result[j].OfferID })
	return result, nil
}

func (s *OrderStore) AcceptOffer(riderID, offerID string) (Order, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	offer, ok := s.offers[offerID]
	if !ok || offer.Status != "pending" || offer.RiderID != riderID || !time.Now().Before(offer.ExpiresAt) || time.Since(s.riders[riderID].LocatedAt) >= LocationMaxAge {
		return Order{}, ErrOfferUnavailable
	}
	record, ok := s.orders[offer.OrderID]
	if !ok || record.order.Status != Ready || record.order.RiderID != "" {
		return Order{}, ErrOfferUnavailable
	}
	// The load was reserved when the offer was issued. Accept changes ownership,
	// not the reservation, so capacity cannot be double-counted or exceeded.
	if record.order.Load > s.riders[riderID].Capacity {
		return Order{}, ErrOfferUnavailable
	}
	offer.Status = "accepted"
	record.order.Status = Ready
	record.order.RiderID = riderID
	s.record(offer.OrderID, "ASSIGNED", time.Now())
	if rider := s.riders[riderID]; rider.HasLocation {
		location := rider.Location
		record.order.RiderLocation = &location
		seen := rider.LocatedAt
		record.order.RiderLocationAt = &seen
	}
	s.orders[offer.OrderID] = record

	return PopulateETA(record.order), nil
}

func (s *OrderStore) ApplyPayment(eventID, orderID string, amount Cents) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cents := int64(amount)
	if existing, exists := s.paymentEvents[eventID]; exists {
		if existing.orderID != orderID || existing.cents != cents {
			return false, ErrPaymentEventConflict
		}
		return true, nil
	}
	record, ok := s.orders[orderID]
	if !ok {
		return false, ErrNotFound
	}
	if amount != record.order.Total {
		return false, ErrPaymentAmountMismatch
	}
	if record.order.Status == Cancelled || record.order.PaymentStatus == "succeeded" {
		return false, ErrPaymentEventConflict
	}
	record.order.PaymentStatus = "succeeded"
	s.record(orderID, "PAYMENT_SUCCEEDED", time.Now())
	s.orders[orderID] = record
	s.paymentEvents[eventID] = paymentEventRecord{orderID: orderID, cents: cents}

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
		rider := &Rider{ID: id, TokenHash: sha256.Sum256([]byte(token)), Capacity: capacity, Location: near, LocatedAt: time.Now(), HasLocation: true}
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
		s.restaurants[id] = sha256.Sum256([]byte(token))
		s.locations[id] = near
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
		s.customers[id] = sha256.Sum256([]byte(token))
		s.locations[id] = near
		response.Customers = append(response.Customers, Actor{ID: id, Token: token})
	}
	return response, nil
}

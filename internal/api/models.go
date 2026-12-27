package api

import (
	"errors"
	"time"
)

type Location struct {
	Lat float64 `json:"lat"`
	Lng float64 `json:"lng"`
}

// Order is the public order representation returned by the API.
type Order struct {
	ID                 string     `json:"id"`
	Status             string     `json:"status"`
	Total              Cents      `json:"total"`
	CustomerID         string     `json:"customer_id"`
	RestaurantID       string     `json:"restaurant_id"`
	RestaurantLocation Location   `json:"restaurant_location"`
	DeliveryLocation   *Location  `json:"delivery_location,omitempty"`
	Load               int        `json:"load"`
	RiderID            string     `json:"rider_id,omitempty"`
	RiderLocation      *Location  `json:"rider_location,omitempty"`
	ETASeconds         *int64     `json:"eta_seconds,omitempty"`
	PaymentStatus      string     `json:"payment_status"`
	PlacedAt           time.Time  `json:"placed_at"`
	RiderLocationAt    *time.Time `json:"rider_location_at,omitempty"`
}

// CreateOrderRequest is the minimum order data needed for dispatch.
type CreateOrderRequest struct {
	CustomerID         string    `json:"customer_id"`
	RestaurantID       string    `json:"restaurant_id"`
	Total              Cents     `json:"total"`
	RestaurantLocation *Location `json:"restaurant_location,omitempty"`
	DeliveryLocation   *Location `json:"delivery_location,omitempty"`
	Load               int       `json:"load"`
}

type Offer struct {
	OfferID   string    `json:"offer_id"`
	OrderID   string    `json:"order_id"`
	RiderID   string    `json:"-"`
	Load      int       `json:"-"`
	Status    string    `json:"-"`
	ExpiresAt time.Time `json:"-"`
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

// Repository contains the operations shared by development and PostgreSQL
// implementations. Methods that change assignment state are atomic.
type Repository interface {
	Create(string, CreateOrderRequest) (Order, bool, error)
	Get(string) (Order, bool, error)
	History(string) (History, bool, error)
	UpdateStatus(string, string) (Order, error)
	AuthenticateRider(string, string) (bool, error)
	AuthenticateRestaurant(string, string) (bool, error)
	AuthenticateCustomer(string, string) (bool, error)
	ActorLocations(string, string) (*Location, *Location, bool, error)
	SetLocation(string, Location, time.Time) error
	OfferNearest(string, time.Time) (bool, error)
	HasActiveOffer(string) (bool, error)
	OffersForRider(string) ([]Offer, error)
	AcceptOffer(string, string) (Order, error)
	ApplyPayment(string, string, Cents) (bool, error)
	SeedActors(int, int, int, int, Location) (ActorsResponse, error)
	ProvisionRider(int, *Location) (Actor, error)
	ProvisionRestaurant() (Actor, error)
	ProvisionCustomer() (Actor, error)
}

var (
	ErrIdempotencyConflict   = errors.New("idempotency key was already used with a different request")
	ErrInvalidTransition     = errors.New("invalid order status transition")
	ErrOfferUnavailable      = errors.New("offer is no longer available")
	ErrPaymentAmountMismatch = errors.New("payment amount does not match order total")
	ErrPaymentEventConflict  = errors.New("payment conflicts with the order or an existing event")
	ErrNotFound              = errors.New("not found")
)

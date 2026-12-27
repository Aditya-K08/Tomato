package api

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"strings"
	"time"
)

func createOrder(options HandlerOptions) http.HandlerFunc {
	store := options.Store
	return func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
		if key == "" || len(key) > 200 || len(r.Header.Values("Idempotency-Key")) != 1 {
			writeError(w, http.StatusBadRequest, "Idempotency-Key header is required and must be at most 200 characters")
			return
		}
		input := CreateOrderRequest{Load: 1}
		if err := decodeJSON(w, r, &input); err != nil {
			writeError(w, http.StatusBadRequest, "request body must be a valid order JSON object")
			return
		}
		input.CustomerID, input.RestaurantID = strings.TrimSpace(input.CustomerID), strings.TrimSpace(input.RestaurantID)
		if input.CustomerID == "" {
			input.CustomerID = principal(r).Subject
		}
		if input.CustomerID != principal(r).Subject {
			writeError(w, 403, "customer mismatch")
			return
		}
		if input.RestaurantID == "" || len(input.RestaurantID) > 128 || !validTotal(input.Total) || input.Load < 1 || input.Load > 100000 || (input.RestaurantLocation != nil && !validLocation(*input.RestaurantLocation)) || (input.DeliveryLocation != nil && !validLocation(*input.DeliveryLocation)) {
			writeError(w, http.StatusBadRequest, "invalid restaurant_id, total, load or coordinates")
			return
		}
		pickup, delivery, known, err := store.ActorLocations(input.RestaurantID, input.CustomerID)
		if err != nil {
			writeError(w, 500, "could not load actors")
			return
		}
		if !known {
			writeError(w, 400, "unknown customer or restaurant")
			return
		}
		if input.RestaurantLocation == nil {
			input.RestaurantLocation = pickup
		}
		if input.DeliveryLocation == nil {
			input.DeliveryLocation = delivery
		}
		if input.RestaurantLocation == nil || input.DeliveryLocation == nil {
			writeError(w, 400, "pickup and delivery coordinates required")
			return
		}
		key = input.CustomerID + ":" + key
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

func getOrder(options HandlerOptions) http.HandlerFunc {
	store := options.Store
	return func(w http.ResponseWriter, r *http.Request) {
		order, ok, err := store.Get(r.PathValue("id"))
		if err != nil {
			writeError(w, http.StatusInternalServerError, "could not load order")
			return
		}
		if !ok {
			writeError(w, http.StatusNotFound, "order not found")
			return
		}
		if !canRead(w, r, order) {
			return
		}
		writeJSON(w, http.StatusOK, order)
	}
}

func updateStatus(options HandlerOptions) http.HandlerFunc {
	store, dispatcher := options.Store, options.Dispatcher
	return func(w http.ResponseWriter, r *http.Request) {
		current, exists, err := store.Get(r.PathValue("id"))
		if err != nil {
			writeError(w, http.StatusInternalServerError, "could not load order")
			return
		}
		if !exists {
			writeError(w, http.StatusNotFound, "order not found")
			return
		}
		var input struct {
			Status string `json:"status"`
		}
		if err := decodeJSON(w, r, &input); err != nil {
			writeError(w, http.StatusBadRequest, "request body must contain a status")
			return
		}
		next := strings.ToUpper(strings.TrimSpace(input.Status))
		switch next {
		case Accepted, Ready, PickedUp, Delivered, Cancelled:
		default:
			writeError(w, 400, "invalid status")
			return
		}
		if !canChange(principal(r), current, next) {
			writeError(w, 403, "role or order ownership does not allow that status")
			return
		}
		order, err := store.UpdateStatus(current.ID, next)
		if errors.Is(err, ErrNotFound) {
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
		if options.Tracker != nil {
			options.Tracker.Notify(order.ID)
		}
		writeJSON(w, http.StatusOK, order)
		if order.Status == Ready && dispatcher != nil {
			dispatcher.Enqueue(order.ID)
		}
	}
}

func updateLocation(store Repository) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		var location Location
		if err := decodeJSON(w, r, &location); err != nil || !validLocation(location) {
			writeError(w, http.StatusBadRequest, "lat and lng must be valid coordinates")
			return
		}
		if err := store.SetLocation(id, location, time.Now()); err != nil {
			if errors.Is(err, ErrNotFound) {
				writeError(w, http.StatusNotFound, "rider not found")
			} else {
				writeError(w, http.StatusInternalServerError, "could not update rider location")
			}
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]string{"status": "location_updated"})
	}
}

func listOffers(store Repository) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		offers, err := store.OffersForRider(id)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "could not load rider offers")
			return
		}
		writeJSON(w, http.StatusOK, map[string][]Offer{"offers": offers})
	}
}

func acceptOffer(options HandlerOptions) http.HandlerFunc {
	store := options.Store
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		order, err := store.AcceptOffer(id, r.PathValue("offerId"))
		if errors.Is(err, ErrOfferUnavailable) {
			writeError(w, http.StatusConflict, err.Error())
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, "could not accept offer")
			return
		}
		if options.Tracker != nil {
			options.Tracker.Notify(order.ID)
		}
		writeJSON(w, http.StatusOK, order)
	}
}

func seedActors(options HandlerOptions) http.HandlerFunc {
	store := options.Store
	return func(w http.ResponseWriter, r *http.Request) {
		var input struct {
			Riders        int       `json:"riders"`
			Restaurants   int       `json:"restaurants"`
			Customers     int       `json:"customers"`
			Near          *Location `json:"near"`
			RiderCapacity int       `json:"rider_capacity"`
		}
		if err := decodeJSON(w, r, &input); err != nil || input.Riders < 0 || input.Restaurants < 0 || input.Customers < 0 || input.RiderCapacity <= 0 || input.RiderCapacity > 100000 || input.Near == nil || !validLocation(*input.Near) {
			writeError(w, http.StatusBadRequest, "invalid actor counts, rider_capacity, or near coordinates")
			return
		}
		total := 0
		for _, count := range []int{input.Riders, input.Restaurants, input.Customers} {
			if count > 10000-total {
				writeError(w, http.StatusBadRequest, "at most 10000 actors may be created per request")
				return
			}
			total += count
		}
		actors, err := store.SeedActors(input.Riders, input.Restaurants, input.Customers, input.RiderCapacity, *input.Near)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "could not create evaluation actors")
			return
		}
		for role, group := range map[string][]Actor{"rider": actors.Riders, "restaurant": actors.Restaurants, "customer": actors.Customers} {
			for i := range group {
				if options.issue(role, &group[i]) != nil {
					writeError(w, 500, "token issuance failed")
					return
				}
			}
		}
		writeJSON(w, 201, actors)
	}
}

func provisionRider(options HandlerOptions) http.HandlerFunc {
	store := options.Store
	return func(w http.ResponseWriter, r *http.Request) {
		var input struct {
			Capacity int       `json:"capacity"`
			Location *Location `json:"location,omitempty"`
		}
		if err := decodeJSON(w, r, &input); err != nil || input.Capacity <= 0 || input.Capacity > 100000 || (input.Location != nil && !validLocation(*input.Location)) {
			writeError(w, http.StatusBadRequest, "capacity must be between 1 and 100000; location, when provided, must be valid")
			return
		}
		actor, err := store.ProvisionRider(input.Capacity, input.Location)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "could not provision rider")
			return
		}
		if options.issue("rider", &actor) != nil {
			writeError(w, 500, "token issuance failed")
			return
		}
		writeJSON(w, 201, actor)
	}
}

func provisionRestaurant(options HandlerOptions) http.HandlerFunc {
	store := options.Store
	return func(w http.ResponseWriter, r *http.Request) {
		actor, err := store.ProvisionRestaurant()
		if err != nil {
			writeError(w, http.StatusInternalServerError, "could not provision restaurant")
			return
		}
		if options.issue("restaurant", &actor) != nil {
			writeError(w, 500, "token issuance failed")
			return
		}
		writeJSON(w, 201, actor)
	}
}

func validLocation(location Location) bool {
	return !math.IsNaN(location.Lat) && !math.IsNaN(location.Lng) && location.Lat >= -90 && location.Lat <= 90 && location.Lng >= -180 && location.Lng <= 180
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

package api

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
)

// Order is the public order representation returned by the API.
type Order struct {
	ID           string  `json:"id"`
	Status       string  `json:"status"`
	Total        float64 `json:"total"`
	CustomerID   string  `json:"customer_id"`
	RestaurantID string  `json:"restaurant_id"`
}

// CreateOrderRequest contains the fields required to create an order.
type CreateOrderRequest struct {
	CustomerID   string  `json:"customer_id"`
	RestaurantID string  `json:"restaurant_id"`
	Total        float64 `json:"total"`
}

type orderRecord struct {
	order Order
	body  CreateOrderRequest
}

// OrderStore is the persistence boundary used by the HTTP handlers.
type OrderStore interface {
	Create(idempotencyKey string, input CreateOrderRequest) (Order, bool, error)
	Get(id string) (Order, bool)
}

var ErrIdempotencyConflict = errors.New("idempotency key was already used with a different request")

// MemoryOrderStore is a concurrency-safe starter store. It is process-local and
// should be replaced with durable storage before running multiple instances.
type MemoryOrderStore struct {
	mu             sync.RWMutex
	orders         map[string]orderRecord
	idempotencyMap map[string]string
}

func NewMemoryOrderStore() *MemoryOrderStore {
	return &MemoryOrderStore{
		orders:         make(map[string]orderRecord),
		idempotencyMap: make(map[string]string),
	}
}

func (s *MemoryOrderStore) Create(key string, input CreateOrderRequest) (Order, bool, error) {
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
	order := Order{
		ID:           id,
		Status:       "created",
		Total:        input.Total,
		CustomerID:   input.CustomerID,
		RestaurantID: input.RestaurantID,
	}
	s.orders[id] = orderRecord{order: order, body: input}
	s.idempotencyMap[key] = id
	return order, false, nil
}

func (s *MemoryOrderStore) Get(id string) (Order, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	record, ok := s.orders[id]
	return record.order, ok
}

// NewHandler builds the HTTP API routes for order creation and retrieval.
func NewHandler(store OrderStore) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("POST /api/orders", createOrder(store))
	mux.HandleFunc("GET /api/orders/{id}", getOrder(store))
	return mux
}

func createOrder(store OrderStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
		if key == "" || len(key) > 200 {
			writeError(w, http.StatusBadRequest, "Idempotency-Key header is required and must be at most 200 characters")
			return
		}

		r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
		decoder := json.NewDecoder(r.Body)
		decoder.DisallowUnknownFields()
		var input CreateOrderRequest
		if err := decoder.Decode(&input); err != nil {
			writeError(w, http.StatusBadRequest, "request body must be a valid order JSON object")
			return
		}
		if err := decoder.Decode(&struct{}{}); err != io.EOF {
			writeError(w, http.StatusBadRequest, "request body must contain exactly one JSON object")
			return
		}
		input.CustomerID = strings.TrimSpace(input.CustomerID)
		input.RestaurantID = strings.TrimSpace(input.RestaurantID)
		if input.CustomerID == "" || input.RestaurantID == "" || input.Total <= 0 {
			writeError(w, http.StatusBadRequest, "customer_id and restaurant_id are required, and total must be greater than zero")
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

func getOrder(store OrderStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		order, ok := store.Get(r.PathValue("id"))
		if !ok {
			writeError(w, http.StatusNotFound, "order not found")
			return
		}
		writeJSON(w, http.StatusOK, order)
	}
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

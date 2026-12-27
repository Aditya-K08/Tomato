package api

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
)

// Missing latitude or longitude must not silently route a rider to (0,0).
func (l *Location) UnmarshalJSON(raw []byte) error {
	var input struct{ Lat, Lng *float64 }
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		return err
	}
	if input.Lat == nil || input.Lng == nil {
		return errors.New("lat and lng are required")
	}
	l.Lat, l.Lng = *input.Lat, *input.Lng
	if !validLocation(*l) {
		return errors.New("invalid location")
	}
	return nil
}

func provisionCustomer(o HandlerOptions) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		customer, err := o.Store.ProvisionCustomer()
		if err != nil || o.issue("customer", &customer) != nil {
			writeError(w, 500, "could not provision customer")
			return
		}
		writeJSON(w, 201, customer)
	}
}

func (s *OrderStore) ProvisionCustomer() (Actor, error) {
	id, err := newID()
	if err != nil {
		return Actor{}, err
	}
	token, err := newID()
	if err != nil {
		return Actor{}, err
	}
	s.mu.Lock()
	s.customers[id] = sha256.Sum256([]byte(token))
	s.mu.Unlock()
	return Actor{ID: id, Token: token}, nil
}

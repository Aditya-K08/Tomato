package api

import (
	"net/http"
	"slices"
	"time"
)

const HistoryLimit = 50

// Event is deliberately small. No credentials, rider identifiers, payment
// payloads or GPS coordinates are retained in the history.
type Event struct {
	Type string    `json:"type"`
	At   time.Time `json:"at"`
}

type History struct {
	Order     Order   `json:"-"`
	Events    []Event `json:"events"`
	Truncated bool    `json:"truncated"`
}

// NewHistory accepts the most recent events in chronological order. A
// missing PLACED can mean the order predates event capture.
func NewHistory(order Order, events []Event) History {
	if len(events) > HistoryLimit {
		events = events[len(events)-HistoryLimit:]
	}
	return History{Order: order, Events: events, Truncated: len(events) == 0 || events[0].Type != Placed}
}

func (s *OrderStore) record(id, kind string, at time.Time) {
	events := append(s.history[id], Event{Type: kind, At: at.UTC()})
	if len(events) > HistoryLimit {
		events = events[1:]
	}
	s.history[id] = events
}

func (s *OrderStore) History(id string) (History, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	record, ok := s.orders[id]
	if !ok {
		return History{}, false, nil
	}
	return NewHistory(PopulateETA(record.order), slices.Clone(s.history[id])), true, nil
}

func (h HandlerOptions) timeline(w http.ResponseWriter, r *http.Request) {
	tools := supportTools{h.Store, principal(r)}
	history, code, msg := tools.getOrder(r.PathValue("id"))
	if code != 0 {
		writeError(w, code, msg)
		return
	}
	writeJSON(w, 200, map[string]any{"order_id": history.Order.ID, "status": history.Order.Status, "events": history.Events, "truncated": history.Truncated})
}

package api

import (
	"fmt"
	"math"
	"net/http"
	"strings"
	"unicode"

	"tomato/internal/telemetry"
)

// A small multinomial Naive Bayes classifier selects read-only tools locally.
// Neither the input text nor the classifier can supply facts about an order.
type intentModel struct {
	frequency map[string][2]int
	totals    [2]int
}

func words(s string) []string {
	return strings.FieldsFunc(strings.ToLower(s), func(r rune) bool { return !unicode.IsLetter(r) })
}

func trainIntents(examples [2]string) intentModel {
	m := intentModel{frequency: make(map[string][2]int)}
	for i, corpus := range examples {
		for _, word := range words(corpus) {
			counts := m.frequency[word]
			counts[i]++
			m.frequency[word] = counts
			m.totals[i]++
		}
	}
	return m
}

var intents = trainIntents([2]string{
	"where is my order where is my food track rider location delivery status when will it arrive arrival time eta update current position",
	"why is it late why is my order delayed what caused the delay why taking so long still waiting late slow overdue stuck reason delays",
})

func (m intentModel) asksWhy(q string) bool {
	var score [2]float64
	for _, word := range words(q) {
		if counts, ok := m.frequency[word]; ok {
			for i, n := range counts {
				score[i] += math.Log(float64(n+1) / float64(m.totals[i]+len(m.frequency)))
			}
		}
	}
	return score[1] > score[0]
}

// Each tool operates on one authorized snapshot so an answer cannot mix two
// different stages of the same delivery.
type supportTools struct {
	store Repository
	actor *identity
}

func (t supportTools) getOrder(id string) (History, int, string) {
	o, ok, err := t.store.History(id)
	if err != nil {
		return History{}, 503, "order lookup unavailable"
	}
	if !ok {
		return History{}, 404, "order not found"
	}
	if t.actor.Role != "admin" && t.actor.Subject != o.Order.CustomerID {
		return History{}, 403, "order access denied"
	}
	return o, 0, ""
}

func (supportTools) classifyDelay(o Order) (string, string) {
	switch o.Status {
	case Cancelled:
		return "CANCELLED", "This order was cancelled."
	case Delivered:
		return "DELIVERED", "Delivery is complete."
	case Placed:
		if o.PaymentStatus != "succeeded" {
			return "AWAITING_PAYMENT", "Payment has not been confirmed."
		}
		return "AWAITING_RESTAURANT", "The restaurant has not accepted the order yet."
	case Accepted:
		return "PREPARING", "The restaurant has accepted the order and has yet to mark it ready."
	case Ready, PickedUp:
		if o.RiderID == "" {
			return "AWAITING_RIDER", "The food is ready and a rider has yet to accept."
		}
		if o.RiderLocation == nil {
			return "RIDER_OFFLINE", "There is no fresh location from the assigned rider."
		}
		if o.Status == Ready {
			return "AWAITING_PICKUP", "A rider has accepted and pickup is pending."
		}
		return "IN_TRANSIT", "The rider has picked up your order."
	default:
		return "UNKNOWN", "No further update is available."
	}
}

// Only report observed events. Offer expiry alone does not imply rejection.
func (supportTools) delayEvidence(history History) string {
	expired := 0
	for _, event := range history.Events {
		if event.Type == "OFFER_EXPIRED" {
			expired++
		}
	}
	if expired == 1 {
		return " One rider offer expired without acceptance. The reason is unknown."
	}
	if expired > 1 {
		return fmt.Sprintf(" The recent history shows %d rider offers expired without acceptance. The reason is unknown.", expired)
	}
	return " The order history does not establish the cause of any delay."
}

func (h HandlerOptions) support(w http.ResponseWriter, r *http.Request) {
	var input struct {
		OrderID  string `json:"order_id"`
		Question string `json:"question"`
	}
	if decodeJSON(w, r, &input) != nil || strings.TrimSpace(input.OrderID) == "" || len(input.OrderID) > 128 || strings.TrimSpace(input.Question) == "" || len(input.Question) > 1024 {
		writeError(w, 400, "order_id and question are required")
		return
	}
	tools := supportTools{h.Store, principal(r)}
	history, code, msg := tools.getOrder(input.OrderID)
	if code != 0 {
		writeError(w, code, msg)
		return
	}
	o := history.Order
	reason, detail := tools.classifyDelay(o)
	telemetry.Support.WithLabelValues(reason).Inc()
	answer := fmt.Sprintf("Your order is %s. %s", o.Status, detail)
	intent := "location"
	if intents.asksWhy(input.Question) {
		intent = "delay"
		answer += tools.delayEvidence(history)
	} else if o.RiderLocation != nil {
		answer += fmt.Sprintf(" Last rider coordinates %.5f, %.5f.", o.RiderLocation.Lat, o.RiderLocation.Lng)
	}
	if o.ETASeconds != nil {
		answer += fmt.Sprintf(" Estimated arrival in %d seconds.", *o.ETASeconds)
	}
	writeJSON(w, 200, map[string]any{"order_id": o.ID, "status": o.Status, "intent": intent, "answer": answer, "delay_reason": reason, "eta_seconds": o.ETASeconds, "rider_location": o.RiderLocation})
}

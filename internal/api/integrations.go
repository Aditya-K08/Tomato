package api

import (
	"crypto/hmac"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

//go:embed openapi.yaml
var openAPISpec []byte

func trackOrder(store *OrderStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			writeError(w, http.StatusInternalServerError, "streaming is not supported")
			return
		}
		order, updates, cleanup, exists := store.Subscribe(r.PathValue("id"))
		if !exists {
			writeError(w, http.StatusNotFound, "order not found")
			return
		}
		defer cleanup()
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache, no-transform")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")
		if err := writeSSE(w, order); err != nil {
			return
		}
		flusher.Flush()
		heartbeat := time.NewTicker(20 * time.Second)
		defer heartbeat.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case update, open := <-updates:
				if !open || writeSSE(w, update) != nil {
					return
				}
				flusher.Flush()
			case <-heartbeat.C:
				if _, err := io.WriteString(w, ": keepalive\n\n"); err != nil {
					return
				}
				flusher.Flush()
			}
		}
	}
}

func writeSSE(w io.Writer, order Order) error {
	data, err := json.Marshal(order)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(w, "event: order\ndata: %s\n\n", data)
	return err
}

func paymentWebhook(store *OrderStore, secret string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		rawBody, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
		if err != nil {
			writeError(w, http.StatusBadRequest, "request body is too large or unreadable")
			return
		}
		timestamp, signature, ok := parseSignature(r.Header.Get("X-Signature"))
		if !ok {
			writeError(w, http.StatusUnauthorized, "invalid webhook signature")
			return
		}
		if delta := time.Since(time.Unix(timestamp, 0)); delta > 5*time.Minute || delta < -5*time.Minute {
			writeError(w, http.StatusUnauthorized, "webhook signature timestamp is outside the allowed window")
			return
		}
		mac := hmac.New(sha256.New, []byte(secret))
		_, _ = fmt.Fprintf(mac, "%d.", timestamp)
		_, _ = mac.Write(rawBody)
		if !hmac.Equal(signature, mac.Sum(nil)) {
			writeError(w, http.StatusUnauthorized, "invalid webhook signature")
			return
		}
		var event struct {
			ID   string `json:"id"`
			Type string `json:"type"`
			Data struct {
				OrderID string  `json:"order_id"`
				Amount  float64 `json:"amount"`
			} `json:"data"`
		}
		if err := json.Unmarshal(rawBody, &event); err != nil || strings.TrimSpace(event.ID) == "" || event.Type != "payment.succeeded" || strings.TrimSpace(event.Data.OrderID) == "" || event.Data.Amount <= 0 {
			writeError(w, http.StatusBadRequest, "invalid payment event")
			return
		}
		replayed, err := store.ApplyPayment(event.ID, event.Data.OrderID, event.Data.Amount)
		if err == errNotFound {
			writeError(w, http.StatusNotFound, "order not found")
			return
		}
		if err == ErrPaymentAmountMismatch {
			writeError(w, http.StatusConflict, err.Error())
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, "could not apply payment event")
			return
		}
		status := "processed"
		if replayed {
			status = "duplicate"
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": status})
	}
}

func parseSignature(header string) (int64, []byte, bool) {
	var timestamp int64
	var signature []byte
	for _, field := range strings.Split(header, ",") {
		key, value, ok := strings.Cut(strings.TrimSpace(field), "=")
		if !ok {
			return 0, nil, false
		}
		switch key {
		case "t":
			parsed, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				return 0, nil, false
			}
			timestamp = parsed
		case "v1":
			decoded, err := hex.DecodeString(value)
			if err != nil || len(decoded) != sha256.Size {
				return 0, nil, false
			}
			signature = decoded
		}
	}
	return timestamp, signature, timestamp != 0 && len(signature) == sha256.Size
}

func docsPage(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = io.WriteString(w, "<!doctype html><html><head><title>Tomato API</title><meta charset=\"utf-8\"></head><body><h1>Tomato API</h1><p>OpenAPI 3.0 specification: <a href=\"/openapi.yaml\">/openapi.yaml</a></p></body></html>")
}

func openAPIDocument(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
	_, _ = w.Write(openAPISpec)
}

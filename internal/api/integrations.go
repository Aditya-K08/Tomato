package api

import (
	"crypto/hmac"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"html"
	"io"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"time"

	"tomato/internal/telemetry"
)

//go:embed openapi.yaml
var openAPISpec []byte

func trackOrder(options HandlerOptions) http.HandlerFunc {
	// Admission rate limits do not bound the number of long-lived sockets.
	limit := options.MaxTrackingStreams
	if limit <= 0 {
		limit = 1000
	}
	slots := make(chan struct{}, limit)
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.Header().Set("Allow", "GET")
			writeError(w, 405, "tracking requires GET")
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			telemetry.StreamRejections.Inc()
			w.Header().Set("Retry-After", "5")
			writeError(w, 503, "tracking capacity reached")
			return
		}
		id := r.PathValue("id")
		var changed <-chan struct{}
		interval := time.Second
		if options.Tracker != nil {
			ch, cleanup := options.Tracker.Watch(id)
			defer cleanup()
			changed = ch
			interval = 5 * time.Second
		}
		order, exists, err := options.Store.Get(id)
		if err != nil {
			writeError(w, 500, "could not load order")
			return
		}
		if !exists {
			writeError(w, 404, "order not found")
			return
		}
		if !canRead(w, r, order) {
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "private, no-store, no-transform")
		w.Header().Set("X-Accel-Buffering", "no")
		controller := http.NewResponseController(w)
		send := func(snapshot *Order) error {
			_ = controller.SetWriteDeadline(time.Now().Add(5 * time.Second))
			defer controller.SetWriteDeadline(time.Time{})
			var err error
			if snapshot == nil {
				_, err = io.WriteString(w, ": keepalive\n\n")
			} else {
				err = writeSSE(w, *snapshot)
			}
			if err != nil {
				return err
			}
			return controller.Flush()
		}
		if send(&order) != nil {
			return
		}
		telemetry.Streams.Inc()
		defer telemetry.Streams.Dec()
		heartbeat := time.NewTicker(20 * time.Second)
		defer heartbeat.Stop()
		refresh := time.NewTicker(interval)
		defer refresh.Stop()
		var stopping <-chan struct{}
		if options.Shutdown != nil {
			stopping = options.Shutdown.Done()
		}
		for order.Status != Delivered && order.Status != Cancelled {
			select {
			case <-r.Context().Done():
				return
			case <-stopping:
				return
			case <-heartbeat.C:
				if send(nil) != nil {
					return
				}
				continue
			case <-changed:
			case <-refresh.C:
			}
			next, found, err := options.Store.Get(id)
			if err != nil || !found {
				return
			}
			if !reflect.DeepEqual(order, next) {
				if send(&next) != nil {
					return
				}
				order = next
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

func paymentWebhook(options HandlerOptions) http.HandlerFunc {
	store, secret := options.Store, options.PaymentSecret
	return func(w http.ResponseWriter, r *http.Request) {
		rawBody, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
		if err != nil {
			writeError(w, http.StatusBadRequest, "request body is too large or unreadable")
			return
		}
		timestamp, signature, ok := parseSignature(r.Header.Get("X-Signature"))
		if !ok || secret == "" || len(r.Header.Values("X-Signature")) != 1 {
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
				OrderID string `json:"order_id"`
				Amount  Cents  `json:"amount"`
			} `json:"data"`
		}
		if err := json.Unmarshal(rawBody, &event); err != nil || strings.TrimSpace(event.ID) == "" || event.Type != "payment.succeeded" || strings.TrimSpace(event.Data.OrderID) == "" || !validTotal(event.Data.Amount) || len(event.ID) > 200 {
			writeError(w, http.StatusBadRequest, "invalid payment event")
			return
		}
		replayed, err := store.ApplyPayment(event.ID, event.Data.OrderID, event.Data.Amount)
		if err == ErrNotFound {
			writeError(w, http.StatusNotFound, "order not found")
			return
		}
		if err == ErrPaymentAmountMismatch {
			writeError(w, http.StatusConflict, err.Error())
			return
		}
		if err == ErrPaymentEventConflict {
			writeError(w, http.StatusConflict, err.Error())
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, "could not apply payment event")
			return
		}
		if !replayed && options.Tracker != nil {
			options.Tracker.Notify(event.Data.OrderID)
		}
		if replayed {
			writeError(w, 409, "payment event already processed")
			return
		}
		writeJSON(w, 200, map[string]string{"status": "processed"})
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
			if timestamp != 0 || parsed <= 0 || strconv.FormatInt(parsed, 10) != value {
				return 0, nil, false
			}
			timestamp = parsed
		case "v1":
			decoded, err := hex.DecodeString(value)
			if err != nil || len(decoded) != sha256.Size {
				return 0, nil, false
			}
			if signature != nil {
				return 0, nil, false
			}
			signature = decoded
		}
	}
	return timestamp, signature, timestamp != 0 && len(signature) == sha256.Size
}

func docsPage(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = fmt.Fprintf(w, "<!doctype html><html><head><title>Tomato API</title><meta charset=\"utf-8\"><style>body{font:15px system-ui,sans-serif;max-width:1000px;margin:2rem auto;padding:0 1rem}pre{white-space:pre-wrap;background:#f5f5f5;padding:1rem;overflow:auto}</style></head><body><h1>Tomato API</h1><p><a href=\"/openapi.yaml\">Download OpenAPI 3.0 YAML</a></p><pre>%s</pre></body></html>", html.EscapeString(string(openAPISpec)))
}

func openAPIDocument(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
	_, _ = w.Write(openAPISpec)
}

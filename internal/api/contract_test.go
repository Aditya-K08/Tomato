package api_test

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"tomato/internal/api"
	"tomato/internal/dispatch"
)

const secret = "whsec_aiopen_r2_test"

type client struct {
	t   *testing.T
	url string
}

func (c client) request(method, path, token, body string, code int, headers ...string) string {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(c.t.Context(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, c.url+path, strings.NewReader(body))
	if err != nil {
		c.t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for i := 0; i < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	if err != nil || res.StatusCode != code {
		c.t.Fatalf("%s %s got %d, want %d: %s %v", method, path, res.StatusCode, code, b, err)
	}
	if code >= 400 {
		var response struct{ Error string }
		if json.Unmarshal(b, &response) != nil || response.Error == "" {
			c.t.Fatalf("bad error %s", b)
		}
	}
	return string(b)
}

func decode[T any](t *testing.T, body string) T {
	t.Helper()
	var v T
	if err := json.Unmarshal([]byte(body), &v); err != nil {
		t.Fatal(err)
	}
	return v
}

func signature(body string, now time.Time) string {
	mac := hmac.New(sha256.New, []byte(secret))
	fmt.Fprintf(mac, "%d.%s", now.Unix(), body)
	return fmt.Sprintf("t=%d,v1=%x", now.Unix(), mac.Sum(nil))
}

func TestOrderContract(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	store := api.NewOrderStore()
	q := dispatch.NewQueue()
	w := dispatch.NewWorker(q, store)
	server := httptest.NewServer(api.NewHandler(api.HandlerOptions{Store: store, Dispatcher: q, EnableEvalActors: true, MaxTrackingStreams: 1, PaymentSecret: secret, JWTKey: make([]byte, 32), Shutdown: ctx, AdminToken: "test-admin"}))
	defer server.Close()
	c := client{t, server.URL}
	c.request("GET", "/missing", "", "", 404)
	c.request("PUT", "/api/orders", "", "", 405)
	c.request("GET", "/docs", "", "", 200)
	c.request("POST", "/api/auth/admin", "", "", 401)
	admin := decode[api.Actor](t, c.request("POST", "/api/auth/admin", "", "", 200, "X-Admin-Token", "test-admin"))
	c.request("POST", "/api/admin/customers", admin.Token, "", 201)
	actors := decode[api.ActorsResponse](t, c.request("POST", "/api/eval/actors", "", `{"riders":2,"restaurants":1,"customers":2,"near":{"lat":12.9,"lng":77.5},"rider_capacity":2}`, 201))
	buyer, other, shop := actors.Customers[0].Token, actors.Customers[1].Token, actors.Restaurants[0].Token
	r := actors.Riders[0]
	path := "/api/riders/" + r.ID
	c.request("POST", "/api/auth/refresh", buyer, "", 200)
	c.request("POST", "/api/admin/customers", buyer, "", 403)
	c.request("POST", path+"/location", actors.Riders[1].Token, `{"lat":0,"lng":0}`, 403)
	c.request("POST", path+"/location", r.Token, `{"lat":0}`, 400)
	c.request("POST", "/api/riders/"+actors.Riders[1].ID+"/location", actors.Riders[1].Token, `{"lat":12.91,"lng":77.5}`, 202)
	body := fmt.Sprintf(`{"restaurant_id":%q,"total":12.34,"delivery_location":{"lat":12.93,"lng":77.5}}`, actors.Restaurants[0].ID)
	create := func(token, key, payload string, code int) string {
		return c.request("POST", "/api/orders", token, payload, code, "Idempotency-Key", key)
	}
	create("", "1", body, 401)
	create(buyer+"x", "1", body, 401)
	create(shop, "1", body, 403)
	create(buyer, "", body, 400)
	create(buyer, "1", strings.Replace(body, "12.34", "12.345", 1), 400)
	order := decode[api.Order](t, create(buyer, "1", body, 201))
	if order.Status != "PLACED" || order.Total != 1234 || order.ID == "" {
		t.Fatal(order)
	}
	if decode[api.Order](t, create(buyer, "1", body, 200)).ID != order.ID {
		t.Fatal("idempotency")
	}
	create(buyer, "1", strings.Replace(body, "12.34", "12", 1), 409)
	second := decode[api.Order](t, create(other, "1", body, 201))
	c.request("POST", "/api/orders/"+second.ID+"/status", other, `{"status":"CANCELLED"}`, 200)
	c.request("POST", "/api/orders/"+second.ID+"/status", shop, `{"status":"ACCEPTED"}`, 409)
	p := "/api/orders/" + order.ID
	c.request("GET", p, other, "", 403)
	c.request("GET", p+"/track", other, "", 403)
	c.request("GET", p+"/timeline", other, "", 403)
	c.request("GET", p+"/timeline", shop, "", 403)
	c.request("GET", p, admin.Token, "", 200)
	c.request("GET", p, r.Token, "", 403)
	ask := func(token, q string, code int) string {
		return c.request("POST", "/api/support/ask", token, fmt.Sprintf(`{"order_id":%q,"question":%q}`, order.ID, q), code)
	}
	ask(other, "where is my order?", 403)
	reply := ask(buyer, "why is it late?", 200)
	if !strings.Contains(reply, "AWAITING_PAYMENT") || !strings.Contains(reply, `"intent":"delay"`) {
		t.Fatal(reply)
	}
	change := func(token, status string, code int) {
		c.request("POST", p+"/status", token, `{"status":"`+status+`"}`, code)
	}
	change(shop, "ACCEPTED", 409)
	change(buyer, "ACCEPTED", 403)
	event := fmt.Sprintf(`{"id":"event-1", "type":"payment.succeeded","data":{"order_id":%q,"amount":12.34}}`, order.ID)
	pay := func(payload, sig string, code int) {
		c.request("POST", "/api/payments/webhook", "", payload, code, "X-Signature", sig)
	}
	sig := signature(event, time.Now())
	pay(event+" ", sig, 401)
	pay(event, signature(event, time.Now().Add(-6*time.Minute)), 401)
	wrong := strings.Replace(event, "12.34", "1.25", 1)
	pay(wrong, signature(wrong, time.Now()), 409)
	fraction := strings.Replace(event, "12.34", "12.34000000000000001", 1)
	pay(fraction, signature(fraction, time.Now()), 400)
	pay(event, sig, 200)
	pay(event, sig, 409)
	change(shop, "READY", 409)
	change(shop, "ACCEPTED", 200)
	change(shop, "READY", 200)
	change(shop, "CANCELLED", 409)
	offers := func() []api.Offer {
		return decode[struct{ Offers []api.Offer }](t, c.request("GET", path+"/offers", r.Token, "", 200)).Offers
	}
	if len(offers()) != 0 {
		t.Fatal("inline dispatch")
	}
	go w.Run(ctx)
	deadline := time.Now().Add(3 * time.Second)
	var pending []api.Offer
	for time.Now().Before(deadline) {
		if pending = offers(); len(pending) > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(pending) != 1 || pending[0].OrderID != order.ID {
		t.Fatal("no offer for closest rider", pending)
	}
	accept := path + "/offers/" + pending[0].OfferID + "/accept"
	c.request("POST", accept, r.Token, "", 200)
	c.request("POST", accept, r.Token, "", 409)
	if answer := ask(buyer, "where is my order?", 200); !strings.Contains(answer, `"intent":"location"`) || !strings.Contains(answer, "AWAITING_PICKUP") {
		t.Fatal(answer)
	}
	streamCtx, stop := context.WithTimeout(ctx, 7*time.Second)
	defer stop()
	req, _ := http.NewRequestWithContext(streamCtx, "GET", server.URL+p+"/track", nil)
	req.Header.Set("Authorization", "Bearer "+buyer)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatal("missing SSE")
	}
	if len(res.Header.Get("X-Request-ID")) != 32 {
		t.Fatal("missing request id")
	}
	c.request("GET", p+"/track", buyer, "", 503)
	scanner := bufio.NewScanner(res.Body)
	snapshot := func() api.Order {
		for scanner.Scan() {
			if v, ok := strings.CutPrefix(scanner.Text(), "data: "); ok {
				return decode[api.Order](t, v)
			}
		}
		t.Fatal("SSE ended early", scanner.Err())
		return api.Order{}
	}
	initial := snapshot()
	change(r.Token, "PICKED_UP", 200)
	c.request("POST", path+"/location", r.Token, `{"lat":12.92,"lng":77.5}`, 202)
	update := snapshot()
	for update.RiderLocation != nil && update.RiderLocation.Lat != 12.92 {
		update = snapshot()
	}
	if update.Status != api.PickedUp || update.ETASeconds == nil || initial.ETASeconds == nil || *update.ETASeconds >= *initial.ETASeconds {
		t.Fatal("stale ETA", update)
	}
	change(r.Token, "DELIVERED", 200)
	timeline := decode[api.History](t, c.request("GET", p+"/timeline", buyer, "", 200))
	want := []string{"PLACED", "PAYMENT_SUCCEEDED", "ACCEPTED", "READY", "OFFERED", "ASSIGNED", "PICKED_UP", "DELIVERED"}
	if timeline.Truncated || len(timeline.Events) != len(want) {
		t.Fatal(timeline)
	}
	for i, event := range timeline.Events {
		if event.Type != want[i] || event.At.IsZero() {
			t.Fatalf("event %d %+v", i, event)
		}
	}
	final := snapshot()
	if final.Status != api.Delivered || final.RiderLocation != nil || final.ETASeconds != nil {
		t.Fatal("terminal tracking data", final)
	}
	if scanner.Scan() && scanner.Text() != "" {
		t.Fatal("unexpected SSE payload")
	}
	if scanner.Scan() || scanner.Err() != nil {
		t.Fatal("expected EOF", scanner.Err())
	}
	// Closing the stream must release its slot. A terminal snapshot closes immediately.
	c.request("GET", p+"/track", buyer, "", 200)
}

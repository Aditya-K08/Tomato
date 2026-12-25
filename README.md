# Tomato order dispatch backend

Go backend starter for order creation, dispatch, rider location, and customer tracking.

## Run

```sh
go run ./cmd/server
```

The server listens on `:8080` by default. Set `HTTP_ADDR` to change the listen address.

## Day 1: order API foundation

- `GET /healthz` returns a JSON health response.
- `POST /api/orders` requires `Idempotency-Key` and JSON fields `customer_id`, `restaurant_id`, and positive `total`.
- `restaurant_location` is `{ "lat": number, "lng": number }` and `load` defaults to 1. Coordinates default to `{ "lat": 0, "lng": 0 }` when omitted.
- Repeating the same key and body returns the original order; reusing a key with a different body returns `409 Conflict`.
- `GET /api/orders/{id}` returns the created order or `404`.

## Day 2: dispatch and rider workflow

- `POST /api/orders/{id}/status` accepts valid order transitions. Moving an order to `ready` enqueues dispatch work and returns without finding a rider in the request handler.
- `POST /api/riders/{id}/location` accepts `{ "lat": number, "lng": number }`. Rider-authenticated calls require `Authorization: Bearer <token>` (or `X-Rider-Token`). Updated locations also re-enqueue ready orders.
- `GET /api/riders/{id}/offers` returns pending offers as `{ "offers": [{ "offer_id", "order_id" }] }`.
- `POST /api/riders/{id}/offers/{offerId}/accept` atomically assigns the order. Offers reserve rider capacity when created, preventing another offer from exceeding capacity.
- Eight dispatch workers select the closest rider with a location ping from the last 30 seconds and enough remaining capacity. Distance uses the Haversine formula; exact ties use rider ID as a stable tie-breaker.
- Set `ENABLE_EVAL_ACTORS=true` to enable `POST /api/eval/actors`. It accepts the required rider, restaurant, customer, `near`, and `rider_capacity` fields; seeded riders start at `near` and receive auth tokens.

The dispatch queue, actors, offers, riders, and orders are in memory. They do not survive restarts and are not shared between server instances.

## Three day implementation plan

1. **Day 1 — Order API foundation (implemented):** HTTP server setup, health check, validated order creation, idempotency, and order lookup behind a store boundary.
2. **Day 2 — Dispatch and rider workflow (implemented):** queue-backed asynchronous dispatch, rider availability/capacity and location ingestion, offers and acceptance, and order status transitions.
3. **Day 3 — Customer tracking and integration:** SSE tracking, payment webhook signature verification, OpenAPI at `/docs`, remaining configuration, and integration documentation.

## Project layout

- `cmd/server`: executable and HTTP server configuration
- `internal/api`: HTTP routes, request validation, order model, and in-memory domain store
- `internal/dispatch`: asynchronous dispatch queue and worker
- `internal/riders`: reserved for rider-specific service extraction
- `internal/realtime`: planned SSE tracking
- `internal/payments`: planned payment webhook

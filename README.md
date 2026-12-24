# Tomato order dispatch backend

Go backend starter for order creation, dispatch, rider location, and customer tracking.

## Run

```sh
go run ./cmd/server
```

The server listens on `:8080` by default. Set `HTTP_ADDR` to change the listen address.

## Implemented on day 1: order API foundation

- `GET /healthz` returns a JSON health response.
- `POST /api/orders` requires `Idempotency-Key` and JSON fields `customer_id`, `restaurant_id`, and positive `total`.
- Repeating the same key and body returns the original order; reusing a key with a different body returns `409 Conflict`.
- `GET /api/orders/{id}` returns the created order or `404`.
- Orders currently live in a concurrency-safe, process-local memory store. Restarting the process loses them, so this is a development foundation rather than production persistence.

Example:

```sh
curl -i -X POST http://localhost:8080/api/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: order-demo-001' \
  -d '{"customer_id":"customer-1","restaurant_id":"restaurant-1","total":24.50}'
```

## Three day implementation plan

1. **Day 1 — Order API foundation (implemented):** HTTP server setup, health check, validated order creation, idempotency, and order lookup behind a store interface.
2. **Day 2 — Dispatch and rider workflow:** queue-backed asynchronous dispatch, rider availability/capacity and location ingestion, offers and acceptance, and order status transitions. Keep dispatch out of request handlers.
3. **Day 3 — Customer tracking and integration:** SSE tracking, payment webhook signature verification, evaluation actor hook, OpenAPI at `/docs`, configuration, and end-to-end integration checks/documentation.

## Project layout

- `cmd/server`: executable and HTTP server configuration
- `internal/api`: HTTP routes, request validation, order model, and store boundary
- `internal/dispatch`: planned asynchronous dispatch worker
- `internal/riders`: planned rider state and location ingestion
- `internal/realtime`: planned SSE tracking
- `internal/payments`: planned payment webhook

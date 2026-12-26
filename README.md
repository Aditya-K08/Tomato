# Tomato order dispatch backend

Go backend for order creation, asynchronous rider dispatch, payment confirmation, and live order tracking.

## Run

```sh
go run ./cmd/server
```

The server listens on `:8080` by default. Copy `.env.example` as a reference and export the variables in your shell; this server does not load `.env` files itself.

## API docs

Open `http://localhost:8080/docs`. The OpenAPI 3.0 document is available at `/openapi.yaml`.

## API behavior

- `POST /api/orders` requires `Idempotency-Key` and JSON fields `customer_id`, `restaurant_id`, and positive `total`. Optional `restaurant_location` is `{ "lat": number, "lng": number }`; optional `load` defaults to 1.
- Repeating the same idempotency key and request returns the original order. Reusing a key with a different request returns `409 Conflict`.
- `POST /api/orders/{id}/status` supports `created -> preparing|ready|cancelled`, `preparing -> ready|cancelled`, `assigned -> picked_up`, and `picked_up -> delivered`. Setting `ready` enqueues dispatch asynchronously.
- `POST /api/riders/{id}/location` accepts `{ "lat": number, "lng": number }` and requires `Authorization: Bearer <token>` (or `X-Rider-Token`).
- `GET /api/riders/{id}/offers` returns pending offers in the required `{ "offers": [{ "offer_id", "order_id" }] }` shape. `POST /api/riders/{id}/offers/{offerId}/accept` atomically accepts an offer.
- Dispatch selects the nearest rider with a location ping from the last 30 seconds and enough capacity. Pending offers reserve capacity. Eight workers handle queued dispatch tasks.
- `GET /api/orders/{id}/track` is an SSE stream. It sends a current order snapshot and then full order snapshots when status, payment, or assigned rider location changes. Keepalive comments are sent every 20 seconds.
- `POST /api/payments/webhook` accepts `payment.succeeded` and validates `X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`. Timestamps must be within five minutes; the amount must match the order total to the cent. Duplicate event IDs are idempotent.
- Set `ENABLE_EVAL_ACTORS=true` to expose the required `POST /api/eval/actors` hook. It creates riders, restaurants, and customers with tokens; riders start at `near` and use the requested `rider_capacity`.

## Configuration

- `HTTP_ADDR`: listen address, default `:8080`.
- `ENABLE_EVAL_ACTORS`: enable the evaluation actor endpoint only when set to `true` (case insensitive).
- `PAYMENT_WEBHOOK_SECRET`: HMAC secret. The default is `whsec_aiopen_r2_test` for the requested evaluation setup; deployments can set a different secret.

## Storage and project layout

All orders, idempotency records, riders, offers, payment event IDs, and dispatch queue items are process-local memory. They are lost on restart and are not shared across instances; replace them with durable storage and a shared broker before production scaling.

- `cmd/server`: executable and server configuration
- `internal/api`: HTTP routes, order and rider state, webhook verification, and SSE
- `internal/dispatch`: asynchronous in-process queue and worker
- `internal/api/openapi.yaml`: OpenAPI specification served at `/openapi.yaml`
- `internal/riders`, `internal/realtime`, `internal/payments`: reserved module boundaries for extraction as the backend grows

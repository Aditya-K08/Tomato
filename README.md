# Tomato · Order dispatch

[![Verify Tomato](https://github.com/Aditya-K08/Tomato/actions/workflows/verify.yml/badge.svg?branch=aditya)](https://github.com/Aditya-K08/Tomato/actions/workflows/verify.yml) · [OpenAPI](internal/api/openapi.yaml) · [Failure tests](internal/storage/postgres/recovery_test.go) · [Operations guide](docs/operations.md)

Tomato assigns ready orders to nearby riders and streams their progress to customers. Each Go replica runs an HTTP API, a dispatch worker and an SSE gateway. A restaurant can mark an order ready on one replica, a different worker can reserve a rider, and the customer can follow the delivery on either connection.

```mermaid
flowchart LR
    C[Customer, restaurant, rider] --> P[Ingress]
    P --> A[Go API replicas]
    M[Payment provider] -->|Signed webhook| A
    A -->|Order and job in one commit| D[(PostgreSQL)]
    W[Dispatch workers] -->|Lease jobs and reserve capacity| D
    A -->|Rate limits and change hints| R[(Redis)]
    R -->|Order ID| S[SSE gateways]
    S -->|Read current snapshot| D
    S -->|Status, position and ETA| C
```

### What the workload proves

[The CI workload](internal/storage/postgres/simulation_test.go) sends 300 orders through two HTTP handlers with 100 moving riders. One worker stops after 30 seconds. The test fails on duplicate assignment, excess capacity, an incomplete delivery timeline, a sampled integrity violation, a first-offer p95 above 3 seconds, or a run longer than 120 seconds. The Actions summary shows the measurements for each run.

| Local reference run | Result |
| --- | ---: |
| Delivered orders / unique accepted assignments | 300 / 300 |
| READY to first offer, p95 | 394 ms |
| READY to acceptance, p95 | 1.027 s |
| Elapsed time | 91.59 s |
| Consistency samples / violations | 91 / 0 |
| Unreleased capacity after delivery | 0 |

These are measurements from a local PostgreSQL 17 run with an in-process Redis emulator, synthetic movement and compressed delivery times. CI uses a Redis service. Production throughput depends on the actual ingress, peak demand, rider supply and database resources.

## Run an isolated evaluation

With Docker Compose installed, run these commands from the repository root.

```sh
docker compose --env-file .env.example up --build -d --wait
curl http://127.0.0.1:8080/readyz
```

Open [API documentation](http://127.0.0.1:8080/docs) or download the [OpenAPI specification](http://127.0.0.1:8080/openapi.yaml). Compose runs two API replicas behind NGINX, PostgreSQL, Redis, [Prometheus](http://127.0.0.1:9090) and [Grafana](http://127.0.0.1:3000). Grafana's local username is `admin`. The example password is in `.env.example`. Stop with `docker compose --env-file .env.example down`. Named volumes retain the data.

The example enables the public test actor factory and the specified mock payment secret. Use it only on an isolated test instance. No local environment file is loaded automatically by the Go executable.

For a single-process demo with Go 1.26, use PowerShell as follows.

```powershell
$env:APP_ENV = "evaluation"
$env:ENABLE_EVAL_ACTORS = "true"
$env:HTTP_ADDR = "127.0.0.1:8080"
go run ./cmd/server
```

Without `DATABASE_URL`, storage and the queue are in memory. Without `REDIS_URL`, the demo polls for changes and skips rate limiting. Without `JWT_SECRET`, a restart invalidates demo tokens.

## Exercise the API

The commands below use shell variables. Use the returned actor IDs and JWTs for the matching roles. The [simulator](cmd/simulator/main.go) implements the complete sequence, including raw-body signing, for automated runs.

```sh
base=http://127.0.0.1:8080
curl -sS "$base/api/eval/actors" -H 'Content-Type: application/json' \
  -d '{"riders":2,"restaurants":1,"customers":1,"near":{"lat":12.97,"lng":77.59},"rider_capacity":2}'
```

The response has arrays named `riders`, `restaurants` and `customers`. Each entry includes `id` and `token`. Riders also include `capacity`. The supplied coordinates are the initial rider positions and default pickup and delivery points for these test actors.

```sh
curl -sS "$base/api/orders" -H "Authorization: Bearer $CUSTOMER_JWT" \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: lunch-001' \
  -d "{\"restaurant_id\":\"$RESTAURANT_ID\",\"total\":25.50,\"delivery_location\":{\"lat\":12.98,\"lng\":77.6}}"
```

A new order returns HTTP 201 with `id`, `status`, `total` and `payment_status`. The customer comes from the JWT. A matching `customer_id` is optional. The key is scoped to the customer. Retrying the same normalized request returns the current order with HTTP 200. A different body under the same key returns 409. The API accepts numeric amounts in major units. The service converts decimal input to exact integer cents and rejects fractional cents before checking a payment. Each order uses one capacity unit unless `load` is supplied.

### Payment and fulfillment

Send the following JSON bytes to `POST /api/payments/webhook`, substituting the order ID and matching its total.

```json
{"id":"evt-001","type":"payment.succeeded","data":{"order_id":"ORDER_ID","amount":25.50}}
```

Set `X-Signature: t=<unix seconds>,v1=<hex digest>`. Compute HMAC-SHA256 over the decimal timestamp, a single dot and the **exact body bytes**, using `whsec_aiopen_r2_test` for evaluation. Signatures more than five minutes away from server time return 401. A successful event updates payment status once. Replays, a second payment, a mismatched total or a cancelled order return 409.

Use `POST /api/orders/{id}/status` with a JSON body such as `{"status":"ACCEPTED"}`.

| Current stage | Action | Actor and condition |
| --- | --- | --- |
| PLACED | ACCEPTED | Order's restaurant, after payment succeeds |
| ACCEPTED | READY | Order's restaurant. This queues dispatch |
| PLACED or ACCEPTED | CANCELLED | Order's customer or restaurant |
| READY | Accept offer | Offered rider. Sets `rider_id` and keeps status READY |
| READY | PICKED_UP | Assigned rider |
| PICKED_UP | DELIVERED | Assigned rider. Releases capacity |

Admins may apply legal status transitions. Delivered and cancelled orders are terminal. Invalid transitions return 409. An unauthorized role or a different actor's order returns 403. Missing or invalid credentials return 401. API errors use `{"error":"message"}`.

Riders send `{"lat":12.97,"lng":77.59}` to `POST /api/riders/{id}/location` every five seconds. Use `GET /api/riders/{id}/offers` to read `{"offers":[{"offer_id":"…","order_id":"…"}]}`. Call `POST /api/riders/{id}/offers/{offerId}/accept` with the same rider JWT. A reservation lasts 30 seconds. Stale, expired and already accepted offers return 409.

### Tracking and support

```sh
curl -sS "$base/api/orders/$ORDER_ID" -H "Authorization: Bearer $CUSTOMER_JWT"
curl -sS "$base/api/orders/$ORDER_ID/timeline" -H "Authorization: Bearer $CUSTOMER_JWT"
curl -N "$base/api/orders/$ORDER_ID/track" -H "Authorization: Bearer $CUSTOMER_JWT"
curl -sS "$base/api/support/ask" -H "Authorization: Bearer $CUSTOMER_JWT" \
  -H 'Content-Type: application/json' \
  -d "{\"order_id\":\"$ORDER_ID\",\"question\":\"Why is it late?\"}"
```

The order's customer and admins can subscribe. Each `event: order` contains a complete current snapshot. A new connection receives the latest snapshot immediately. Keepalive comments arrive every 20 seconds. A terminal snapshot closes the stream. Use an HTTP client that supports bearer headers and streaming.

The ETA follows rider → restaurant → customer until pickup, then rider → customer. It estimates seconds using 1.3 times spherical distance at 5.5 m/s. Stale positions and terminal orders omit live coordinates and ETA. Traffic, road closures and other delivery stops are outside this estimate.

The timeline endpoint returns the current status and the latest 50 committed events in order. PostgreSQL records order changes, successful payments, offers, expiries and assignments in their originating transaction. The response sets `truncated` when earlier events are unavailable, including orders placed before migration 003. Events exclude GPS coordinates, tokens and payment payloads. The response limit leaves older database rows intact.

Support uses a local two-intent Naive Bayes model and read-only order and delay tools. The authorized snapshot supplies the status, location, ETA and recent offer history. If offers expired, a delay answer reports how many are visible without guessing why they expired. The observed stage is returned as `delay_reason` and counted by `tomato_support_inquiries_total{reason}`. The service distinguishes an unconfirmed payment, pending restaurant action, preparation, rider search, missing pings, pending pickup and transit. It cannot infer a cause or a missed promised time from those fields alone.

## Consistency and failure handling

- **One durable write boundary.** Marking an order READY and inserting its job happen in the same transaction. The HTTP handler only signals a wakeup. Workers poll every 500 ms, claim jobs with `FOR UPDATE SKIP LOCKED` and reclaim abandoned 15-second leases. A lease token fences stale completion attempts.
- **Retries have bounded effects.** A unique customer/key and a canonical payload digest protect order creation. The event ID and locked order make payment application atomic. Workers can receive a job more than once. An order lock and a partial unique index allow only one pending or accepted offer.
- **Capacity is reserved before notification.** The transaction locks an eligible rider and reserves the order load. PostgreSQL checks `0 <= used_capacity <= capacity`. Each claim can release up to 64 expired offers and requeue their orders atomically. Locked offers are retried on the next pass. Acceptance retains the reservation. Delivery releases it once.
- **Location writes stay small.** Each ping updates one rider row with database time. A GiST index narrows the search to a bounding box, then a spherical distance check ranks riders. At 60 seconds without a ping a rider is ineligible. After expiry, untried eligible riders come first, then the least recently tried.
- **Peak demand.** PostgreSQL dispatch normally searches within 5 km. With 20 or more unfinished jobs waiting at least 10 seconds it searches within 8 km. Distance remains primary for new riders. Ties favor an existing pickup at the same restaurant and coordinates with a nearby drop-off. A rider with capacity two can carry two unit orders. The tie-breaker favors shared routes. It does not optimize the sequence of multiple stops.
- **Tracking recovers from lost notifications.** Redis publishes only invalidated order IDs after writes. Each SSE gateway rereads committed state. A five-second snapshot check recovers missed messages. Intermediate pings can coalesce. Redis failure closes admission to limited routes with 503 while durable dispatch can continue.

## Verification

```sh
go vet ./...
go test -race ./...
```

Set `TEST_DATABASE_URL` to a **dedicated** PostgreSQL URL with permission to create schemas. Each integration test creates and drops its own unique schema. Set `TEST_REDIS_URL` to a dedicated Redis instance for real Redis tests. Otherwise the tests use an in-process emulator. CI uses PostgreSQL and Redis services.

```sh
TOMATO_LOAD_TEST=1 go test -v -count=1 -run TestReplicaWorkload ./internal/storage/postgres
go run ./cmd/simulator
go run ./cmd/simulator -orders 300 -riders 100 -spread 85s -timeout 2m
```

The first command runs two handlers and two durable workers against one test database. The standalone commands target a running evaluation API at `http://127.0.0.1:8080` by default. Change it with `-url`. The default simulator creates 200 orders and 100 moving riders. Use a fresh evaluation database per run so previous simulated riders cannot consume new offers. Delivery time is compressed to exercise capacity turnover. Failures, duplicate assignments and excessive load exit nonzero.

## Production configuration

Set `APP_ENV=production`. Supply these values through your secret manager.

| Setting | Purpose |
| --- | --- |
| `DATABASE_URL` | Shared PostgreSQL primary. Budget 12 connections per replica plus rollout headroom. Startup serializes schema migrations with an advisory lock |
| `REDIS_URL` | Shared Redis for atomic fixed-window counters and Pub/Sub |
| `JWT_SECRET` | Independent random secret of at least 32 bytes shared by replicas |
| `PAYMENT_WEBHOOK_SECRET` | Private provider signing secret. The evaluation value is refused |
| `ADMIN_API_TOKEN` | Optional independent bootstrap credential of at least 32 characters. Leave unset to disable login and provisioning |
| `TRUSTED_PROXY_CIDRS` | Comma-separated addresses of trusted reverse proxies. By default forwarded headers are ignored |
| `MAX_TRACKING_STREAMS` | Concurrent SSE connections per replica, default 1000. Excess connections get HTTP 503 and a five-second retry hint |
| `RATE_LIMIT_RPM` | Per client IP and route group, default 600. Provisioning is capped at 30 and tracking opens at 60. The local evaluation file permits 30000 for a single simulator IP |

Keep `ENABLE_EVAL_ACTORS=false` in production. Use TLS and private database networks. Restrict admin access to the internal service. Exchange `X-Admin-Token` at `POST /api/auth/admin`, then use the admin JWT at `POST /api/admin/customers`, `/api/admin/restaurants` or `/api/admin/riders`. Supply `{"capacity":2}` for riders. Store returned credentials securely. JWTs expire after 24 hours. Renew a valid JWT at `POST /api/auth/refresh`. Rotating the bootstrap credential invalidates old admin tokens once all replicas use the new value. Provisioned orders require explicit `restaurant_location` and `delivery_location`.

### Kubernetes and monitoring

1. Build the Dockerfile, push an immutable image to your registry and set the image in [deploy/kustomization.yaml](deploy/kustomization.yaml).
2. Apply `kubectl apply -f deploy/k8s/namespace.yaml`. Provision the `tomato-runtime` Secret in namespace `tomato` with the environment keys above and the `tomato-grafana` Secret with key `password`. Provision external PostgreSQL and Redis, a default storage class, cluster metrics and network policy enforcement.
3. Inspect `kubectl kustomize deploy`, then run `kubectl apply -k deploy` and `kubectl -n tomato rollout status deployment/tomato-api`. The API starts at three replicas, scales to six and keeps a disruption budget of two available replicas.
4. Adapt [the ingress example](deploy/k8s/ingress.example.yaml) to the cluster's TLS host and ingress class. Disable proxy buffering for SSE and allow idle reads above 20 seconds. The example excludes internal provisioning and evaluation endpoints.
5. Check `/healthz` for process health and `/readyz` for dependency readiness. Prometheus scrapes the private metrics port 9091. View Grafana via `kubectl -n tomato port-forward service/grafana 3000:3000`. The [dashboard](deploy/monitoring/tomato.json) and [alerts](deploy/monitoring/alerts.yml) cover replica health, queue age, rider acceptance, stale locations and dispatch consistency. See the [operations guide](docs/operations.md) for diagnosis and recovery. Configure alert delivery separately.

Before taking real orders, integrate authoritative menu pricing and restaurant locations, payment reconciliation and refunds, identity recovery, data retention and operational escalation for a rider who goes offline after accepting. Rehearse database restores and failover, and load-test peak traffic through the actual ingress. The evaluation contract uses client-supplied totals and a mock provider.

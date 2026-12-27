# Operating Tomato

## Start with a customer report

1. Locate the request using the response's `X-Request-ID`. A replica logs its generated ID, route template, response code and duration on 5xx responses and slow non-streaming requests. Keep credentials and GPS data out of tickets.
2. With an admin JWT, read `GET /api/orders/{id}/timeline`. A sequence of `OFFERED` and `OFFER_EXPIRED` means the worker found candidates and their offers timed out. A single `ASSIGNED` means dispatch completed. An assigned rider can still lose connectivity.
3. Compare the **oldest unassigned order** panel with **oldest dispatch job**. The job can be complete while the offer is pending. Check the sampler age before interpreting a zero value.

## Alert response

| Alert | Evidence and response |
| --- | --- |
| TomatoDispatchInconsistent | Check the `check` label. For `capacity`, reconcile reservations below. For `assignment`, compare the accepted offer's rider and load with the order. For `outbox`, inspect unassigned orders with no active offer or runnable job. Pause the rollout, capture evidence and investigate the writer before modifying state. |
| TomatoDispatchSamplerStale | No replica has provided a fresh sample. Check PostgreSQL availability, query latency and connection pool pressure. Each replica samples every 10 seconds with a two-second timeout. |
| TomatoRiderAcceptanceDelayed | Check expired offers, available riders and the last successful dispatch. Each offer has 30 seconds. During a shortage the search radius expands after at least 20 unfinished jobs age past 10 seconds. |
| TomatoRiderOffline | Check the last ping time and contact operations. Confirm custody before any manual intervention. Automatic reassignment could dispatch a second rider after pickup. |
| TomatoUnavailable or TomatoDegraded | Compare Prometheus targets with API readiness and deployment events. Check DNS, network policies, database and Redis connectivity. |
| TomatoDispatchBacklog or TomatoSlowOffers | Compare offer latency, queue depth and how often the worker reports `waiting`. Inspect dependency errors before adding replicas. Extra workers cannot create rider supply. |
| TomatoServerErrors or TomatoBackendErrors | Correlate error responses with structured logs. Redis outages block admission to limited routes. Existing streams refresh from PostgreSQL every five seconds even if notifications fail. |

The shared-database panels take the maximum across replicas. Adding the gauges would count the same orders multiple times. The sampler uses a single statement snapshot. A stale sampler makes any apparently healthy last sample suspect.

## Reconcile capacity

Use a read-only database connection to the primary. A pending offer consumes its reservation until the expiry transaction commits. A picked-up order still consumes capacity. An accepted offer is historical once delivery completes.

```sql
WITH reservations AS (
  SELECT rider_id, load FROM offers WHERE status = 'pending'
  UNION ALL
  SELECT rider_id, load FROM orders
  WHERE rider_id IS NOT NULL AND status IN ('READY', 'PICKED_UP')
), expected AS (
  SELECT rider_id, sum(load) AS units FROM reservations GROUP BY rider_id
)
SELECT r.id, r.used_capacity, coalesce(e.units, 0) AS expected
FROM riders r LEFT JOIN expected e ON e.rider_id = r.id
WHERE r.used_capacity <> coalesce(e.units, 0);
```

A healthy result has no rows. Never reset counters or replay payments based solely on an alert. The [failure-injection tests](../internal/storage/postgres/recovery_test.go) exercise these checks in disposable schemas.

## Rollout and recovery

- Take a recoverable database backup before migration. Rehearse on a restored copy with representative table sizes. Migration 003 installs transactional event triggers and builds indexes. Index creation can delay writes during startup. Size the maintenance window and startup timeout accordingly.
- Bring up one replica first. Confirm readiness and that the sampler has run. Check the history of a new test order through delivery in staging. Complete the rollout while watching the acceptance and integrity panels.
- The v2-to-v3 schema addition leaves the previous order columns in place. If a rollback is necessary, restore the previous **application** image while retaining the new event data. Do not clear the migrations table. An interrupted migration rolls back as a unit.
- A lost worker's claim is eligible for recovery after 15 seconds. An already committed offer keeps its original expiry. Verify a single reservation and wait for the replacement consumer before investigating a stuck job.
- Verify private metrics access and configure an alert receiver before on-call use. The supplied Prometheus rules are tested with `promtool` in CI. Notification delivery depends on the deployment.

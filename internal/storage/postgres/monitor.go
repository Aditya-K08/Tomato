package postgres

import (
	"context"
	"time"

	"tomato/internal/telemetry"
)

// All checks use one statement snapshot. Comparing gauges from different
// transactions could report corruption during a perfectly valid handover.
type dispatchHealth struct {
	queued, oldest, waiting, waitingAge, offline float64
	capacityDrift, assignmentDrift, outboxDrift  float64
}

func (s *Store) dispatchHealth(ctx context.Context) (dispatchHealth, error) {
	var h dispatchHealth
	err := s.db.QueryRowContext(ctx, `
 WITH active AS MATERIALIZED (
  SELECT o.id,o.status,o.load,o.rider_id,j.state,j.ready_at,
         f.rider_id AS offered_to,f.status AS offer_status,f.load AS offered_load
  FROM orders o LEFT JOIN dispatch_jobs j ON j.order_id=o.id
  LEFT JOIN offers f ON f.order_id=o.id AND f.status IN ('pending','accepted')
  WHERE o.status IN ('READY','PICKED_UP')
 ), expected AS (
  SELECT rider_id,sum(load) AS units FROM (
    SELECT rider_id,load FROM active WHERE rider_id IS NOT NULL
    UNION ALL
    SELECT rider_id,load FROM offers WHERE status='pending'
  ) reserved GROUP BY rider_id
 ), drift AS (
  SELECT count(*) AS mismatches FROM expected e
  FULL JOIN (SELECT id,used_capacity FROM riders WHERE used_capacity>0) r ON r.id=e.rider_id
  WHERE e.units IS DISTINCT FROM r.used_capacity
 ), backlog AS (
  SELECT count(*) AS depth,COALESCE(extract(epoch FROM now()-min(ready_at)),0) AS age
  FROM dispatch_jobs WHERE state<>'done'
 )
 SELECT (SELECT depth FROM backlog),(SELECT age FROM backlog),
  count(*) FILTER (WHERE a.rider_id IS NULL),
  COALESCE(extract(epoch FROM now()-min(a.ready_at) FILTER (WHERE a.rider_id IS NULL)),0),
  count(*) FILTER (WHERE a.rider_id IS NOT NULL AND
      (r.location_at IS NULL OR r.location_at<=now()-interval '60 seconds')),
  (SELECT mismatches FROM drift),
  count(*) FILTER (WHERE
     (a.rider_id IS NOT NULL AND (a.offer_status IS DISTINCT FROM 'accepted' OR a.offered_to IS DISTINCT FROM a.rider_id))
     OR (a.rider_id IS NULL AND (a.status='PICKED_UP' OR a.offer_status='accepted'))
     OR (a.offered_load IS NOT NULL AND a.load<>a.offered_load)),
  count(*) FILTER (WHERE a.rider_id IS NULL AND a.offered_to IS NULL
     AND (a.state IS NULL OR a.state='done'))
 FROM active a LEFT JOIN riders r ON r.id=a.rider_id`).Scan(
		&h.queued, &h.oldest, &h.waiting, &h.waitingAge, &h.offline,
		&h.capacityDrift, &h.assignmentDrift, &h.outboxDrift)
	return h, err
}

func (s *Store) MonitorQueue(ctx context.Context) {
	tick := time.NewTicker(10 * time.Second)
	defer tick.Stop()
	for {
		sample, cancel := context.WithTimeout(ctx, 2*time.Second)
		h, err := s.dispatchHealth(sample)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			telemetry.Dispatch.WithLabelValues("sample_error").Inc()
		} else {
			telemetry.QueueDepth.Set(h.queued)
			telemetry.QueueAge.Set(h.oldest)
			telemetry.Unassigned.Set(h.waiting)
			telemetry.UnassignedAge.Set(h.waitingAge)
			telemetry.Offline.Set(h.offline)
			telemetry.Integrity.WithLabelValues("capacity").Set(h.capacityDrift)
			telemetry.Integrity.WithLabelValues("assignment").Set(h.assignmentDrift)
			telemetry.Integrity.WithLabelValues("outbox").Set(h.outboxDrift)
			telemetry.LastSample.SetToCurrentTime()
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

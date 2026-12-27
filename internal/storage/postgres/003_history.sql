-- Append domain events inside the transaction that owns the mutation. The
-- sequence orders events for one order, not commit order across all orders.
CREATE TABLE order_events (
    seq BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id TEXT NOT NULL REFERENCES orders(id),
    kind TEXT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX order_events_recent ON order_events(order_id,seq DESC);

CREATE FUNCTION record_order_event() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    event_kind text;
    target text;
BEGIN
    IF TG_TABLE_NAME = 'orders' THEN
        target := NEW.id;
        IF TG_OP = 'INSERT' OR NEW.status IS DISTINCT FROM OLD.status THEN
            event_kind := NEW.status;
        ELSIF NEW.payment_status = 'succeeded' AND OLD.payment_status IS DISTINCT FROM NEW.payment_status THEN
            event_kind := 'PAYMENT_SUCCEEDED';
        ELSIF NEW.rider_id IS NOT NULL AND OLD.rider_id IS NULL THEN
            event_kind := 'ASSIGNED';
        END IF;
    ELSE
        target := NEW.order_id;
        IF TG_OP = 'INSERT' AND NEW.status = 'pending' THEN
            event_kind := 'OFFERED';
        ELSIF NEW.status = 'expired' AND OLD.status = 'pending' THEN
            event_kind := 'OFFER_EXPIRED';
        END IF;
    END IF;
    IF event_kind IS NOT NULL THEN
        INSERT INTO order_events(order_id,kind) VALUES (target,event_kind);
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER order_changes AFTER INSERT OR UPDATE OF status,payment_status,rider_id
    ON orders FOR EACH ROW EXECUTE FUNCTION record_order_event();
CREATE TRIGGER offer_changes AFTER INSERT OR UPDATE OF status
    ON offers FOR EACH ROW EXECUTE FUNCTION record_order_event();

-- Keep the operations sampler proportional to the active set.
CREATE INDEX orders_in_flight ON orders(id) INCLUDE (status,rider_id,load)
    WHERE status IN ('READY','PICKED_UP');
CREATE INDEX riders_reserved ON riders(id) WHERE used_capacity > 0;
CREATE INDEX jobs_waiting_since ON dispatch_jobs(ready_at) WHERE state <> 'done';

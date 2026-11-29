-- M5: transactional outbox, consumer dedup and the example notifications
-- consumer (DESIGN §6, §7).

-- +goose Up

-- One row per event, written in the same transaction as the state change it
-- describes. The relay claims a row (claimed_until), publishes it with no
-- transaction open, then sets published_at. Delivery is at-least-once.
CREATE TABLE outbox (
    id            uuid        PRIMARY KEY,
    aggregate_id  uuid        NOT NULL,
    type          text        NOT NULL,
    payload       jsonb       NOT NULL,
    created_at    timestamptz NOT NULL,
    -- A relay's claim on the row; another relay may take it once it passes.
    claimed_until timestamptz NULL,
    published_at  timestamptz NULL,
    -- A payment emits one event, when it reaches a final state.
    CONSTRAINT outbox_one_event_per_type UNIQUE (aggregate_id, type)
);

-- The relay scans unpublished rows, oldest first.
CREATE INDEX outbox_unpublished_idx ON outbox (created_at, id) WHERE published_at IS NULL;

-- Events are facts: never deleted, and only the relay's bookkeeping
-- (claimed_until, published_at) changes. published_at is set once.
-- +goose StatementBegin
CREATE FUNCTION outbox_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'outbox: DELETE is not allowed'
            USING ERRCODE = 'insufficient_privilege';
    END IF;
    IF (to_jsonb(NEW) - 'claimed_until' - 'published_at')
       IS DISTINCT FROM (to_jsonb(OLD) - 'claimed_until' - 'published_at') THEN
        RAISE EXCEPTION 'outbox: only claimed_until and published_at may change'
            USING ERRCODE = 'insufficient_privilege';
    END IF;
    IF OLD.published_at IS NOT NULL AND NEW.published_at IS DISTINCT FROM OLD.published_at THEN
        RAISE EXCEPTION 'outbox: published_at is set once'
            USING ERRCODE = 'insufficient_privilege';
    END IF;
    RETURN NEW;
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER outbox_guard
    BEFORE UPDATE OR DELETE ON outbox
    FOR EACH ROW EXECUTE FUNCTION outbox_guard();

-- Events each consumer has applied, inserted in the consumer's own
-- transaction together with the event's effect. No foreign key to outbox:
-- a consumer's store is conceptually separate. I7 checks the link.
CREATE TABLE consumer_dedup (
    consumer   text        NOT NULL,
    event_id   uuid        NOT NULL,
    applied_at timestamptz NOT NULL,
    PRIMARY KEY (consumer, event_id)
);

-- The example consumer's own table. event_id is deliberately not unique:
-- consumer_dedup is the mechanism under test, and I7 is what reports a
-- double apply.
CREATE TABLE notifications (
    id          bigserial   PRIMARY KEY,
    event_id    uuid        NOT NULL,
    payment_id  uuid        NOT NULL,
    merchant_id text        NOT NULL,
    kind        text        NOT NULL,
    message     text        NOT NULL,
    created_at  timestamptz NOT NULL
);

CREATE INDEX notifications_event_idx ON notifications (event_id);

-- Payments settled before the outbox existed get the event they would have
-- written, so every final payment has exactly one (I7).
INSERT INTO outbox (id, aggregate_id, type, payload, created_at)
SELECT gen_random_uuid(), p.id, 'payment.' || p.status,
       jsonb_build_object(
           'payment_id', p.id, 'merchant_id', p.merchant_id, 'amount', p.amount,
           'currency', p.currency, 'status', p.status, 'psp_charge_id', p.psp_charge_id),
       p.updated_at
FROM payments p
WHERE p.status <> 'pending';

-- +goose Down

DROP TABLE notifications;
DROP TABLE consumer_dedup;
DROP TRIGGER outbox_guard ON outbox;
DROP FUNCTION outbox_guard();
DROP TABLE outbox;

-- M4: payments and PSP webhook dedup (DESIGN §6, §7).

-- +goose Up

-- One row per payment. Pre-RPC creates it pending together with a pending
-- transfer that reserves the amount; Post-RPC, the webhook handler or the
-- recovery worker moves it forward once.
CREATE TABLE payments (
    id                  uuid        PRIMARY KEY,
    merchant_id         text        NOT NULL,
    -- The Idempotency-Key of the request that created it; a resumed request
    -- or the recovery worker finds the payment through it.
    idempotency_key     text        NOT NULL,
    amount              bigint      NOT NULL CHECK (amount > 0),
    currency            char(3)     NOT NULL,
    status              text        NOT NULL CHECK (status IN ('pending', 'succeeded', 'failed')),
    -- The PSP's charge ID, set when the outcome is known.
    psp_charge_id       text        NULL,
    pending_transfer_id uuid        NOT NULL UNIQUE REFERENCES transfers (id),
    created_at          timestamptz NOT NULL,
    updated_at          timestamptz NOT NULL,
    CONSTRAINT payments_succeeded_has_charge
        CHECK (status <> 'succeeded' OR psp_charge_id IS NOT NULL)
);

CREATE INDEX payments_idempotency_key_idx ON payments (merchant_id, idempotency_key, created_at);

-- The recovery worker scans pending payments, oldest first.
CREATE INDEX payments_pending_idx ON payments (updated_at) WHERE status = 'pending';

-- Payments move forward only: never deleted, status only from pending to a
-- final state, and only status, psp_charge_id and updated_at may change.
-- +goose StatementBegin
CREATE FUNCTION payments_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'payments: DELETE is not allowed'
            USING ERRCODE = 'insufficient_privilege';
    END IF;
    IF OLD.status <> 'pending' OR NEW.status NOT IN ('succeeded', 'failed') THEN
        RAISE EXCEPTION 'payments: invalid transition % -> %', OLD.status, NEW.status
            USING ERRCODE = 'insufficient_privilege';
    END IF;
    IF (to_jsonb(NEW) - 'status' - 'psp_charge_id' - 'updated_at')
       IS DISTINCT FROM (to_jsonb(OLD) - 'status' - 'psp_charge_id' - 'updated_at') THEN
        RAISE EXCEPTION 'payments: only status, psp_charge_id and updated_at may change'
            USING ERRCODE = 'insufficient_privilege';
    END IF;
    RETURN NEW;
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER payments_guard
    BEFORE UPDATE OR DELETE ON payments
    FOR EACH ROW EXECUTE FUNCTION payments_guard();

-- Webhook dedup: one row per PSP event applied, written in the same
-- transaction as the payment change it caused (or recorded as ignored).
CREATE TABLE psp_events (
    psp_event_id text        PRIMARY KEY,
    payment_id   uuid        NOT NULL REFERENCES payments (id),
    type         text        NOT NULL,
    received_at  timestamptz NOT NULL
);

CREATE INDEX psp_events_payment_idx ON psp_events (payment_id);

-- +goose Down

DROP TABLE psp_events;
DROP TRIGGER payments_guard ON payments;
DROP FUNCTION payments_guard();
DROP TABLE payments;

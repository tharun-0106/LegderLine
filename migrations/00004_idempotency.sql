-- M3: idempotency layer (DESIGN §8). One row per (merchant, Idempotency-Key)
-- holding the request fingerprint, the lease and the stored response.

-- +goose Up

CREATE TABLE idempotency_keys (
    merchant_id     text        NOT NULL,
    key             text        NOT NULL CHECK (length(key) BETWEEN 1 AND 255),
    -- SHA-256 of method, path and canonical JSON body.
    request_hash    bytea       NOT NULL CHECK (length(request_hash) = 32),
    -- Last phase boundary reached: 'started' when first leased, 'finished'
    -- once the response is stored. Payments (M4) add their own phases.
    recovery_point  text        NOT NULL DEFAULT 'started',
    -- Lease: while locked_until > now one request owns the key. It also
    -- fences a lease holder that overran: finishing requires an exact match.
    locked_until    timestamptz NULL,
    -- The stored response, replayed byte for byte. bytea, not jsonb, because
    -- jsonb reorders keys and drops whitespace.
    response_code   smallint    NULL CHECK (response_code BETWEEN 100 AND 599),
    response_body   bytea       NULL,
    created_at      timestamptz NOT NULL,
    PRIMARY KEY (merchant_id, key),
    CONSTRAINT idempotency_keys_response_complete
        CHECK ((response_code IS NULL) = (response_body IS NULL)),
    CONSTRAINT idempotency_keys_finished_unlocked
        CHECK (response_code IS NULL OR locked_until IS NULL)
);

-- The cleanup job deletes keys older than the retention period.
CREATE INDEX idempotency_keys_created_at_idx ON idempotency_keys (created_at);

-- The idempotency key, if any, of the request that caused each transition.
-- I4 joins these to idempotency_keys to check one key, one effect.
ALTER TABLE transfer_transitions
    ADD COLUMN idem_merchant_id text NULL,
    ADD COLUMN idem_key         text NULL,
    ADD CONSTRAINT transfer_transitions_idem_both
        CHECK ((idem_merchant_id IS NULL) = (idem_key IS NULL));

CREATE INDEX transfer_transitions_idem_idx ON transfer_transitions (idem_merchant_id, idem_key)
    WHERE idem_key IS NOT NULL;

-- +goose Down

DROP INDEX transfer_transitions_idem_idx;
ALTER TABLE transfer_transitions
    DROP CONSTRAINT transfer_transitions_idem_both,
    DROP COLUMN idem_key,
    DROP COLUMN idem_merchant_id;
DROP TABLE idempotency_keys;

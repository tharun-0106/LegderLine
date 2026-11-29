-- M1: ledger core. Accounts with four derived counters, transfers, their
-- transition history, and the append-only journal (DESIGN §7).

-- +goose Up

CREATE TABLE accounts (
    id               uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    currency         char(3)     NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    normal_balance   text        NOT NULL CHECK (normal_balance IN ('debit', 'credit')),
    allow_negative   boolean     NOT NULL DEFAULT false,
    debits_pending   bigint      NOT NULL DEFAULT 0 CHECK (debits_pending >= 0),
    debits_posted    bigint      NOT NULL DEFAULT 0 CHECK (debits_posted >= 0),
    credits_pending  bigint      NOT NULL DEFAULT 0 CHECK (credits_pending >= 0),
    credits_posted   bigint      NOT NULL DEFAULT 0 CHECK (credits_posted >= 0),
    version          bigint      NOT NULL DEFAULT 0,
    created_at       timestamptz NOT NULL,
    -- I3, enforced by the database as well as by the write path. numeric
    -- arithmetic so the check itself cannot overflow.
    CONSTRAINT accounts_no_overdraft CHECK (
        allow_negative
        OR (normal_balance = 'credit'
            AND credits_posted::numeric - debits_posted - debits_pending >= 0)
        OR (normal_balance = 'debit'
            AND debits_posted::numeric - credits_posted - credits_pending >= 0)
    )
);

CREATE TABLE transfers (
    id               uuid        PRIMARY KEY, -- client-chosen
    debit_account    uuid        NOT NULL REFERENCES accounts (id),
    credit_account   uuid        NOT NULL REFERENCES accounts (id),
    amount           bigint      NOT NULL CHECK (amount > 0),
    currency         char(3)     NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    status           text        NOT NULL CHECK (status IN ('pending', 'posted', 'voided', 'expired')),
    pending_id       uuid        NULL REFERENCES transfers (id),
    timeout_seconds  integer     NULL CHECK (timeout_seconds > 0),
    expires_at       timestamptz NULL,
    created_at       timestamptz NOT NULL,
    CHECK (debit_account <> credit_account)
);

CREATE INDEX transfers_debit_account_idx  ON transfers (debit_account);
CREATE INDEX transfers_credit_account_idx ON transfers (credit_account);

CREATE TABLE transfer_transitions (
    id           bigserial   PRIMARY KEY,
    transfer_id  uuid        NOT NULL REFERENCES transfers (id),
    from_status  text        NULL, -- NULL for the creating transition
    to_status    text        NOT NULL,
    amount       bigint      NOT NULL CHECK (amount > 0),
    at           timestamptz NOT NULL
);

CREATE INDEX transfer_transitions_transfer_idx ON transfer_transitions (transfer_id);

CREATE TABLE journal_entries (
    seq          bigserial PRIMARY KEY,
    transfer_id  uuid      NOT NULL REFERENCES transfers (id),
    account_id   uuid      NOT NULL REFERENCES accounts (id),
    kind         text      NOT NULL CHECK (kind IN (
                     'pending_debit', 'pending_credit',
                     'post_debit', 'post_credit',
                     'release_debit', 'release_credit')),
    amount       bigint    NOT NULL CHECK (amount > 0),
    prev_hash    bytea     NULL, -- filled from M8
    hash         bytea     NULL  -- filled from M8
);

CREATE INDEX journal_entries_account_seq_idx ON journal_entries (account_id, seq);

-- journal_entries is append-only (CLAUDE.md rule 3). Corrections are
-- reversing transfers.
-- +goose StatementBegin
CREATE FUNCTION journal_entries_append_only() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'journal_entries is append-only: % is not allowed', TG_OP
        USING ERRCODE = 'insufficient_privilege';
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER journal_entries_no_update_delete
    BEFORE UPDATE OR DELETE ON journal_entries
    FOR EACH ROW EXECUTE FUNCTION journal_entries_append_only();

CREATE TRIGGER journal_entries_no_truncate
    BEFORE TRUNCATE ON journal_entries
    FOR EACH STATEMENT EXECUTE FUNCTION journal_entries_append_only();

-- +goose Down

DROP TABLE journal_entries;
DROP FUNCTION journal_entries_append_only();
DROP TABLE transfer_transitions;
DROP TABLE transfers;
DROP TABLE accounts;

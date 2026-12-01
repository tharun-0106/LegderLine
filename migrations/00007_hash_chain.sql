-- M8: tamper-evident journal (DESIGN §3 I8, §7). Each entry is chained by
-- hash = SHA-256(prev_hash ‖ canonical entry), where canonical entry is
--   int8send(seq) ‖ uuid_send(transfer_id) ‖ uuid_send(account_id)
--   ‖ int8send(amount) ‖ convert_to(kind, 'UTF8')
-- and the first entry's prev_hash is 32 zero bytes. journal_head holds the
-- chain head: appends lock it, take seq = last_seq + 1, … and move it
-- forward in their own transaction. journal_segments holds sealed ranges.

-- +goose Up

CREATE TABLE journal_head (
    id         boolean PRIMARY KEY DEFAULT true CHECK (id), -- exactly one row
    last_seq   bigint  NOT NULL CHECK (last_seq >= 0),
    last_hash  bytea   NOT NULL CHECK (octet_length(last_hash) = 32)
);

-- The head only moves forward and is never deleted.
-- +goose StatementBegin
CREATE FUNCTION journal_head_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP <> 'UPDATE' THEN
        RAISE EXCEPTION 'journal_head: % is not allowed', TG_OP
            USING ERRCODE = 'insufficient_privilege';
    END IF;
    IF NEW.last_seq < OLD.last_seq THEN
        RAISE EXCEPTION 'journal_head: last_seq may not move back (% -> %)', OLD.last_seq, NEW.last_seq
            USING ERRCODE = 'insufficient_privilege';
    END IF;
    RETURN NEW;
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER journal_head_guard
    BEFORE UPDATE OR DELETE ON journal_head
    FOR EACH ROW EXECUTE FUNCTION journal_head_guard();

CREATE TRIGGER journal_head_no_truncate
    BEFORE TRUNCATE ON journal_head
    FOR EACH STATEMENT EXECUTE FUNCTION journal_head_guard();

-- Backfill the chain over entries written before M8, in seq order. This is
-- the only place the append-only trigger is ever lifted, inside this
-- migration's transaction.
ALTER TABLE journal_entries DISABLE TRIGGER journal_entries_no_update_delete;

-- +goose StatementBegin
DO $$
DECLARE
    prev bytea := decode(repeat('00', 32), 'hex');
    last bigint := 0;
    h    bytea;
    r    record;
BEGIN
    FOR r IN SELECT seq, transfer_id, account_id, kind, amount FROM journal_entries ORDER BY seq LOOP
        h := sha256(prev || int8send(r.seq) || uuid_send(r.transfer_id) || uuid_send(r.account_id)
                    || int8send(r.amount) || convert_to(r.kind, 'UTF8'));
        UPDATE journal_entries SET prev_hash = prev, hash = h WHERE seq = r.seq;
        prev := h;
        last := r.seq;
    END LOOP;
    INSERT INTO journal_head (last_seq, last_hash) VALUES (last, prev);
END;
$$;
-- +goose StatementEnd

ALTER TABLE journal_entries ENABLE TRIGGER journal_entries_no_update_delete;

-- seq now comes from journal_head, never from a sequence.
ALTER TABLE journal_entries
    ALTER COLUMN seq DROP DEFAULT,
    ALTER COLUMN prev_hash SET NOT NULL,
    ALTER COLUMN hash SET NOT NULL,
    ADD CONSTRAINT journal_entries_prev_hash_len CHECK (octet_length(prev_hash) = 32),
    ADD CONSTRAINT journal_entries_hash_len CHECK (octet_length(hash) = 32);
DROP SEQUENCE journal_entries_seq_seq;

-- Sealed ranges of the journal. manifest_hash = SHA-256(previous segment's
-- manifest_hash (zeros for segment 1) ‖ int8send(segment_no)
-- ‖ int8send(first_seq) ‖ int8send(last_seq) ‖ hash of each entry in the
-- range, in seq order).
CREATE TABLE journal_segments (
    segment_no     bigint      PRIMARY KEY CHECK (segment_no > 0),
    first_seq      bigint      NOT NULL UNIQUE,
    last_seq       bigint      NOT NULL UNIQUE,
    manifest_hash  bytea       NOT NULL CHECK (octet_length(manifest_hash) = 32),
    sealed_at      timestamptz NOT NULL,
    CHECK (first_seq <= last_seq)
);

-- +goose StatementBegin
CREATE FUNCTION journal_segments_append_only() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'journal_segments is append-only: % is not allowed', TG_OP
        USING ERRCODE = 'insufficient_privilege';
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER journal_segments_no_update_delete
    BEFORE UPDATE OR DELETE ON journal_segments
    FOR EACH ROW EXECUTE FUNCTION journal_segments_append_only();

CREATE TRIGGER journal_segments_no_truncate
    BEFORE TRUNCATE ON journal_segments
    FOR EACH STATEMENT EXECUTE FUNCTION journal_segments_append_only();

-- +goose Down

DROP TABLE journal_segments;
DROP FUNCTION journal_segments_append_only();

CREATE SEQUENCE journal_entries_seq_seq OWNED BY journal_entries.seq;
SELECT setval('journal_entries_seq_seq', coalesce((SELECT max(seq) FROM journal_entries), 0) + 1, false);
ALTER TABLE journal_entries
    ALTER COLUMN seq SET DEFAULT nextval('journal_entries_seq_seq'),
    ALTER COLUMN prev_hash DROP NOT NULL,
    ALTER COLUMN hash DROP NOT NULL,
    DROP CONSTRAINT journal_entries_prev_hash_len,
    DROP CONSTRAINT journal_entries_hash_len;

DROP TABLE journal_head;
DROP FUNCTION journal_head_guard();

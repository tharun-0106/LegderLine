-- M2: two-phase transfers. A pending transfer reserves funds in the pending
-- counters and moves, in place, to posted, voided or expired (DESIGN §5).

-- +goose Up

-- A transfer has a timeout exactly when it has a deadline. Only pending
-- (two-phase) transfers have either.
ALTER TABLE transfers
    ADD CONSTRAINT transfers_timeout_has_deadline
    CHECK ((timeout_seconds IS NULL) = (expires_at IS NULL));

-- The expiry sweeper scans due pending transfers by deadline.
CREATE INDEX transfers_pending_expiry_idx ON transfers (expires_at) WHERE status = 'pending';

-- I6 at the database level: a transfer row is never deleted, and the only
-- allowed update moves status from pending to a final state, changing no
-- other column. Final states never change.
-- +goose StatementBegin
CREATE FUNCTION transfers_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'transfers: DELETE is not allowed'
            USING ERRCODE = 'insufficient_privilege';
    END IF;
    IF OLD.status <> 'pending' OR NEW.status NOT IN ('posted', 'voided', 'expired') THEN
        RAISE EXCEPTION 'transfers: invalid transition % -> %', OLD.status, NEW.status
            USING ERRCODE = 'insufficient_privilege';
    END IF;
    IF (to_jsonb(NEW) - 'status') IS DISTINCT FROM (to_jsonb(OLD) - 'status') THEN
        RAISE EXCEPTION 'transfers: only status may change'
            USING ERRCODE = 'insufficient_privilege';
    END IF;
    RETURN NEW;
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER transfers_guard
    BEFORE UPDATE OR DELETE ON transfers
    FOR EACH ROW EXECUTE FUNCTION transfers_guard();

-- +goose Down

DROP TRIGGER transfers_guard ON transfers;
DROP FUNCTION transfers_guard();
DROP INDEX transfers_pending_expiry_idx;
ALTER TABLE transfers DROP CONSTRAINT transfers_timeout_has_deadline;

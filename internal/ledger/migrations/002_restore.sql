
-- Effective label restore support.
--
-- A restore is an operator-driven write that copies the value (or tombstone)
-- of a chosen historical revision onto the current head of a label. Restore
-- revisions are first-class ledger rows, so every earlier revision and every
-- previously recorded receive effect remains inspectable. They are marked
-- with the dedicated 'restore' category and reference both the label head
-- they supersede (previous) and the revision they were copied from (basis).
DO $$
BEGIN
    ALTER TABLE revisions DROP CONSTRAINT revisions_category_check;
EXCEPTION WHEN undefined_object THEN
    -- The baseline table did not name the check constraint explicitly.
    EXECUTE (
        SELECT 'ALTER TABLE revisions DROP CONSTRAINT ' || conname
        FROM pg_constraint
        WHERE conrelid = 'revisions'::regclass AND contype = 'c'
          AND pg_get_constraintdef(oid) LIKE '%category%'
        LIMIT 1
    );
END $$;
ALTER TABLE revisions ADD CONSTRAINT revisions_category_check
    CHECK (category IN ('current', 'historical', 'restore'));
-- basis is a single-column reference into the composite (collection, seq)
-- primary key, so it needs a matching unique target on seq alone per collection.
ALTER TABLE revisions ADD COLUMN basis bigint;
ALTER TABLE revisions ADD CONSTRAINT revisions_basis_fkey
    FOREIGN KEY (collection, basis) REFERENCES revisions(collection, seq);

DO $$
BEGIN
    ALTER TABLE shadow_revisions DROP CONSTRAINT shadow_revisions_category_check;
EXCEPTION WHEN undefined_object THEN
    EXECUTE (
        SELECT 'ALTER TABLE shadow_revisions DROP CONSTRAINT ' || conname
        FROM pg_constraint
        WHERE conrelid = 'shadow_revisions'::regclass AND contype = 'c'
          AND pg_get_constraintdef(oid) LIKE '%category%'
        LIMIT 1
    );
END $$;
ALTER TABLE shadow_revisions ADD CONSTRAINT shadow_revisions_category_check
    CHECK (category IN ('current', 'historical', 'restore'));
ALTER TABLE shadow_revisions ADD COLUMN basis bigint;

-- Restore commands are idempotent like ordinary writes: retrying the same key
-- returns the original result, reusing a key for another command conflicts.
-- The head captured at request time is the optimistic concurrency guard.
CREATE TABLE IF NOT EXISTS restore_requests (
    collection text NOT NULL REFERENCES collections(id),
    id text NOT NULL,
    fingerprint text NOT NULL,
    artifact text NOT NULL,
    label text NOT NULL,
    expected_head bigint NOT NULL CHECK (expected_head >= 0),
    first_seq bigint NOT NULL,
    last_seq bigint NOT NULL CHECK (last_seq >= first_seq),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(collection, id),
    FOREIGN KEY(collection, first_seq) REFERENCES revisions(collection, seq),
    FOREIGN KEY(collection, last_seq) REFERENCES revisions(collection, seq)
);

-- Restore revisions are not republished: they carry no outbox row, so the
-- publisher cannot select them and the delivery watermarks stay put.

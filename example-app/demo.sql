-- Deliberately NO unique constraint on task_id and no foreign key: the exactly-once demo must
-- be kept to one row per task by the transaction alone, not by a constraint, and an order
-- outlives its task row when retention prunes it.
CREATE TABLE demo_orders (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    task_id      BIGINT NOT NULL,
    amount_cents INTEGER NOT NULL CHECK (amount_cents > 0),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The relay records a message it cannot decode here when it deletes the pending row.
CREATE TABLE outbox_rejected (
    outbox_id   BIGINT PRIMARY KEY REFERENCES queue_outbox (id) ON DELETE CASCADE,
    error       TEXT NOT NULL,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- M4: durable timers (SPEC §6.7). One row per TimerStarted event, created in the same transaction.
-- The row is only a scan index: history stays the source of truth (TimerFired/TimerCanceled), and the
-- status here is updated in the same transaction as those events.
CREATE TABLE timers (
    workflow_id       text        NOT NULL REFERENCES workflow_executions (workflow_id),
    timer_seq         bigint      NOT NULL,
    started_event_seq bigint      NOT NULL,
    fire_at           timestamptz NOT NULL,
    status            text        NOT NULL CHECK (status IN ('PENDING', 'FIRED', 'CANCELED')),
    PRIMARY KEY (workflow_id, timer_seq)
);

-- The timer firer's query: "due pending timers, oldest first". Fired/canceled rows drop out of the index,
-- so the scan stays cheap however many timers have ever existed.
CREATE INDEX timers_pending_fire_at_idx ON timers (fire_at) WHERE status = 'PENDING';

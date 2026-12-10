-- Core event-sourced schema (SPEC §4). Every state change for a workflow happens in one transaction
-- that locks its workflow_executions row, appends to workflow_events, and creates/updates tasks.

-- Current state of each execution. A projection (cache) of workflow_events, kept in sync in the same
-- transaction; also the row we lock to serialize transitions for one workflow.
CREATE TABLE workflow_executions (
    workflow_id          text        PRIMARY KEY CHECK (length(workflow_id) BETWEEN 1 AND 255),
    workflow_type        text        NOT NULL,
    task_queue           text        NOT NULL,
    status               text        NOT NULL CHECK (status IN ('RUNNING', 'COMPLETED', 'FAILED', 'CANCELED')),
    input                jsonb,
    result               jsonb,
    failure              jsonb,
    next_event_seq       bigint      NOT NULL DEFAULT 1,
    workflow_task_open   boolean     NOT NULL DEFAULT false,
    needs_workflow_task  boolean     NOT NULL DEFAULT false,
    created_at           timestamptz NOT NULL DEFAULT now(),
    updated_at           timestamptz NOT NULL DEFAULT now(),
    closed_at            timestamptz
);

-- Append-only history: the source of truth. The composite primary key makes a duplicate or forked
-- history physically impossible, a safety net under the application-level row lock.
CREATE TABLE workflow_events (
    workflow_id  text        NOT NULL REFERENCES workflow_executions (workflow_id),
    seq          bigint      NOT NULL CHECK (seq > 0),
    event_type   text        NOT NULL,
    attributes   jsonb       NOT NULL,
    created_at   timestamptz NOT NULL,
    PRIMARY KEY (workflow_id, seq)
);

-- Work queue for workflow and activity tasks, dequeued with FOR UPDATE SKIP LOCKED (M2).
CREATE TABLE tasks (
    task_id                     bigserial   PRIMARY KEY,
    workflow_id                 text        NOT NULL REFERENCES workflow_executions (workflow_id),
    kind                        text        NOT NULL CHECK (kind IN ('WORKFLOW', 'ACTIVITY')),
    task_queue                  text        NOT NULL,
    scheduled_event_seq         bigint      NOT NULL,   -- seq of the *TaskScheduled event that created this task
    activity_seq                bigint,                 -- SDK command seq (activity tasks only)
    activity_type               text,
    input                       jsonb,
    status                      text        NOT NULL CHECK (status IN ('PENDING', 'LEASED', 'COMPLETED')),
    attempt                     int         NOT NULL DEFAULT 1 CHECK (attempt >= 1),
    visible_at                  timestamptz NOT NULL,
    lease_token                 uuid,
    lease_owner                 text,
    lease_expires_at            timestamptz,
    last_heartbeat_at           timestamptz,
    heartbeat_details           jsonb,
    schedule_to_close_deadline  timestamptz,
    options                     jsonb       NOT NULL DEFAULT '{}'::jsonb,
    last_failure                jsonb,
    created_at                  timestamptz NOT NULL DEFAULT now(),
    CHECK (kind = 'WORKFLOW' OR (activity_seq IS NOT NULL AND activity_type IS NOT NULL))
);

-- At most one task per scheduling event: a bug that tried to enqueue the same work twice fails loudly.
CREATE UNIQUE INDEX tasks_workflow_scheduled_event_uq ON tasks (workflow_id, scheduled_event_seq);

-- Partial indexes: only the rows a poller or reaper actually scans. Completed tasks pile up over time,
-- but they don't bloat these indexes or slow the dequeue query.
CREATE INDEX tasks_pending_idx ON tasks (task_queue, kind, visible_at) WHERE status = 'PENDING';
CREATE INDEX tasks_lease_expiry_idx ON tasks (lease_expires_at) WHERE status = 'LEASED';

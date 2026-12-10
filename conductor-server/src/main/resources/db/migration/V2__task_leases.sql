-- M2: activity attempt deadlines and the indexes the lease reaper scans.

-- When the current attempt must finish (lease start + start_to_close). Heartbeats extend
-- lease_expires_at, but never past this point.
ALTER TABLE tasks ADD COLUMN attempt_deadline timestamptz;

-- Pending activities nobody picked up before their overall deadline (e.g. no workers running).
CREATE INDEX tasks_pending_schedule_to_close_idx ON tasks (schedule_to_close_deadline)
    WHERE status = 'PENDING' AND schedule_to_close_deadline IS NOT NULL;

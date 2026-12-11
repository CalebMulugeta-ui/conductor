-- When the current lease started (database time). With visible_at, gives each dispatch's schedule-to-start
-- latency (leased_at - visible_at): how long ready work waited for a worker, the key scaling signal (SPEC §8).
ALTER TABLE tasks ADD COLUMN leased_at timestamptz;

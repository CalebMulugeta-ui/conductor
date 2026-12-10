-- Transactional outbox (M6, SPEC §4.4). A transition that appends events also inserts one row per event
-- here, in the same transaction; the outbox relay publishes them to Kafka and deletes them once the broker
-- has acknowledged. So "event committed" and "event will be published" can never disagree.
--
-- A row is a pointer to the event, not a copy: the event itself was written in the same transaction, so
-- the relay joins workflow_events instead of the hot path writing every payload twice.
--
-- Rows are deleted when published (no published_at flag): the table holds only the backlog, so it stays
-- small, and "unpublished" is simply "present", which is what makes the relay immune to transactions
-- committing out of id order (see OutboxRelay).
CREATE TABLE event_outbox (
    id          bigserial PRIMARY KEY,   -- publish order; per workflow it follows seq (see OutboxRelay)
    workflow_id text   NOT NULL,
    seq         bigint NOT NULL
);

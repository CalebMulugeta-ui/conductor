package dev.conductor.server.outbox;

import java.time.Instant;

/**
 * One history event on its way to Kafka.
 *
 * @param outboxId       the outbox row, deleted once the broker has acknowledged
 * @param attributesJson the event's attributes, exactly as stored in {@code workflow_events}
 */
public record OutboxMessage(long outboxId, String workflowId, long seq, String eventType, Instant timestamp,
                            String attributesJson) {
}

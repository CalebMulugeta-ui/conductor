package dev.conductor.server.outbox;

import java.util.List;

/**
 * Where the outbox relay sends events: Kafka in production ({@link KafkaEventPublisher}), a recording fake
 * in tests.
 *
 * <p>Contract: return normally only once <em>every</em> message in the batch is durably accepted, in order
 * per workflow; otherwise throw. Messages may have been delivered before the exception (the broker
 * acknowledged part of the batch), so the relay re-sends the whole batch and consumers see duplicates, never
 * gaps.
 */
public interface EventPublisher {

    void publish(List<OutboxMessage> batch);
}

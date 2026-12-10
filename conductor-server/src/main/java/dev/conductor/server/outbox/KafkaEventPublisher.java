package dev.conductor.server.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Publishes history events to a Kafka topic, keyed by workflow id.
 *
 * <p>Kafka orders records only within a partition, and the key picks the partition, so keying by workflow
 * id puts each workflow's events in one partition, in order. Consumers in a group still scale out across
 * partitions, one workflow never being split between them.
 *
 * <p>Delivery settings:
 * <ul>
 *   <li>{@code acks=all}: a send counts only once every in-sync replica has it, so an acknowledged event
 *       survives a broker failure, and only then is its outbox row deleted.
 *   <li>{@code enable.idempotence=true}: the broker discards the producer's own retries (sequence numbers
 *       per partition), so a retried send can neither duplicate nor reorder records within a partition.
 *   <li>{@code delivery.timeout.ms}: bounds how long a batch can take, and with it the relay transaction.
 * </ul>
 * Message value: {@code {"workflowId", "seq", "eventType", "timestamp", "attributes"}}, the same shape as
 * the REST history API.
 */
public class KafkaEventPublisher implements EventPublisher, AutoCloseable {

    private final Producer<String, String> producer;
    private final String topic;
    private final ObjectMapper json;

    public KafkaEventPublisher(String bootstrapServers, String topic, ObjectMapper json) {
        this(new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ProducerConfig.CLIENT_ID_CONFIG, "conductor-outbox",
                ProducerConfig.ACKS_CONFIG, "all",
                ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true,
                ProducerConfig.LINGER_MS_CONFIG, 5,
                ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 10_000,
                ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30_000,
                ProducerConfig.MAX_BLOCK_MS_CONFIG, 10_000, // metadata wait when the broker is unreachable
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class)), topic, json);
    }

    KafkaEventPublisher(Producer<String, String> producer, String topic, ObjectMapper json) {
        this.producer = producer;
        this.topic = topic;
        this.json = json;
    }

    @Override
    public void publish(List<OutboxMessage> batch) {
        List<Future<RecordMetadata>> acks = new ArrayList<>(batch.size());
        for (OutboxMessage message : batch) {
            acks.add(producer.send(new ProducerRecord<>(topic, message.workflowId(), toJson(message))));
        }
        producer.flush();
        try {
            for (Future<RecordMetadata> ack : acks) {
                ack.get();
            }
        } catch (ExecutionException e) {
            throw new IllegalStateException("Kafka did not acknowledge the batch", e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while waiting for Kafka", e);
        }
    }

    String toJson(OutboxMessage message) {
        try {
            ObjectNode node = json.createObjectNode()
                    .put("workflowId", message.workflowId())
                    .put("seq", message.seq())
                    .put("eventType", message.eventType())
                    .put("timestamp", message.timestamp().toString());
            node.set("attributes", json.readTree(message.attributesJson()));
            return json.writeValueAsString(node);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("unserializable event " + message.workflowId() + "#" + message.seq(), e);
        }
    }

    @Override
    public void close() {
        producer.close(Duration.ofSeconds(5));
    }
}

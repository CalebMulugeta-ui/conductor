package dev.conductor.server;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.testcontainers.kafka.KafkaContainer;

/**
 * A real Kafka broker (KRaft mode, no ZooKeeper) for tests, shared by the whole test JVM like
 * {@link PostgresTestcontainer}. Same image as docker-compose. Tests isolate themselves with a fresh topic
 * each instead of sharing one.
 */
public final class KafkaTestcontainer {

    public static final String IMAGE = "apache/kafka:3.9.2";

    private static final KafkaContainer CONTAINER = new KafkaContainer(IMAGE)
            // The image defaults to a 1 GB heap; a test broker with a few topics needs far less.
            .withEnv("KAFKA_HEAP_OPTS", "-Xms256m -Xmx256m");

    private KafkaTestcontainer() {
    }

    /** Bootstrap servers of the shared broker, started on first use. */
    public static String bootstrapServers() {
        CONTAINER.start(); // no-op if already running
        return CONTAINER.getBootstrapServers();
    }

    /**
     * Creates a topic with several partitions, so per-workflow ordering actually depends on keying (with one
     * partition, everything would be ordered by accident).
     */
    public static void createTopic(String topic, int partitions) {
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1))).all().get();
        } catch (ExecutionException e) {
            throw new IllegalStateException("could not create topic " + topic, e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}

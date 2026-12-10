package dev.conductor.server.outbox;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.conductor.server.config.ConductorProperties;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.transaction.support.TransactionTemplate;

/** The relay and its Kafka publisher exist only with {@code conductor.outbox.enabled=true}. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "conductor.outbox", name = "enabled", havingValue = "true")
class OutboxConfig {

    @Bean
    EventPublisher eventPublisher(ConductorProperties properties, ObjectMapper json) {
        ConductorProperties.Outbox outbox = properties.outbox();
        return new KafkaEventPublisher(outbox.bootstrapServers(), outbox.topic(), json);
    }

    @Bean
    OutboxRelay outboxRelay(OutboxRepository outbox, EventPublisher publisher, TransactionTemplate tx,
                            ConductorProperties properties) {
        return new OutboxRelay(outbox, publisher, tx, properties);
    }
}

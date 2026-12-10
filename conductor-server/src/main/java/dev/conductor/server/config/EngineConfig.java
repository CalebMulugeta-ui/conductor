package dev.conductor.server.config;

import java.util.concurrent.ThreadLocalRandom;
import java.util.function.DoubleSupplier;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(ConductorProperties.class)
public class EngineConfig {

    /** Uniform random in [0, 1) for retry jitter. A bean so tests could make it deterministic. */
    @Bean
    DoubleSupplier retryJitter() {
        return () -> ThreadLocalRandom.current().nextDouble();
    }
}

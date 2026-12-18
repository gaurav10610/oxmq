package io.oxmq.spring.outbox;

import io.oxmq.serializer.JobSerializer;
import io.oxmq.spring.OxmqAutoConfiguration;
import io.oxmq.spring.OxmqProperties;
import io.oxmq.spring.OxmqTemplate;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;

/**
 * Opt-in auto-configuration for the OxMQ Transactional Outbox engine.
 * <p>
 * Activated explicitly via {@link EnableOxmqOutbox}. Uses an {@link InMemoryOxmqOutboxRepository}
 * only when no persistent RDBMS {@link OxmqOutboxRepository} bean is supplied (for local dev/tests).
 */
@AutoConfiguration(after = OxmqAutoConfiguration.class)
public class OxmqOutboxAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(OxmqOutboxRepository.class)
    public OxmqOutboxRepository inMemoryOxmqOutboxRepository() {
        return new InMemoryOxmqOutboxRepository();
    }

    @Bean
    @ConditionalOnMissingBean(OxmqOutboxService.class)
    public OxmqOutboxService oxmqOutboxService(OxmqOutboxRepository repository, JobSerializer serializer) {
        return new DefaultOxmqOutboxService(repository, serializer);
    }

    @Bean
    @ConditionalOnMissingBean(OxmqOutboxPublisher.class)
    @ConditionalOnProperty(prefix = "oxmq.outbox", name = "enabled", havingValue = "true", matchIfMissing = true)
    @ConditionalOnBean({OxmqOutboxRepository.class, OxmqTemplate.class})
    public OxmqOutboxPublisher oxmqOutboxPublisher(OxmqOutboxRepository repository,
                                                   OxmqTemplate template,
                                                   JobSerializer serializer,
                                                   OxmqProperties properties) {
        OxmqProperties.Outbox outbox = properties.getOutbox() != null ? properties.getOutbox() : new OxmqProperties.Outbox();
        return new OxmqOutboxPublisher(
                repository,
                template,
                serializer,
                outbox.getBatchSize(),
                outbox.getPollIntervalMs(),
                outbox.getPurgeRetention()
        );
    }
}

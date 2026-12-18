package io.oxmq.spring.actuator;

import io.lettuce.core.RedisClient;
import io.oxmq.client.RedisConnectionManager;
import io.oxmq.spring.postprocessor.OxmqListenerAnnotationBeanPostProcessor;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;

/**
 * Actuator HealthIndicator reporting OxMQ Redis connectivity and active listener status.
 * Reuses the shared {@link RedisConnectionManager} connection instead of opening a new TCP
 * socket on every health probe.
 */
public class OxmqHealthIndicator implements HealthIndicator {

    private final RedisConnectionManager connectionManager;
    private final RedisClient redisClient;
    private final OxmqListenerAnnotationBeanPostProcessor postProcessor;
    private final String prefix;

    public OxmqHealthIndicator(RedisConnectionManager connectionManager,
                               OxmqListenerAnnotationBeanPostProcessor postProcessor,
                               String prefix) {
        this.connectionManager = connectionManager;
        this.redisClient = null;
        this.postProcessor = postProcessor;
        this.prefix = prefix;
    }

    public OxmqHealthIndicator(RedisClient redisClient, OxmqListenerAnnotationBeanPostProcessor postProcessor) {
        this(redisClient, postProcessor, null);
    }

    public OxmqHealthIndicator(RedisClient redisClient, OxmqListenerAnnotationBeanPostProcessor postProcessor, String prefix) {
        this.connectionManager = null;
        this.redisClient = redisClient;
        this.postProcessor = postProcessor;
        this.prefix = prefix;
    }

    @Override
    public Health health() {
        try {
            String ping;
            if (connectionManager != null) {
                ping = connectionManager.getCommandConnection().sync().ping();
            } else {
                try (var conn = redisClient.connect()) {
                    ping = conn.sync().ping();
                }
            }
            int workerCount = postProcessor != null ? postProcessor.getRegisteredWorkers().size() : 0;
            boolean running = postProcessor != null && postProcessor.isRunning();
            String ns = (prefix != null && !prefix.isBlank()) ? prefix : "bull";

            if ("PONG".equalsIgnoreCase(ping)) {
                Health.Builder builder = Health.up()
                        .withDetail("redis", "CONNECTED")
                        .withDetail("namespace", ns)
                        .withDetail("registeredWorkers", workerCount)
                        .withDetail("workersRunning", running);
                return builder.build();
            } else {
                return Health.down().withDetail("redis", "Unexpected PING response: " + ping).build();
            }
        } catch (Exception e) {
            return Health.down(e).withDetail("redis", "DISCONNECTED").build();
        }
    }
}

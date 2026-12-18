package io.oxmq.spring;

import io.oxmq.client.QueueKeys;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.core.env.Environment;

/**
 * Configuration properties for OxMQ in Spring Boot.
 */
@ConfigurationProperties(prefix = "oxmq")
public class OxmqProperties {

    /**
     * Service-level namespace prefix for all queues, workers, and events.
     * When left unspecified, automatically defaults to ${spring.application.name} if configured,
     * or "bull" for standard default wire-compatibility.
     */
    private String prefix;

    /**
     * Redis connection properties.
     */
    private Redis redis = new Redis();

    /**
     * Default concurrency for worker listeners when not specified.
     */
    private int defaultConcurrency = 20;

    /**
     * Whether to use Java 21 Virtual Threads by default.
     */
    private boolean virtualThreads = true;

    /**
     * Maximum approximate number of events retained in the Redis stream (bull:<queue>:events).
     * Defaults to BullMQ standard 10,000. Lower values (e.g. 1000) significantly reduce Redis RAM usage.
     */
    private int maxLenEvents = -1;

    /**
     * Default job retention options for all queues created via OxmqTemplate / OxmqQueue.
     */
    private DefaultJobOptions defaultJobOptions = new DefaultJobOptions();

    /**
     * Whether to wrap queue keys in Redis Cluster hash-tags ({prefix:queueName}) to guarantee
     * single-slot collocation on Redis Cluster and avoid CROSSSLOT errors.
     */
    private boolean clusterHashTags = false;

    /**
     * Whether Micrometer metrics are enabled.
     */
    private boolean metricsEnabled = true;

    /**
     * Whether per-group metrics tagging (group=<groupId>) is enabled.
     * Disabled by default to avoid high-cardinality metric explosion.
     */
    private boolean groupMetricsEnabled = false;

    /**
     * W3C OpenTelemetry distributed tracing and MDC propagation configuration.
     */
    private Tracing tracing = new Tracing();

    /**
     * Transactional outbox configuration (active when {@code @EnableOxmqOutbox} is present).
     */
    private Outbox outbox = new Outbox();

    public boolean isClusterHashTags() {
        return clusterHashTags;
    }

    public void setClusterHashTags(boolean clusterHashTags) {
        this.clusterHashTags = clusterHashTags;
    }

    public int getMaxLenEvents() {
        return maxLenEvents;
    }

    public void setMaxLenEvents(int maxLenEvents) {
        this.maxLenEvents = maxLenEvents;
    }

    public DefaultJobOptions getDefaultJobOptions() {
        return defaultJobOptions;
    }

    public void setDefaultJobOptions(DefaultJobOptions defaultJobOptions) {
        this.defaultJobOptions = defaultJobOptions;
    }

    public String getPrefix() {
        return prefix;
    }

    public void setPrefix(String prefix) {
        this.prefix = prefix;
    }

    /**
     * Resolves the effective service namespace prefix following the strict precedence hierarchy:
     * <ol>
     *   <li>Explicit {@code oxmq.prefix} property</li>
     *   <li>{@code spring.application.name} if configured in Environment</li>
     *   <li>{@code OXMQ_PREFIX} environment variable / {@code -Doxmq.prefix} system property</li>
     *   <li>Fallback default {@code "bull"}</li>
     * </ol>
     */
    public String resolvePrefix(Environment env) {
        if (prefix != null && !prefix.isBlank()) {
            return prefix.trim();
        }
        if (env != null) {
            String appName = env.getProperty("spring.application.name");
            if (appName != null && !appName.isBlank()) {
                return appName.trim();
            }
        }
        return QueueKeys.resolvePrefix(null);
    }

    public Redis getRedis() {
        return redis;
    }

    public void setRedis(Redis redis) {
        this.redis = redis;
    }

    public int getDefaultConcurrency() {
        return defaultConcurrency;
    }

    public void setDefaultConcurrency(int defaultConcurrency) {
        this.defaultConcurrency = defaultConcurrency;
    }

    public boolean isVirtualThreads() {
        return virtualThreads;
    }

    public void setVirtualThreads(boolean virtualThreads) {
        this.virtualThreads = virtualThreads;
    }

    public boolean isMetricsEnabled() {
        return metricsEnabled;
    }

    public void setMetricsEnabled(boolean metricsEnabled) {
        this.metricsEnabled = metricsEnabled;
    }

    public boolean isGroupMetricsEnabled() {
        return groupMetricsEnabled;
    }

    public void setGroupMetricsEnabled(boolean groupMetricsEnabled) {
        this.groupMetricsEnabled = groupMetricsEnabled;
    }

    public static class Redis {
        /**
         * Redis URI connection string (e.g., redis://localhost:6379 or rediss://...).
         */
        private String uri = "redis://localhost:6379";
        private String host;
        private int port = 6379;
        private String username;
        private String password;
        private int database = 0;
        private boolean ssl = false;
        private java.time.Duration timeout = java.time.Duration.ofSeconds(10);

        public String getUri() {
            if (host != null && !host.isBlank()) {
                String scheme = ssl ? "rediss://" : "redis://";
                String auth = "";
                if (password != null && !password.isBlank()) {
                    String encodedPass = java.net.URLEncoder.encode(password, java.nio.charset.StandardCharsets.UTF_8);
                    String encodedUser = (username != null && !username.isBlank())
                            ? java.net.URLEncoder.encode(username, java.nio.charset.StandardCharsets.UTF_8)
                            : "";
                    auth = encodedUser + ":" + encodedPass + "@";
                }
                String dbPath = database > 0 ? "/" + database : "";
                return scheme + auth + host + ":" + port + dbPath;
            }
            return uri;
        }

        public String getUsername() {
            return username;
        }

        public void setUsername(String username) {
            this.username = username;
        }

        public int getDatabase() {
            return database;
        }

        public void setDatabase(int database) {
            this.database = database;
        }

        public boolean isSsl() {
            return ssl;
        }

        public void setSsl(boolean ssl) {
            this.ssl = ssl;
        }

        public java.time.Duration getTimeout() {
            return timeout;
        }

        public void setTimeout(java.time.Duration timeout) {
            this.timeout = timeout;
        }

        public void setUri(String uri) {
            this.uri = uri;
        }

        public String getHost() {
            return host;
        }

        public void setHost(String host) {
            this.host = host;
        }

        public int getPort() {
            return port;
        }

        public void setPort(int port) {
            this.port = port;
        }

        public String getPassword() {
            return password;
        }

        public void setPassword(String password) {
            this.password = password;
        }
    }

    public static class DefaultJobOptions {
        private Boolean removeOnComplete;
        private Integer removeOnCompleteCount;
        private Long removeOnCompleteAgeSeconds;
        private Boolean removeOnFail;
        private Integer removeOnFailCount;
        private Long removeOnFailAgeSeconds;

        public Boolean getRemoveOnComplete() {
            return removeOnComplete;
        }

        public void setRemoveOnComplete(Boolean removeOnComplete) {
            this.removeOnComplete = removeOnComplete;
        }

        public Integer getRemoveOnCompleteCount() {
            return removeOnCompleteCount;
        }

        public void setRemoveOnCompleteCount(Integer removeOnCompleteCount) {
            this.removeOnCompleteCount = removeOnCompleteCount;
        }

        public Long getRemoveOnCompleteAgeSeconds() {
            return removeOnCompleteAgeSeconds;
        }

        public void setRemoveOnCompleteAgeSeconds(Long removeOnCompleteAgeSeconds) {
            this.removeOnCompleteAgeSeconds = removeOnCompleteAgeSeconds;
        }

        public Boolean getRemoveOnFail() {
            return removeOnFail;
        }

        public void setRemoveOnFail(Boolean removeOnFail) {
            this.removeOnFail = removeOnFail;
        }

        public Integer getRemoveOnFailCount() {
            return removeOnFailCount;
        }

        public void setRemoveOnFailCount(Integer removeOnFailCount) {
            this.removeOnFailCount = removeOnFailCount;
        }

        public Long getRemoveOnFailAgeSeconds() {
            return removeOnFailAgeSeconds;
        }

        public void setRemoveOnFailAgeSeconds(Long removeOnFailAgeSeconds) {
            this.removeOnFailAgeSeconds = removeOnFailAgeSeconds;
        }

        public io.oxmq.model.JobOptions toJobOptions() {
            if (removeOnComplete == null && removeOnCompleteCount == null && removeOnCompleteAgeSeconds == null
                    && removeOnFail == null && removeOnFailCount == null && removeOnFailAgeSeconds == null) {
                return null;
            }
            io.oxmq.model.JobOptions.Builder b = io.oxmq.model.JobOptions.builder();
            if (Boolean.TRUE.equals(removeOnComplete)) {
                b.removeOnComplete(true);
            } else if (removeOnCompleteCount != null || removeOnCompleteAgeSeconds != null) {
                int count = removeOnCompleteCount != null ? removeOnCompleteCount : -1;
                long age = removeOnCompleteAgeSeconds != null ? removeOnCompleteAgeSeconds : 0;
                b.removeOnComplete(io.oxmq.model.KeepJobs.of(count, java.time.Duration.ofSeconds(age)));
            }
            if (Boolean.TRUE.equals(removeOnFail)) {
                b.removeOnFail(true);
            } else if (removeOnFailCount != null || removeOnFailAgeSeconds != null) {
                int count = removeOnFailCount != null ? removeOnFailCount : -1;
                long age = removeOnFailAgeSeconds != null ? removeOnFailAgeSeconds : 0;
                b.removeOnFail(io.oxmq.model.KeepJobs.of(count, java.time.Duration.ofSeconds(age)));
            }
            return b.build();
        }
    }

    public Tracing getTracing() {
        return tracing;
    }

    public void setTracing(Tracing tracing) {
        this.tracing = tracing;
    }

    public Outbox getOutbox() {
        return outbox;
    }

    public void setOutbox(Outbox outbox) {
        this.outbox = outbox;
    }

    public static class Outbox {
        private boolean enabled = true;
        private int batchSize = 50;
        private long pollIntervalMs = 100;
        private java.time.Duration purgeRetention = java.time.Duration.ofDays(1);

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public int getBatchSize() {
            return batchSize;
        }

        public void setBatchSize(int batchSize) {
            this.batchSize = batchSize;
        }

        public long getPollIntervalMs() {
            return pollIntervalMs;
        }

        public void setPollIntervalMs(long pollIntervalMs) {
            this.pollIntervalMs = pollIntervalMs;
        }

        public java.time.Duration getPurgeRetention() {
            return purgeRetention;
        }

        public void setPurgeRetention(java.time.Duration purgeRetention) {
            this.purgeRetention = purgeRetention;
        }
    }

    public static class Tracing {
        /**
         * Whether automatic W3C traceparent extraction and SLF4J MDC binding is enabled.
         */
        private boolean enabled = true;

        /**
         * SLF4J MDC key name for trace ID. Defaults to "traceId".
         */
        private String traceIdKey = "traceId";

        /**
         * SLF4J MDC key name for span ID. Defaults to "spanId".
         */
        private String spanIdKey = "spanId";

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getTraceIdKey() {
            return traceIdKey;
        }

        public void setTraceIdKey(String traceIdKey) {
            this.traceIdKey = traceIdKey;
        }

        public String getSpanIdKey() {
            return spanIdKey;
        }

        public void setSpanIdKey(String spanIdKey) {
            this.spanIdKey = spanIdKey;
        }

        private boolean recordJobLog = false;

        public boolean isRecordJobLog() {
            return recordJobLog;
        }

        public void setRecordJobLog(boolean recordJobLog) {
            this.recordJobLog = recordJobLog;
        }
    }
}

package io.oxmq;

import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.StreamMessage;
import io.lettuce.core.XReadArgs;
import io.lettuce.core.XReadArgs.StreamOffset;
import io.lettuce.core.api.StatefulRedisConnection;
import io.oxmq.client.QueueKeys;
import io.oxmq.client.RedisConnectionManager;
import io.oxmq.serializer.JacksonJobSerializer;
import io.oxmq.serializer.JobSerializer;
import java.io.Closeable;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Event listener for real-time OxMQ queue lifecycle events backed by Redis Streams (with Pub/Sub compatibility).
 * Provides 100% parity with BullMQ's QueueEvents.
 */
public class QueueEvents implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(QueueEvents.class);

    private final String prefix;
    private final String queueName;
    private final String channelName;
    private final QueueKeys queueKeys;
    private final io.oxmq.lua.BullScripts bullScripts;
    private final RedisConnectionManager connectionManager;
    private final boolean ownsConnectionManager;
    private final JobSerializer serializer;
    private final Map<String, List<BiConsumer<String, Map<String, Object>>>> eventListeners = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, List<CompletableFuture<Object>>> pendingJobFutures = new ConcurrentHashMap<>();
    private final Object lifecycleLock = new Object();
    private volatile Thread streamThread;
    private volatile boolean running = false;
    private volatile String initialStreamId;

    public QueueEvents(String prefix, String queueName, RedisConnectionManager connectionManager, JobSerializer serializer) {
        this(prefix, queueName, connectionManager, serializer, false);
    }

    public QueueEvents(String prefix, String queueName, RedisConnectionManager connectionManager, JobSerializer serializer, boolean ownsConnectionManager) {
        this.queueName = Objects.requireNonNull(queueName, "queueName must not be null");
        this.prefix = QueueKeys.resolvePrefix(prefix);
        this.queueKeys = new QueueKeys(prefix, queueName);
        this.channelName = this.queueKeys.getKey("events");
        this.bullScripts = new io.oxmq.lua.BullScripts();
        this.connectionManager = Objects.requireNonNull(connectionManager, "connectionManager must not be null");
        this.serializer = serializer != null ? serializer : new JacksonJobSerializer();
        this.ownsConnectionManager = ownsConnectionManager;
    }

    public QueueEvents(String prefix, String queueName, String redisUri) {
        this(prefix, queueName, new RedisConnectionManager(redisUri), new JacksonJobSerializer(), true);
    }

    public QueueEvents(String prefix, String queueName, RedisClient redisClient) {
        this(prefix, queueName, new RedisConnectionManager(redisClient), new JacksonJobSerializer(), true);
    }

    public QueueEvents(String queueName, String redisUri) {
        this(null, queueName, redisUri);
    }

    public QueueEvents(String queueName, RedisClient redisClient) {
        this(null, queueName, redisClient);
    }

    public QueueEvents(String queueName, RedisConnectionManager connectionManager, JobSerializer serializer) {
        this(null, queueName, connectionManager, serializer, false);
    }

    public String getPrefix() {
        return prefix;
    }

    public String getQueueName() {
        return queueName;
    }

    public String getChannelName() {
        return channelName;
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Starts listening to Redis Streams queue events.
     */
    public QueueEvents start() {
        synchronized (lifecycleLock) {
            if (!running) {
                // Capture current stream tail before starting polling thread so callers calling
                // waitUntilFinishedAsync() right after start() never miss fast completion events.
                if (initialStreamId == null) {
                    initialStreamId = captureLatestStreamId();
                }
                this.running = true;
                this.streamThread = new Thread(this::streamPollingLoop, "oxmq-queue-events-" + channelName);
                this.streamThread.setDaemon(true);
                this.streamThread.start();
                log.info("QueueEvents started listening on Redis stream: {}", channelName);
            }
        }
        return this;
    }

    private String captureLatestStreamId() {
        try {
            List<StreamMessage<String, String>> latest = connectionManager.getCommandConnection().sync()
                    .xrevrange(channelName, io.lettuce.core.Range.unbounded(), io.lettuce.core.Limit.from(1));
            if (latest != null && !latest.isEmpty()) {
                return latest.get(0).getId();
            }
            return "0-0";
        } catch (Exception e) {
            log.debug("Failed to capture initial stream id for {}, defaulting to '$': {}", channelName, e.getMessage());
            return "$";
        }
    }

    private void streamPollingLoop() {
        String lastId = initialStreamId != null ? initialStreamId : "$";
        StatefulRedisConnection<String, String> conn = null;
        try {
            XReadArgs xreadArgs = XReadArgs.Builder.block(Duration.ofSeconds(2)).count(100);
            while (running && !Thread.currentThread().isInterrupted()) {
                try {
                    if (conn == null || !conn.isOpen()) {
                        conn = connectionManager.createDedicatedConnection();
                    }
                    List<StreamMessage<String, String>> messages = conn.sync().xread(
                            xreadArgs,
                            StreamOffset.from(channelName, lastId)
                    );
                    if (messages != null && !messages.isEmpty()) {
                        for (StreamMessage<String, String> message : messages) {
                            lastId = message.getId();
                            handleStreamPayload(message.getBody());
                        }
                    }
                } catch (Exception e) {
                    if (!running || Thread.currentThread().isInterrupted()) {
                        break;
                    }
                    log.debug("QueueEvents read error on {} (will retry): {}", channelName, e.getMessage());
                    if (conn != null) {
                        try {
                            conn.close();
                        } catch (Exception ignored) {}
                        conn = null;
                    }
                    try {
                        Thread.sleep(100);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
        } catch (Exception e) {
            if (running) {
                log.warn("QueueEvents stream loop error on {}", channelName, e);
            }
        } finally {
            if (conn != null) {
                try {
                    conn.close();
                } catch (Exception ignored) {}
            }
        }
    }

    private void handleStreamPayload(Map<String, String> body) {
        if (body == null || body.isEmpty()) {
            return;
        }
        String event = body.get("event");
        String jobId = body.get("jobId");
        if (event != null) {
            // Direct O(1) resolution for waiting futures
            if (jobId != null && ("completed".equals(event) || "failed".equals(event))) {
                List<CompletableFuture<Object>> futures = pendingJobFutures.remove(jobId);
                if (futures != null && !futures.isEmpty()) {
                    if ("completed".equals(event)) {
                        Object retVal = body.get("returnvalue");
                        for (CompletableFuture<Object> f : futures) {
                            f.complete(retVal);
                        }
                    } else {
                        String reason = body.get("failedReason");
                        RuntimeException ex = new RuntimeException(reason != null ? reason : "Job " + jobId + " failed");
                        for (CompletableFuture<Object> f : futures) {
                            f.completeExceptionally(ex);
                        }
                    }
                }
            }

            List<BiConsumer<String, Map<String, Object>>> listeners = eventListeners.get(event);
            if (listeners != null && !listeners.isEmpty()) {
                Map<String, Object> payload = new HashMap<>(body);
                for (var listener : listeners) {
                    try {
                        listener.accept(jobId, payload);
                    } catch (Exception e) {
                        log.error("Error executing QueueEvents stream listener for event '{}'", event, e);
                    }
                }
            }
        }
    }

    /**
     * Registers a generic event listener for the specified event name.
     */
    public QueueEvents on(String eventName, BiConsumer<String, Map<String, Object>> listener) {
        eventListeners.computeIfAbsent(eventName, k -> new CopyOnWriteArrayList<>()).add(listener);
        return this;
    }

    /**
     * Unregisters an event listener.
     */
    public QueueEvents off(String eventName, BiConsumer<String, Map<String, Object>> listener) {
        List<BiConsumer<String, Map<String, Object>>> listeners = eventListeners.get(eventName);
        if (listeners != null) {
            listeners.remove(listener);
        }
        return this;
    }

    /**
     * Unregisters an event listener (alias for off).
     */
    public QueueEvents removeListener(String eventName, BiConsumer<String, Map<String, Object>> listener) {
        return off(eventName, listener);
    }

    /**
     * Waits until the specified job completes or fails, returning its result or throwing on failure.
     */
    public Object waitUntilFinished(String jobId, Duration timeout) throws ExecutionException, InterruptedException, TimeoutException {
        CompletableFuture<Object> future = waitUntilFinishedAsync(jobId);
        try {
            return future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException | InterruptedException | ExecutionException e) {
            future.cancel(true);
            throw e;
        }
    }

    /**
     * Asynchronously waits until the specified job completes or fails with a timeout.
     */
    public CompletableFuture<Object> waitUntilFinishedAsync(String jobId, Duration timeout) {
        CompletableFuture<Object> future = waitUntilFinishedAsync(jobId);
        if (timeout != null && !timeout.isNegative() && !timeout.isZero()) {
            future.orTimeout(timeout.toMillis(), TimeUnit.MILLISECONDS);
        }
        return future;
    }

    /**
     * Asynchronously waits until the specified job completes or fails.
     */
    public CompletableFuture<Object> waitUntilFinishedAsync(String jobId) {
        if (!running) {
            // Capture tail before starting so any event emitted between isFinished and XREAD is seen
            initialStreamId = captureLatestStreamId();
            start();
        }
        CompletableFuture<Object> future = new CompletableFuture<>();
        pendingJobFutures.computeIfAbsent(jobId, k -> new CopyOnWriteArrayList<>()).add(future);

        future.whenComplete((res, err) -> pendingJobFutures.computeIfPresent(jobId, (k, list) -> {
            list.remove(future);
            return list.isEmpty() ? null : list;
        }));

        // Fast-path: Check if the job has already finished in Redis (BullMQ parity)
        try {
            List<Object> finishedCheck = bullScripts.isFinished(
                    connectionManager.getBinaryConnection(), queueKeys, jobId, true);
            if (finishedCheck != null && !finishedCheck.isEmpty()) {
                int status = ((Number) finishedCheck.get(0)).intValue();
                if (status == 1) {
                    Object val = finishedCheck.size() > 1 ? finishedCheck.get(1) : null;
                    if (val instanceof byte[] b) {
                        future.complete(new String(b, java.nio.charset.StandardCharsets.UTF_8));
                    } else {
                        future.complete(val);
                    }
                } else if (status == 2) {
                    Object err = finishedCheck.size() > 1 ? finishedCheck.get(1) : "Job failed";
                    String reason = err instanceof byte[] b ? new String(b, java.nio.charset.StandardCharsets.UTF_8) : String.valueOf(err);
                    future.completeExceptionally(new RuntimeException(reason));
                }
            }
        } catch (Exception e) {
            log.trace("Initial isFinished check failed on queue {}, relying on stream listener: {}", queueName, e.getMessage());
        }

        return future;
    }

    /**
     * Triggers when a job transitions to WAITING state.
     */
    public QueueEvents onWaiting(Consumer<String> jobIdConsumer) {
        return on("waiting", (jobId, payload) -> jobIdConsumer.accept(jobId));
    }

    /**
     * Triggers when a job successfully completes.
     */
    public QueueEvents onCompleted(BiConsumer<String, Object> consumer) {
        return on("completed", (jobId, payload) -> consumer.accept(jobId, payload.get("returnvalue")));
    }

    /**
     * Triggers when a job fails permanently.
     */
    public QueueEvents onFailed(BiConsumer<String, String> consumer) {
        return on("failed", (jobId, payload) -> consumer.accept(jobId, (String) payload.get("failedReason")));
    }

    /**
     * Triggers when a job emits a real-time progress update.
     */
    public QueueEvents onProgress(BiConsumer<String, Object> consumer) {
        return on("progress", (jobId, payload) -> consumer.accept(jobId, payload.get("data")));
    }

    /**
     * Triggers when a failed job is scheduled for retry.
     */
    public QueueEvents onRetried(Consumer<String> jobIdConsumer) {
        return on("retried", (jobId, payload) -> jobIdConsumer.accept(jobId));
    }

    /**
     * Triggers when the queue is paused.
     */
    public QueueEvents onPaused(Runnable action) {
        return on("paused", (jobId, payload) -> action.run());
    }

    /**
     * Triggers when the queue is resumed.
     */
    public QueueEvents onResumed(Runnable action) {
        return on("resumed", (jobId, payload) -> action.run());
    }

    public boolean isRunning() {
        return running;
    }

    @Override
    public void close() {
        Thread threadToJoin;
        synchronized (lifecycleLock) {
            if (running) {
                running = false;
                threadToJoin = streamThread;
                streamThread = null;
                if (threadToJoin != null) {
                    threadToJoin.interrupt();
                }
            } else {
                threadToJoin = null;
            }
        }
        if (threadToJoin != null && threadToJoin != Thread.currentThread()) {
            try {
                threadToJoin.join(2000);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
        }
        // Fail any pending waiters so callers never hang indefinitely after close()
        pendingJobFutures.forEach((id, futures) -> {
            for (CompletableFuture<Object> f : futures) {
                f.cancel(true);
            }
        });
        pendingJobFutures.clear();
        eventListeners.clear();
        if (ownsConnectionManager && connectionManager != null) {
            connectionManager.close();
        }
        log.info("QueueEvents stopped for queue: {}", queueName);
    }

    public static class Builder {
        private String prefix;
        private String queueName;
        private RedisConnectionManager connectionManager;
        private RedisClient redisClient;
        private String redisUri;
        private JobSerializer serializer;

        public Builder prefix(String prefix) {
            this.prefix = prefix;
            return this;
        }

        public Builder queueName(String queueName) {
            this.queueName = queueName;
            return this;
        }

        public Builder redisUri(String redisUri) {
            this.redisUri = redisUri;
            return this;
        }

        public Builder redisClient(RedisClient redisClient) {
            this.redisClient = redisClient;
            return this;
        }

        public Builder connectionManager(RedisConnectionManager connectionManager) {
            this.connectionManager = connectionManager;
            return this;
        }

        public Builder serializer(JobSerializer serializer) {
            this.serializer = serializer;
            return this;
        }

        public QueueEvents build() {
            boolean owns = false;
            if (connectionManager == null) {
                owns = true;
                if (redisClient != null) {
                    connectionManager = new RedisConnectionManager(redisClient);
                } else if (redisUri != null) {
                    connectionManager = new RedisConnectionManager(redisUri);
                } else {
                    connectionManager = new RedisConnectionManager("redis://localhost:6379");
                }
            }
            return new QueueEvents(prefix, queueName, connectionManager, serializer, owns);
        }
    }
}

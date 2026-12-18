package io.oxmq;

import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import io.oxmq.client.QueueKeys;
import io.oxmq.client.RedisConnectionManager;
import io.oxmq.concurrent.DispatcherExecutorFactory;
import io.oxmq.lua.BullScripts;
import io.oxmq.lua.ExtensionScripts;
import io.oxmq.lua.LuaScriptManager;
import io.oxmq.metrics.OxmqMetrics;
import io.oxmq.model.BackoffStrategy;
import io.oxmq.model.Job;
import io.oxmq.model.JobOptions;
import io.oxmq.serializer.JacksonJobSerializer;
import io.oxmq.serializer.JobSerializer;
import io.oxmq.watchdog.LockExtender;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * High-throughput batch worker engine for consuming chunks of jobs atomically.
 * Uses BullMQ moveToActive and moveToFinished scripts.
 *
 * @param <T> Payload data type
 */
public class OxmqBatchWorker<T> implements Worker<T> {

    private static final Logger log = LoggerFactory.getLogger(OxmqBatchWorker.class);

    private final String queueName;
    private final String prefix;
    private final QueueKeys queueKeys;
    private final String workerId;
    private final BatchJobProcessor<T, ?> processor;
    private final Class<T> payloadClass;
    private final int batchSize;
    private final int minBatchSize;
    private final long batchTimeoutMs;
    private final boolean groupAffinity;
    private final int groupConcurrency;
    private final int concurrency;
    private final long maxBatchBytes;
    private final boolean useVirtualThreads;
    private final long lockDurationMs;
    private final long drainTimeoutMs;
    private final long pollIntervalMs;
    private final int maxStalledCount;

    private final RedisConnectionManager connectionManager;
    private final boolean ownsConnectionManager;
    private final LuaScriptManager scriptManager;
    private final BullScripts bullScripts;
    private final ExtensionScripts extensionScripts;
    private final JobSerializer serializer;
    private final OxmqMetrics metrics;
    private final List<io.oxmq.interceptor.JobInterceptor> interceptors;

    private final Semaphore concurrencySemaphore;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicBoolean paused = new AtomicBoolean(false);

    private final ExecutorService customExecutor;
    private ExecutorService dispatcherExecutor;
    private Thread pollerThread;
    private LockExtender lockExtender;
    private io.oxmq.watchdog.StalledJobSentinel stalledJobSentinel;
    private io.lettuce.core.pubsub.RedisPubSubListener<String, String> controlListener;
    private final io.oxmq.model.JobContext batchWorkerJobContext;

    private record ActiveBatchExecution<T>(List<Job<T>> jobs, Thread thread) {}
    private final java.util.concurrent.ConcurrentMap<String, ActiveBatchExecution<T>> activeJobExecutions = new java.util.concurrent.ConcurrentHashMap<>();
    private final java.util.Set<ActiveBatchExecution<T>> activeBatches = java.util.concurrent.ConcurrentHashMap.newKeySet();

    private final List<Consumer<List<Job<T>>>> batchActiveListeners = new CopyOnWriteArrayList<>();
    private final List<BiConsumer<List<Job<T>>, Object>> batchCompletedListeners = new CopyOnWriteArrayList<>();
    private final List<BiConsumer<List<Job<T>>, Throwable>> batchFailedListeners = new CopyOnWriteArrayList<>();
    private final List<BiConsumer<Job<T>, Object>> jobCompletedListeners = new CopyOnWriteArrayList<>();
    private final List<BiConsumer<Job<T>, Throwable>> jobFailedListeners = new CopyOnWriteArrayList<>();
    private final List<Consumer<Job<T>>> activeListeners = new CopyOnWriteArrayList<>();
    private final List<BiConsumer<Job<T>, Object>> progressListeners = new CopyOnWriteArrayList<>();
    private final List<Runnable> drainedListeners = new CopyOnWriteArrayList<>();
    private final List<Runnable> pausedListeners = new CopyOnWriteArrayList<>();
    private final List<Runnable> resumedListeners = new CopyOnWriteArrayList<>();
    private final List<Consumer<Throwable>> errorListeners = new CopyOnWriteArrayList<>();

    public OxmqBatchWorker<T> onBatchActive(Consumer<List<Job<T>>> listener) {
        batchActiveListeners.add(listener);
        return this;
    }

    public OxmqBatchWorker<T> onBatchCompleted(BiConsumer<List<Job<T>>, Object> listener) {
        batchCompletedListeners.add(listener);
        return this;
    }

    public OxmqBatchWorker<T> onBatchFailed(BiConsumer<List<Job<T>>, Throwable> listener) {
        batchFailedListeners.add(listener);
        return this;
    }

    public OxmqBatchWorker<T> onJobCompleted(BiConsumer<Job<T>, Object> listener) {
        jobCompletedListeners.add(listener);
        return this;
    }

    public OxmqBatchWorker<T> onJobFailed(BiConsumer<Job<T>, Throwable> listener) {
        jobFailedListeners.add(listener);
        return this;
    }

    @Override
    public OxmqBatchWorker<T> onActive(Consumer<Job<T>> listener) {
        activeListeners.add(listener);
        return this;
    }

    @Override
    public OxmqBatchWorker<T> onCompleted(BiConsumer<Job<T>, Object> listener) {
        jobCompletedListeners.add(listener);
        return this;
    }

    @Override
    public OxmqBatchWorker<T> onFailed(BiConsumer<Job<T>, Throwable> listener) {
        jobFailedListeners.add(listener);
        return this;
    }

    @Override
    public OxmqBatchWorker<T> onProgress(BiConsumer<Job<T>, Object> listener) {
        progressListeners.add(listener);
        return this;
    }

    @Override
    public OxmqBatchWorker<T> onDrained(Runnable listener) {
        drainedListeners.add(listener);
        return this;
    }

    @Override
    public OxmqBatchWorker<T> onPaused(Runnable listener) {
        pausedListeners.add(listener);
        return this;
    }

    @Override
    public OxmqBatchWorker<T> onResumed(Runnable listener) {
        resumedListeners.add(listener);
        return this;
    }

    @Override
    public OxmqBatchWorker<T> onError(Consumer<Throwable> listener) {
        errorListeners.add(listener);
        return this;
    }

    private OxmqBatchWorker(Builder<T> builder) {
        this.queueName = Objects.requireNonNull(builder.queueName, "queueName must not be null");
        this.queueKeys = new QueueKeys(builder.prefix, queueName);
        this.prefix = this.queueKeys.getQualifiedName();
        this.workerId = (builder.workerId != null && !builder.workerId.isBlank())
                ? builder.workerId
                : "batch-worker:" + UUID.randomUUID();
        this.processor = Objects.requireNonNull(builder.processor, "processor must not be null");
        this.payloadClass = builder.payloadClass;
        this.batchSize = Math.max(1, builder.batchSize);
        this.minBatchSize = Math.max(1, builder.minBatchSize);
        this.batchTimeoutMs = Math.max(0, builder.batchTimeoutMs);
        this.concurrency = Math.max(1, builder.concurrency);
        this.concurrencySemaphore = new Semaphore(this.concurrency);
        this.maxBatchBytes = builder.maxBatchBytes;
        this.useVirtualThreads = builder.useVirtualThreads;
        this.customExecutor = builder.customExecutor;
        this.lockDurationMs = builder.lockDurationMs;
        this.drainTimeoutMs = builder.drainTimeoutMs;
        this.pollIntervalMs = builder.pollIntervalMs;
        this.maxStalledCount = Math.max(0, builder.maxStalledCount);
        this.ownsConnectionManager = builder.ownsConnectionManager;

        this.connectionManager = Objects.requireNonNull(builder.connectionManager, "connectionManager must not be null");
        this.scriptManager = builder.scriptManager != null ? builder.scriptManager : new LuaScriptManager();
        this.bullScripts = new BullScripts(this.scriptManager);
        this.extensionScripts = new ExtensionScripts(this.scriptManager);
        this.groupAffinity = builder.groupAffinity;
        this.groupConcurrency = Math.max(0, builder.groupConcurrency);
        this.serializer = builder.serializer != null ? builder.serializer : new JacksonJobSerializer();
        this.metrics = builder.metrics != null ? builder.metrics : new OxmqMetrics();
        this.interceptors = builder.interceptors != null ? new CopyOnWriteArrayList<>(builder.interceptors) : new CopyOnWriteArrayList<>();

        this.batchWorkerJobContext = new io.oxmq.model.JobContext() {
            @Override
            public void updateProgress(String jobId, int percentage, Object payload) {
                try {
                    bullScripts.updateProgress(connectionManager.getBinaryConnection(), queueKeys, jobId, String.valueOf(percentage));
                    ActiveBatchExecution<T> exec = activeJobExecutions.get(jobId);
                    if (exec != null) {
                        for (Job<T> j : exec.jobs()) {
                            if (jobId.equals(j.getId())) {
                                emitProgress(j, payload != null ? payload : percentage);
                                break;
                            }
                        }
                    }
                } catch (Exception e) {
                    log.warn("Failed to update progress for job {}", jobId, e);
                }
            }

            @Override
            public void addLog(String jobId, String msg) {
                try {
                    bullScripts.addLog(connectionManager.getBinaryConnection(), queueKeys, jobId, msg, 0);
                } catch (Exception e) {
                    log.warn("Failed to append log for job {}", jobId, e);
                }
            }

            @Override
            public void saveCheckpoint(String jobId, String step, Object state) {
                try {
                    String json = serializer.serialize(state);
                    RedisCommands<String, String> sync = connectionManager.getCommandConnection().sync();
                    String jobKey = queueKeys.toJobKey(jobId);
                    if (step != null && !step.isBlank()) {
                        sync.hset(jobKey, Map.of("checkpoint", json, "checkpoint_step", step));
                    } else {
                        sync.hset(jobKey, "checkpoint", json);
                    }
                } catch (Exception e) {
                    log.warn("Failed to persist checkpoint for job {} in batch worker {}: {}", jobId, queueName, e.getMessage());
                }
            }

            @Override
            public Map<String, Object> getChildrenValues(String jobId) {
                try {
                    RedisCommands<String, String> sync = connectionManager.getCommandConnection().sync();
                    String jobKey = queueKeys.toJobKey(jobId);
                    Map<String, String> childValsRaw = sync.hgetall(jobKey + ":processed");
                    if (childValsRaw == null || childValsRaw.isEmpty()) {
                        childValsRaw = sync.hgetall(jobKey + ":childrenValues");
                    }
                    if (childValsRaw != null && !childValsRaw.isEmpty()) {
                        Map<String, Object> childVals = new HashMap<>(childValsRaw.size());
                        for (Map.Entry<String, String> entry : childValsRaw.entrySet()) {
                            try {
                                childVals.put(entry.getKey(), serializer.deserialize(entry.getValue(), Object.class));
                            } catch (Exception ex) {
                                childVals.put(entry.getKey(), entry.getValue());
                            }
                        }
                        return childVals;
                    }
                } catch (Exception e) {
                    log.debug("No childrenValues or failed to fetch childrenValues for job {}", jobId, e);
                }
                return null;
            }

            @Override
            public void spawnChildren(String jobId, List<? extends io.oxmq.model.FlowJob<?>> children) {
                if (children == null || children.isEmpty()) {
                    return;
                }
                try {
                    StatefulRedisConnection<String, byte[]> binConn = connectionManager.getBinaryConnection();
                    String parentKey = queueKeys.toJobKey(jobId);

                    for (io.oxmq.model.FlowJob<?> child : children) {
                        JobOptions childOpts = child.getOpts() != null ? child.getOpts() : new JobOptions();
                        Map<String, Object> childOptsMap = new HashMap<>(childOpts.toMap());
                        childOptsMap.put("parentKey", parentKey);

                        Map<String, Object> childParentObj = new HashMap<>();
                        childParentObj.put("id", jobId);
                        childParentObj.put("queueKey", queueKeys.getQualifiedName());
                        if (childOpts.isFailParentOnFailure()) childParentObj.put("fpof", true);
                        if (childOpts.isContinueParentOnFailure()) childParentObj.put("cpof", true);
                        if (childOpts.isIgnoreDependencyOnFailure()) childParentObj.put("idof", true);
                        if (childOpts.isRemoveDependencyOnFailure()) childParentObj.put("rdof", true);
                        childOptsMap.put("parent", childParentObj);

                        String childQueueName = child.getQueueName() != null ? child.getQueueName() : queueName;
                        String childPrefix = child.getPrefix() != null && !child.getPrefix().isBlank()
                                ? child.getPrefix()
                                : queueKeys.getPrefix();
                        io.oxmq.client.QueueKeys childKeys = (childQueueName.equals(queueName) && childPrefix.equals(queueKeys.getPrefix()))
                                ? queueKeys
                                : new io.oxmq.client.QueueKeys(childPrefix, childQueueName);
                        String childData = serializer.serialize(child.getData());
                        long nowTs = System.currentTimeMillis();
                        String customJobId = childOpts.getJobId() != null ? childOpts.getJobId() : "";

                        if (childOpts.getDelayMs() > 0) {
                            bullScripts.addDelayedJob(binConn, childKeys, customJobId, child.getName(), childData, childOptsMap, nowTs, childOpts.getDelayMs());
                        } else if (childOpts.getPriority() > 0) {
                            bullScripts.addPrioritizedJob(binConn, childKeys, customJobId, child.getName(), childData, childOptsMap, nowTs, childOpts.getPriority());
                        } else {
                            bullScripts.addStandardJob(binConn, childKeys, customJobId, child.getName(), childData, childOptsMap, nowTs);
                        }
                    }

                    int moveRes = bullScripts.moveToWaitingChildren(binConn, queueKeys, jobId, workerId, "", System.currentTimeMillis());
                    log.debug("Batch worker moved parent job {} to waiting-children: result code {}", jobId, moveRes);
                    if (moveRes < 0) {
                        throw new IllegalStateException("moveToWaitingChildren failed for job " + jobId + " with code " + moveRes);
                    }
                    if (moveRes == 1) {
                        bullScripts.moveJobFromActiveToWait(binConn, queueKeys, jobId, workerId);
                        log.debug("All child dependencies already completed; moved parent job {} back to wait", jobId);
                    }
                } catch (Exception e) {
                    throw new RuntimeException("Failed to spawn child jobs for job " + jobId, e);
                }
                throw new io.oxmq.exception.WaitingChildrenException();
            }

            @Override
            public Map<String, String> getIgnoredChildrenFailures(String jobId) {
                try {
                    RedisCommands<String, String> sync = connectionManager.getCommandConnection().sync();
                    String jobKey = queueKeys.toJobKey(jobId);
                    Map<String, String> failures = sync.hgetall(jobKey + ":failed");
                    return failures != null ? failures : Map.of();
                } catch (Exception e) {
                    return Map.of();
                }
            }
        };
    }

    public static <T> Builder<T> builder() {
        return new Builder<>();
    }

    private final Object lifecycleLock = new Object();

    @Override
    public void start() {
        boolean shouldSubscribe = false;
        synchronized (lifecycleLock) {
            if (running.compareAndSet(false, true)) {
                log.info("Starting OxMQ Batch Worker [{}] for queue '{}' with batchSize {} (Virtual Threads: {})",
                        workerId, queueName, batchSize, useVirtualThreads);

                if (this.dispatcherExecutor == null) {
                    if (this.customExecutor != null) {
                        this.dispatcherExecutor = this.customExecutor;
                    } else {
                        this.dispatcherExecutor = DispatcherExecutorFactory.createExecutor(useVirtualThreads, "oxmq-batch-worker-" + queueName);
                    }
                }

                this.lockExtender = new LockExtender(connectionManager.getBinaryConnection(), bullScripts,
                        queueKeys, workerId, lockDurationMs);

                this.stalledJobSentinel = new io.oxmq.watchdog.StalledJobSentinel(connectionManager.getBinaryConnection(),
                        bullScripts, queueKeys, metrics, lockDurationMs, maxStalledCount);

                this.pollerThread = new Thread(this::pollLoop, "oxmq-batch-poller-" + queueName);
                this.pollerThread.setDaemon(true);
                this.pollerThread.start();
                shouldSubscribe = true;
            }
        }
        if (shouldSubscribe) {
            startControlListener();
        }
    }

    private void startControlListener() {
        try {
            String controlChannel = queueKeys.toKey("control");
            this.controlListener = new io.lettuce.core.pubsub.RedisPubSubAdapter<>() {
                @Override
                public void message(String channel, String message) {
                    if (channel != null && channel.equals(controlChannel) && message != null) {
                        String[] decoded = OxmqWorker.decodeCancelMessage(message);
                        if (decoded != null) {
                            String targetJobId = decoded[0];
                            String cancelReason = decoded[1];
                            if (isJobActive(targetJobId)) {
                                log.info("Received cluster-wide CANCEL for active batch job [id: {}] on queue {}: {}",
                                        targetJobId, queueName, cancelReason);
                                cancelJob(targetJobId, cancelReason);
                            }
                        }
                    }
                }
            };
            connectionManager.subscribeChannel(controlChannel, this.controlListener);
            log.debug("OxMQ Batch Worker [{}] subscribed to control channel {}", workerId, controlChannel);
        } catch (Exception e) {
            log.warn("Failed to subscribe to control channel for batch queue {}: {}", queueName, e.getMessage());
        }
    }

    private void pollLoop() {
        StatefulRedisConnection<String, byte[]> pollerConn = connectionManager.createDedicatedBinaryConnection();
        try {
            try {
                String clientName = queueKeys.getPrefix() + ":" + queueName + ":w:" + workerId;
                pollerConn.sync().clientSetname(clientName);
            } catch (Exception e) {
                log.debug("Could not set Redis client name on batch worker {}: {}", workerId, e.getMessage());
            }
            while (running.get()) {
            try {
                if (paused.get()) {
                    TimeUnit.MILLISECONDS.sleep(pollIntervalMs);
                    continue;
                }

                boolean acquired = concurrencySemaphore.tryAcquire(pollIntervalMs, TimeUnit.MILLISECONDS);
                if (!acquired) {
                    continue;
                }

                boolean submitted = false;
                List<Job<T>> jobs = new ArrayList<>();
                try {
                    long currentBatchBytes = 0;
                    long pollStartTime = System.currentTimeMillis();

                    long nextDelayHintMs = 0L;
                    if (maxBatchBytes <= 0) {
                        if (groupAffinity) {
                            long now = System.currentTimeMillis();
                            List<Object> groupBatch = extensionScripts.moveToActiveBatchGroup(pollerConn, queueKeys, workerId,
                                    lockDurationMs, batchSize, groupConcurrency, now);
                            if (groupBatch != null && groupBatch.size() >= 3 && groupBatch.get(0) instanceof Number n0 && n0.longValue() == 0L
                                    && groupBatch.get(2) instanceof Number hint) {
                                nextDelayHintMs = hint.longValue();
                            } else if (groupBatch != null && !groupBatch.isEmpty()) {
                                for (Object item : groupBatch) {
                                    if (item instanceof List<?> tuple && tuple.size() >= 2) {
                                        String jobId = toUtf8String(tuple.get(1));
                                        if (jobId != null && !jobId.isEmpty() && !"0".equals(jobId)) {
                                            List<?> hashFlat = tuple.get(0) instanceof List<?> list ? list : List.of();
                                            Job<T> job = buildJobFromFlatList(jobId, hashFlat);
                                            jobs.add(job);
                                            lockExtender.registerJob(jobId);
                                        }
                                    }
                                }
                            }
                        } else {
                            long now = System.currentTimeMillis();
                            List<Object> batchResult = extensionScripts.moveToActiveBatch(pollerConn, queueKeys, workerId,
                                    lockDurationMs, batchSize - jobs.size(), now);
                            if (batchResult != null && !batchResult.isEmpty()) {
                                for (Object item : batchResult) {
                                    if (item instanceof List<?> tuple && tuple.size() >= 2) {
                                        String jobId = toUtf8String(tuple.get(1));
                                        if (jobId != null && !jobId.isEmpty() && !"0".equals(jobId)) {
                                            List<?> hashFlat = tuple.get(0) instanceof List<?> list ? list : List.of();
                                            Job<T> job = buildJobFromFlatList(jobId, hashFlat);
                                            jobs.add(job);
                                            lockExtender.registerJob(jobId);
                                        }
                                    }
                                }
                            }
                            if (jobs.isEmpty()) {
                                List<Object> groupBatch = extensionScripts.moveToActiveBatchGroup(pollerConn, queueKeys, workerId,
                                        lockDurationMs, batchSize, groupConcurrency, now);
                                if (groupBatch != null && groupBatch.size() >= 3 && groupBatch.get(0) instanceof Number n0 && n0.longValue() == 0L
                                        && groupBatch.get(2) instanceof Number hint) {
                                    nextDelayHintMs = hint.longValue();
                                } else if (groupBatch != null && !groupBatch.isEmpty()) {
                                    for (Object item : groupBatch) {
                                        if (item instanceof List<?> tuple && tuple.size() >= 2) {
                                            String jobId = toUtf8String(tuple.get(1));
                                            if (jobId != null && !jobId.isEmpty() && !"0".equals(jobId)) {
                                                List<?> hashFlat = tuple.get(0) instanceof List<?> list ? list : List.of();
                                                Job<T> job = buildJobFromFlatList(jobId, hashFlat);
                                                jobs.add(job);
                                                lockExtender.registerJob(jobId);
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }

                    // Strict groupAffinity: never mix non-group or cross-group jobs when filling batch
                    while (!groupAffinity && jobs.size() < batchSize) {
                        long now = System.currentTimeMillis();
                        List<Object> rawResult = bullScripts.moveToActive(pollerConn, queueKeys, workerId,
                                (int) lockDurationMs, null, workerId, now);

                        if (OxmqWorker.isEmptyJobResult(rawResult)) {
                            List<Object> groupResult = extensionScripts.moveToActiveGroup(pollerConn, queueKeys, workerId,
                                    lockDurationMs, groupConcurrency, now);
                            if (!OxmqWorker.isEmptyJobResult(groupResult)) {
                                rawResult = groupResult;
                            }
                        }

                        if (rawResult == null || rawResult.size() < 2 || rawResult.get(1) == null) {
                            if (jobs.size() >= minBatchSize || batchTimeoutMs <= 0 || jobs.isEmpty()) {
                                break;
                            }
                            long elapsed = System.currentTimeMillis() - pollStartTime;
                            if (elapsed >= batchTimeoutMs) {
                                break;
                            }
                            long waitTime = Math.min(pollIntervalMs, batchTimeoutMs - elapsed);
                            if (waitTime > 0) {
                                TimeUnit.MILLISECONDS.sleep(waitTime);
                            }
                            continue;
                        }

                        String jobId = toUtf8String(rawResult.get(1));
                        if (jobId == null || jobId.isEmpty() || "0".equals(jobId)) {
                            long expireTime = rawResult.size() > 2 && rawResult.get(2) instanceof Number n ? n.longValue() : 0L;
                            long nextDelayTs = rawResult.size() > 3 && rawResult.get(3) instanceof Number n ? n.longValue() : 0L;
                            if (nextDelayTs > now) {
                                long diff = nextDelayTs - now;
                                nextDelayHintMs = nextDelayHintMs > 0 ? Math.min(nextDelayHintMs, diff) : diff;
                            } else if (expireTime > 0) {
                                nextDelayHintMs = nextDelayHintMs > 0 ? Math.min(nextDelayHintMs, expireTime) : expireTime;
                            }
                            if (jobs.size() >= minBatchSize || batchTimeoutMs <= 0 || jobs.isEmpty()) {
                                break;
                            }
                            long elapsed = System.currentTimeMillis() - pollStartTime;
                            if (elapsed >= batchTimeoutMs) {
                                break;
                            }
                            long waitTime = Math.min(pollIntervalMs, batchTimeoutMs - elapsed);
                            if (waitTime > 0) {
                                TimeUnit.MILLISECONDS.sleep(waitTime);
                            }
                            continue;
                        }

                        @SuppressWarnings("unchecked")
                        List<?> hashFlat = rawResult.get(0) instanceof List<?> list ? list : List.of();
                        Job<T> job = buildJobFromFlatList(jobId, hashFlat);
                        jobs.add(job);
                        lockExtender.registerJob(jobId);

                        if (maxBatchBytes > 0) {
                            int bytesLen = 0;
                            if (job.getData() != null) {
                                try {
                                    bytesLen = serializer.serialize(job.getData()).getBytes(StandardCharsets.UTF_8).length;
                                } catch (Exception ex) {
                                    bytesLen = job.getData().toString().getBytes(StandardCharsets.UTF_8).length;
                                }
                            }
                            currentBatchBytes += bytesLen;
                            if (currentBatchBytes >= maxBatchBytes && !jobs.isEmpty()) {
                                log.debug("Batch byte budget exceeded ({} >= {} bytes), dispatching {} jobs early",
                                        currentBatchBytes, maxBatchBytes, jobs.size());
                                break;
                            }
                        }
                    }

                    if (jobs.isEmpty()) {
                        emitDrained();
                        if (nextDelayHintMs > 0) {
                            TimeUnit.MILLISECONDS.sleep(Math.max(1L, Math.min(nextDelayHintMs, 1000L)));
                        } else {
                            waitForMarkerOrSleep(pollerConn);
                        }
                        continue;
                    }

                    for (Job<T> job : jobs) {
                        if (job.getRepeatJobKey() != null) {
                            rescheduleJobScheduler(job.getRepeatJobKey(), job);
                        }
                    }

                    dispatcherExecutor.submit(() -> executeBatch(jobs));
                    submitted = true;
                } finally {
                    if (!submitted) {
                        concurrencySemaphore.release();
                        for (Job<T> job : jobs) {
                            lockExtender.unregisterJob(job.getId());
                            try {
                                bullScripts.moveJobFromActiveToWait(pollerConn, queueKeys, job.getId(), workerId);
                            } catch (Exception ignored) {}
                        }
                    }
                }

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                if (!running.get() || Thread.currentThread().isInterrupted() || e instanceof io.lettuce.core.RedisCommandInterruptedException) {
                    Thread.currentThread().interrupt();
                    break;
                }
                emitError(e);
                log.warn("Error in OxMQ batch poller loop for queue {}", queueName, e);
                try {
                    TimeUnit.MILLISECONDS.sleep(pollIntervalMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    } finally {
        try {
            pollerConn.close();
        } catch (Exception ignored) {}
    }
    }

    private void executeBatch(List<Job<T>> jobs) {
        long startTime = System.nanoTime();
        ActiveBatchExecution<T> batchExecution = new ActiveBatchExecution<>(jobs, Thread.currentThread());
        activeBatches.add(batchExecution);
        for (Job<T> job : jobs) {
            job.setBatch(jobs);
            activeJobExecutions.put(job.getId(), batchExecution);
            emitActive(job);
        }
        for (var l : batchActiveListeners) {
            try { l.accept(jobs); } catch (Exception ignored) {}
        }
        try {
            if (!interceptors.isEmpty()) {
                List<Job<T>> remainingJobs = new ArrayList<>(jobs.size());
                for (Job<T> job : jobs) {
                    boolean skip = false;
                    for (io.oxmq.interceptor.JobInterceptor interceptor : interceptors) {
                        io.oxmq.interceptor.InterceptorDecision decision = interceptor.beforeProcess(job);
                        if (decision != null && decision.isDelay()) {
                            bullScripts.moveToDelayed(connectionManager.getBinaryConnection(), queueKeys,
                                    job.getId(), workerId, decision.delayMs(), decision.skipAttempt());
                            String groupId = job.getGroupKey();
                            if (groupId != null && !groupId.isBlank()) {
                                extensionScripts.decrementGroupActiveAsync(connectionManager.getBinaryConnection(), queueKeys, groupId, groupConcurrency);
                            }
                            log.debug("Batch job {} [id: {}] intercepted before processing; moved to delayed ({} ms, skipAttempt={})",
                                    job.getName(), job.getId(), decision.delayMs(), decision.skipAttempt());
                            skip = true;
                            break;
                        } else if (decision != null && decision.isReject()) {
                            failSingleJob(job, new io.oxmq.exception.JobRejectedException(decision.reason()), Duration.ZERO);
                            skip = true;
                            break;
                        }
                    }
                    if (!skip) {
                        remainingJobs.add(job);
                    }
                }
                if (remainingJobs.isEmpty()) {
                    return;
                }
                if (remainingJobs.size() != jobs.size()) {
                    for (Job<T> rj : remainingJobs) {
                        rj.setBatch(remainingJobs);
                    }
                    jobs = remainingJobs;
                }
            }

            log.debug("Executing batch of {} jobs on queue {}", jobs.size(), queueName);
            Object result = processor.process(jobs);

            long durationNanos = System.nanoTime() - startTime;
            Duration duration = Duration.ofNanos(durationNanos);

            boolean hasPartialFailures = false;
            for (Job<T> job : jobs) {
                if (job.isMarkedFailed()) {
                    hasPartialFailures = true;
                    break;
                }
            }

            if (!hasPartialFailures) {
                completeBatch(jobs, result, duration);
                for (Job<T> job : jobs) {
                    metrics.recordJobCompleted(queueName, job.getGroupKey(), duration);
                    if (!interceptors.isEmpty()) {
                        for (io.oxmq.interceptor.JobInterceptor interceptor : interceptors) {
                            try {
                                interceptor.afterProcess(job, result, duration);
                            } catch (Throwable it) {
                                log.warn("Error in interceptor afterProcess for batch job {}: {}", job.getId(), it.getMessage());
                            }
                        }
                    }
                    for (var l : jobCompletedListeners) {
                        try { l.accept(job, result); } catch (Exception ignored) {}
                    }
                }
                for (var l : batchCompletedListeners) {
                    try { l.accept(jobs, result); } catch (Exception ignored) {}
                }
                log.debug("Completed batch of {} jobs in {} ms", jobs.size(), duration.toMillis());
            } else {
                List<Job<T>> successfulJobs = new ArrayList<>();
                for (Job<T> job : jobs) {
                    if (job.isMarkedFailed()) {
                        Throwable err = job.getBatchFailureReason();
                        failSingleJob(job, err, duration);
                        metrics.recordJobFailed(queueName, job.getGroupKey(), duration, err != null ? err.getClass().getSimpleName() : "Error");
                        if (!interceptors.isEmpty()) {
                            for (io.oxmq.interceptor.JobInterceptor interceptor : interceptors) {
                                try {
                                    interceptor.onError(job, err, duration);
                                } catch (Throwable it) {
                                    log.warn("Error in interceptor onError for batch job {}: {}", job.getId(), it.getMessage());
                                }
                            }
                        }
                        for (var l : jobFailedListeners) {
                            try { l.accept(job, err); } catch (Exception ignored) {}
                        }
                        log.info("Batch job {} [id: {}] marked as failed: {}", job.getName(), job.getId(),
                                err != null ? err.getMessage() : "Failed");
                    } else {
                        successfulJobs.add(job);
                    }
                }
                if (!successfulJobs.isEmpty()) {
                    completeBatch(successfulJobs, result, duration);
                    for (Job<T> job : successfulJobs) {
                        metrics.recordJobCompleted(queueName, job.getGroupKey(), duration);
                        if (!interceptors.isEmpty()) {
                            for (io.oxmq.interceptor.JobInterceptor interceptor : interceptors) {
                                try {
                                    interceptor.afterProcess(job, result, duration);
                                } catch (Throwable it) {
                                    log.warn("Error in interceptor afterProcess for batch job {}: {}", job.getId(), it.getMessage());
                                }
                            }
                        }
                        for (var l : jobCompletedListeners) {
                            try { l.accept(job, result); } catch (Exception ignored) {}
                        }
                    }
                    for (var l : batchCompletedListeners) {
                        try { l.accept(successfulJobs, result); } catch (Exception ignored) {}
                    }
                }
                log.info("Completed batch with partial failures on queue {}: {} succeeded, {} failed",
                        queueName, successfulJobs.size(), jobs.size() - successfulJobs.size());
            }
        } catch (io.oxmq.exception.RateLimitException rle) {
            for (Job<T> job : jobs) {
                try {
                    bullScripts.moveToDelayed(connectionManager.getBinaryConnection(), queueKeys,
                            job.getId(), workerId, rle.getDelayMs(), true);
                    String groupId = job.getGroupKey();
                    if (groupId != null && !groupId.isBlank()) {
                        extensionScripts.decrementGroupActive(connectionManager.getBinaryConnection(), queueKeys, groupId, groupConcurrency);
                    }
                } catch (Exception ignored) {}
            }
            log.info("Batch of {} jobs rate-limited; moved to delayed (delay: {} ms, skipAttempt: true)", jobs.size(), rle.getDelayMs());
        } catch (io.oxmq.exception.DelayedException de) {
            for (Job<T> job : jobs) {
                try {
                    bullScripts.moveToDelayed(connectionManager.getBinaryConnection(), queueKeys,
                            job.getId(), workerId, de.getDelayMs(), true);
                    String groupId = job.getGroupKey();
                    if (groupId != null && !groupId.isBlank()) {
                        extensionScripts.decrementGroupActive(connectionManager.getBinaryConnection(), queueKeys, groupId, groupConcurrency);
                    }
                } catch (Exception ignored) {}
            }
            log.debug("Batch of {} jobs moved to delayed state via DelayedException (delay: {} ms, skipAttempt: true)", jobs.size(), de.getDelayMs());
        } catch (io.oxmq.exception.WaitingChildrenException wce) {
            // Return all sibling jobs in the batch to wait (except any moved to waiting-children)
            for (Job<T> job : jobs) {
                try {
                    bullScripts.moveJobFromActiveToWait(connectionManager.getBinaryConnection(), queueKeys, job.getId(), workerId);
                    String groupId = job.getGroupKey();
                    if (groupId != null && !groupId.isBlank()) {
                        extensionScripts.decrementGroupActive(connectionManager.getBinaryConnection(), queueKeys, groupId, groupConcurrency);
                    }
                } catch (Exception ignored) {}
            }
            log.debug("Batch job moved to waiting-children state via WaitingChildrenException");
        } catch (io.oxmq.exception.WaitingException we) {
            for (Job<T> job : jobs) {
                try {
                    bullScripts.moveJobFromActiveToWait(connectionManager.getBinaryConnection(), queueKeys, job.getId(), workerId);
                    String groupId = job.getGroupKey();
                    if (groupId != null && !groupId.isBlank()) {
                        extensionScripts.decrementGroupActive(connectionManager.getBinaryConnection(), queueKeys, groupId, groupConcurrency);
                    }
                } catch (Exception ignored) {}
            }
            log.debug("Batch of {} jobs moved to wait state via WaitingException", jobs.size());
        } catch (InterruptedException | io.oxmq.exception.JobCancelledException ie) {
            Thread.interrupted(); // Clear interrupted flag so Redis failBatch cleanup can succeed
            long durationNanos = System.nanoTime() - startTime;
            Duration duration = Duration.ofNanos(durationNanos);
            String reason = ie.getMessage() != null ? ie.getMessage() : "Batch cancelled";
            for (Job<T> job : jobs) {
                if (!job.isCancelled()) {
                    job.setCancelled(true, reason);
                }
            }
            failBatch(jobs, ie, duration);
            for (Job<T> job : jobs) {
                metrics.recordJobFailed(queueName, job.getGroupKey(), duration, "JobCancelledException");
                for (var l : jobFailedListeners) {
                    try { l.accept(job, ie); } catch (Exception ignored) {}
                }
            }
            for (var l : batchFailedListeners) {
                try { l.accept(jobs, ie); } catch (Exception ignored) {}
            }
            log.info("Batch of {} jobs was cancelled on queue {}: {}", jobs.size(), queueName, reason);
        } catch (Throwable t) {
            Thread.interrupted(); // Clear interrupted flag if set
            long durationNanos = System.nanoTime() - startTime;
            Duration duration = Duration.ofNanos(durationNanos);

            failBatch(jobs, t, duration);
            for (Job<T> job : jobs) {
                metrics.recordJobFailed(queueName, job.getGroupKey(), duration, t.getClass().getSimpleName());
                if (!interceptors.isEmpty()) {
                    for (io.oxmq.interceptor.JobInterceptor interceptor : interceptors) {
                        try {
                            interceptor.onError(job, t, duration);
                        } catch (Throwable it) {
                            log.warn("Error in interceptor onError for batch job {}: {}", job.getId(), it.getMessage());
                        }
                    }
                }
                for (var l : jobFailedListeners) {
                    try { l.accept(job, t); } catch (Exception ignored) {}
                }
            }
            for (var l : batchFailedListeners) {
                try { l.accept(jobs, t); } catch (Exception ignored) {}
            }
            log.warn("Batch of {} jobs failed on queue {}: {}", jobs.size(), queueName, t.getMessage(), t);
        } finally {
            for (Job<T> job : jobs) {
                activeJobExecutions.remove(job.getId());
                lockExtender.unregisterJob(job.getId());
            }
            activeBatches.remove(batchExecution);
            concurrencySemaphore.release();
        }
    }

    private void completeBatch(List<Job<T>> jobs, Object result, Duration duration) {
        String serializedResult = serializer.serialize(result);
        var binConn = connectionManager.getBinaryConnection();
        List<CompletableFuture<?>> futures = new ArrayList<>(jobs.size() * 2);
        List<Map.Entry<String, CompletableFuture<Object>>> moveFutures = new ArrayList<>(jobs.size());

        for (Job<T> job : jobs) {
            JobOptions opts = job.getOpts();
            CompletableFuture<Object> moveFut = bullScripts.moveToFinishedAsync(
                binConn,
                queueKeys,
                job.getId(),
                serializedResult,
                "returnvalue",
                "completed",
                workerId,
                false,
                opts != null ? opts.toMap() : Map.of()
            );
            futures.add(moveFut);
            moveFutures.add(Map.entry(job.getId(), moveFut));

            String groupId = job.getGroupKey();
            if (groupId != null && !groupId.isBlank()) {
                futures.add(extensionScripts.decrementGroupActiveAsync(binConn, queueKeys, groupId, groupConcurrency));
            }
        }

        try {
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                    .get(15, TimeUnit.SECONDS);
            for (var entry : moveFutures) {
                Object res = entry.getValue().getNow(null);
                if (!OxmqWorker.isMoveToFinishedSuccess(res)) {
                    log.warn("moveToFinished (completed) failed for batch job [id: {}] on queue {}: {}",
                            entry.getKey(), queueName, res);
                }
            }
        } catch (Exception e) {
            log.warn("Error awaiting pipelined batch completion on queue {}: {}", queueName, e.getMessage());
        }
    }

    private static final int MAX_FAILED_REASON_LENGTH = 8192;

    private static final Map<String, String> CANONICAL_KEYS = Map.ofEntries(
        Map.entry("name", "name"),
        Map.entry("data", "data"),
        Map.entry("opts", "opts"),
        Map.entry("timestamp", "timestamp"),
        Map.entry("delay", "delay"),
        Map.entry("priority", "priority"),
        Map.entry("attemptsMade", "attemptsMade"),
        Map.entry("atm", "attemptsMade"),
        Map.entry("attemptsStarted", "attemptsStarted"),
        Map.entry("ats", "attemptsStarted"),
        Map.entry("processedOn", "processedOn"),
        Map.entry("finishedOn", "finishedOn"),
        Map.entry("returnvalue", "returnvalue"),
        Map.entry("failedReason", "failedReason"),
        Map.entry("parentKey", "parentKey"),
        Map.entry("parent", "parent"),
        Map.entry("progress", "progress"),
        Map.entry("rjk", "repeatJobKey"),
        Map.entry("repeatJobKey", "repeatJobKey"),
        Map.entry("deid", "deid"),
        Map.entry("pb", "processedBy")
    );

    private void failSingleJob(Job<T> job, Throwable error, Duration duration) {
        failBatch(List.of(job), error, duration);
    }

    private void failBatch(List<Job<T>> jobs, Throwable error, Duration duration) {
        StringWriter sw = new StringWriter();
        if (error != null) {
            error.printStackTrace(new PrintWriter(sw));
        } else {
            sw.write("Job marked as failed in batch execution");
        }
        String stackTrace = sw.toString();
        if (stackTrace.length() > MAX_FAILED_REASON_LENGTH) {
            stackTrace = stackTrace.substring(0, MAX_FAILED_REASON_LENGTH) + "\n[... stack trace truncated for memory optimization ...]";
        }

        var binConn = connectionManager.getBinaryConnection();
        List<CompletableFuture<?>> futures = new ArrayList<>(jobs.size() * 2);
        List<Map.Entry<String, CompletableFuture<Object>>> moveFutures = new ArrayList<>(jobs.size());

        for (Job<T> job : jobs) {
            JobOptions opts = job.getOpts();
            String failedReasonValue;
            if (job.isCancelled()) {
                failedReasonValue = job.getCancelReason() != null ? "Job cancelled: " + job.getCancelReason() : "Job cancelled";
            } else if (job.isMarkedFailed() && job.getBatchFailureReason() != null &&
                    (job.getBatchFailureReason() instanceof io.oxmq.exception.UnrecoverableError ||
                     job.getBatchFailureReason().getCause() instanceof io.oxmq.exception.UnrecoverableError)) {
                String msg = job.getBatchFailureReason().getMessage();
                failedReasonValue = "UnrecoverableError: " + (msg != null ? msg : "");
            } else if (error != null && (error instanceof io.oxmq.exception.UnrecoverableError || error.getCause() instanceof io.oxmq.exception.UnrecoverableError)) {
                String msg = error.getMessage();
                failedReasonValue = "UnrecoverableError: " + (msg != null ? msg : "");
            } else if (job.isMarkedFailed() && job.getBatchFailureReason() != null && job.getBatchFailureReason().getMessage() != null && !job.getBatchFailureReason().getMessage().isBlank()) {
                failedReasonValue = job.getBatchFailureReason().getMessage();
            } else if (error != null && error.getMessage() != null && !error.getMessage().isBlank()) {
                failedReasonValue = error.getMessage();
            } else if (job.isMarkedFailed() && job.getBatchFailureReason() != null) {
                failedReasonValue = job.getBatchFailureReason().toString();
            } else if (error != null) {
                failedReasonValue = error.toString();
            } else {
                failedReasonValue = "Job failed in batch execution";
            }
            if (failedReasonValue.length() > MAX_FAILED_REASON_LENGTH) {
                failedReasonValue = failedReasonValue.substring(0, MAX_FAILED_REASON_LENGTH) + "\n[... stack trace truncated for memory optimization ...]";
            }

            Map<String, Object> fieldsToUpdate = new HashMap<>();
            fieldsToUpdate.put("failedReason", failedReasonValue);
            fieldsToUpdate.put("stacktrace", serializer.serialize(List.of(stackTrace)));

            int maxAttempts = opts != null && opts.getAttempts() > 0 ? opts.getAttempts() : 1;
            int currentAttempts = job.getAttemptsMade() + 1;
            boolean isCancelled = job.isCancelled();
            Throwable jobErr = job.isMarkedFailed() ? job.getBatchFailureReason() : error;
            boolean isUnrecoverable = (jobErr instanceof io.oxmq.exception.UnrecoverableError) ||
                                      (jobErr != null && jobErr.getCause() instanceof io.oxmq.exception.UnrecoverableError) ||
                                      (error instanceof io.oxmq.exception.UnrecoverableError) ||
                                      (error != null && error.getCause() instanceof io.oxmq.exception.UnrecoverableError) ||
                                      isCancelled ||
                                      job.isDiscarded();

            if (!isUnrecoverable && currentAttempts < maxAttempts) {
                BackoffStrategy backoff = opts != null ? opts.getBackoff() : null;
                long delayMs = backoff != null ? backoff.calculateDelayMs(currentAttempts) : 0;

                if (delayMs > 0) {
                    futures.add(bullScripts.moveToDelayedAsync(
                        binConn,
                        queueKeys,
                        job.getId(),
                        workerId,
                        delayMs,
                        false,
                        fieldsToUpdate
                    ));
                    log.debug("Batch job {} [id: {}] failed (attempt {}/{}), delayed by {} ms for retry",
                            job.getName(), job.getId(), currentAttempts, maxAttempts, delayMs);
                } else {
                    futures.add(bullScripts.retryJobAsync(
                        binConn,
                        queueKeys,
                        job.getId(),
                        workerId,
                        opts != null && opts.isLifo(),
                        fieldsToUpdate
                    ));
                    log.debug("Batch job {} [id: {}] failed (attempt {}/{}), retried immediately",
                            job.getName(), job.getId(), currentAttempts, maxAttempts);
                }
            } else {
                futures.add(bullScripts.saveStacktraceAsync(
                    binConn,
                    queueKeys,
                    job.getId(),
                    serializer.serialize(List.of(stackTrace)),
                    failedReasonValue
                ));
                CompletableFuture<Object> moveFut = bullScripts.moveToFinishedAsync(
                    binConn,
                    queueKeys,
                    job.getId(),
                    failedReasonValue,
                    "failedReason",
                    "failed",
                    workerId,
                    false,
                    opts != null ? opts.toMap() : Map.of()
                );
                futures.add(moveFut);
                moveFutures.add(Map.entry(job.getId(), moveFut));
            }

            String groupId = job.getGroupKey();
            if (groupId != null && !groupId.isBlank()) {
                futures.add(extensionScripts.decrementGroupActiveAsync(binConn, queueKeys, groupId, groupConcurrency));
            }
        }

        try {
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                    .get(15, TimeUnit.SECONDS);
            for (var entry : moveFutures) {
                Object res = entry.getValue().getNow(null);
                if (!OxmqWorker.isMoveToFinishedSuccess(res)) {
                    log.warn("moveToFinished (failed) failed for batch job [id: {}] on queue {}: {}",
                            entry.getKey(), queueName, res);
                }
            }
        } catch (Exception e) {
            log.warn("Error awaiting pipelined batch failure on queue {}: {}", queueName, e.getMessage());
        }
    }

    @SuppressWarnings("unchecked")
    private Job<T> buildJobFromFlatList(String jobId, List<?> flatList) {
        String jobName = "unnamed";
        String dataStr = null;
        String optsStr = null;
        String attemptsStr = null;
        String attemptsStartedStr = null;
        String processedOnStr = null;
        String timestampStr = null;
        String parentKeyStr = null;
        String groupKeyStr = null;
        String checkpointStr = null;
        String checkpointStepStr = null;
        String rjkStr = null;

        if (flatList != null && !flatList.isEmpty()) {
            for (int i = 0; i < flatList.size() - 1; i += 2) {
                String canonicalKey = OxmqWorker.matchCanonicalKey(flatList.get(i));
                if (canonicalKey != null) {
                    String val = toUtf8String(flatList.get(i + 1));
                    switch (canonicalKey) {
                        case "name" -> { if (val != null) jobName = val; }
                        case "data" -> dataStr = val;
                        case "opts" -> optsStr = val;
                        case "attemptsMade" -> attemptsStr = val;
                        case "attemptsStarted" -> attemptsStartedStr = val;
                        case "processedOn" -> processedOnStr = val;
                        case "timestamp" -> timestampStr = val;
                        case "parentKey" -> parentKeyStr = val;
                        case "groupKey", "gid" -> groupKeyStr = val;
                        case "checkpoint" -> checkpointStr = val;
                        case "checkpoint_step" -> checkpointStepStr = val;
                        case "rjk", "repeatJobKey" -> rjkStr = val;
                        default -> {}
                    }
                }
            }
        }

        T data = payloadClass != null ? serializer.deserialize(dataStr, payloadClass) : (T) dataStr;
        JobOptions opts = (optsStr == null || optsStr.isBlank() || "{}".equals(optsStr))
                ? JobOptions.defaults()
                : serializer.deserialize(optsStr, JobOptions.class);

        Job<T> job = new Job<>(jobId, jobName, data, opts);
        job.setQueueName(queueName);
        if (groupKeyStr != null && !groupKeyStr.isBlank()) {
            job.setGroupKey(groupKeyStr);
        } else if (opts != null && opts.getGroup() != null && opts.getGroup().getId() != null) {
            job.setGroupKey(opts.getGroup().getId());
        }
        if (attemptsStr != null) {
            try { job.setAttemptsMade(Integer.parseInt(attemptsStr)); } catch (NumberFormatException ignored) {}
        }
        if (attemptsStartedStr != null) {
            try { job.setAttemptsStarted(Integer.parseInt(attemptsStartedStr)); } catch (NumberFormatException ignored) {}
        }
        if (processedOnStr != null) {
            try { job.setProcessedOn(Long.parseLong(processedOnStr)); } catch (NumberFormatException ignored) {}
        }
        if (timestampStr != null) {
            try {
                long ts = Long.parseLong(timestampStr);
                job.setTimestamp(ts);
                long waitTimeMs = System.currentTimeMillis() - ts;
                metrics.recordJobWaitTime(queueName, Duration.ofMillis(Math.max(0, waitTimeMs)));
            } catch (NumberFormatException ignored) {}
        }
        if (parentKeyStr != null) job.setParentKey(parentKeyStr);
        if (checkpointStr != null) job.setCheckpointJson(checkpointStr);
        if (checkpointStepStr != null) job.setCheckpointStep(checkpointStepStr);
        if (rjkStr != null) job.setRepeatJobKey(rjkStr);

        job.setContext(batchWorkerJobContext);
        return job;
    }

    private void waitForMarkerOrSleep(StatefulRedisConnection<String, byte[]> pollerConn) {
        double blockTimeout = Math.max(2.0, Math.min(5.0, pollIntervalMs / 1000.0 * 40));
        try {
            pollerConn.sync().bzpopmin(blockTimeout, queueKeys.getKey("marker"));
        } catch (Exception e) {
            try {
                TimeUnit.MILLISECONDS.sleep(Math.min(50, pollIntervalMs));
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private String toUtf8String(Object obj) {
        if (obj instanceof byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        }
        return obj != null ? obj.toString() : null;
    }

    private void rescheduleJobScheduler(String schedulerId, Job<T> job) {
        try {
            RedisCommands<String, String> sync = connectionManager.getCommandConnection().sync();
            String schedulerKey = queueKeys.toKey("repeat:" + schedulerId);
            Map<String, String> schedData = sync.hgetall(schedulerKey);
            if (schedData == null || schedData.isEmpty()) {
                return;
            }

            long now = System.currentTimeMillis();
            String endDateStr = schedData.get("endDate");
            if (endDateStr != null && !endDateStr.isBlank()) {
                try {
                    long endDate = Long.parseLong(endDateStr);
                    if (now > endDate) {
                        log.debug("JobScheduler {} reached endDate {}, skipping reschedule", schedulerId, endDate);
                        return;
                    }
                } catch (NumberFormatException ignored) {}
            }

            String limitStr = schedData.get("limit");
            String icStr = schedData.get("ic");
            if (limitStr != null && !limitStr.isBlank() && icStr != null && !icStr.isBlank()) {
                try {
                    int limit = Integer.parseInt(limitStr);
                    int ic = Integer.parseInt(icStr);
                    if (ic >= limit) {
                        log.debug("JobScheduler {} reached iteration limit ({}/{}), skipping reschedule", schedulerId, ic, limit);
                        return;
                    }
                } catch (NumberFormatException ignored) {}
            }

            String everyStr = schedData.get("every");
            String pattern = schedData.get("pattern");
            String tz = schedData.get("tz");
            String name = schedData.getOrDefault("name", job.getName());
            String dataJson = schedData.getOrDefault("data", "{}");
            String optsJson = schedData.get("opts");
            @SuppressWarnings("unchecked")
            Map<String, Object> optsMap = (optsJson != null && !optsJson.isBlank())
                    ? serializer.deserialize(optsJson, Map.class)
                    : Map.of();

            Long every = null;
            long nextMillis;

            if (everyStr != null && !everyStr.isBlank()) {
                every = Long.parseLong(everyStr);
                nextMillis = now + every;
            } else if (pattern != null && !pattern.isBlank()) {
                nextMillis = io.oxmq.util.CronEvaluator.parse(pattern).nextExecution(now, tz);
            } else {
                return;
            }

            String nextJobId = bullScripts.updateJobScheduler(
                    connectionManager.getBinaryConnection(),
                    queueKeys,
                    schedulerId,
                    nextMillis,
                    dataJson,
                    optsMap,
                    now,
                    job.getId()
            );
            log.debug("Rescheduled next occurrence for JobScheduler {} at {} in batch worker (nextJobId: {}, in {} ms)",
                    schedulerId, nextMillis, nextJobId, Math.max(0, nextMillis - now));
        } catch (Exception e) {
            log.warn("Failed to reschedule JobScheduler {} for job {}", schedulerId, job.getId(), e);
        }
    }

    @Override
    public void pause() {
        if (paused.compareAndSet(false, true)) {
            emitPaused();
            log.info("Paused batch worker [{}] for queue {}", workerId, queueName);
        }
    }

    @Override
    public void resume() {
        if (paused.compareAndSet(true, false)) {
            emitResumed();
            log.info("Resumed batch worker [{}] for queue {}", workerId, queueName);
        }
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public boolean isPaused() {
        return paused.get();
    }

    public String getWorkerId() {
        return workerId;
    }

    private void emitActive(Job<T> job) {
        for (var l : activeListeners) {
            try { l.accept(job); } catch (Throwable e) { log.warn("Error in batch worker onActive listener", e); }
        }
    }

    private void emitProgress(Job<T> job, Object progress) {
        for (var l : progressListeners) {
            try { l.accept(job, progress); } catch (Throwable e) { log.warn("Error in batch worker onProgress listener", e); }
        }
    }

    private void emitDrained() {
        for (var l : drainedListeners) {
            try { l.run(); } catch (Throwable e) { log.warn("Error in batch worker onDrained listener", e); }
        }
    }

    private void emitPaused() {
        for (var l : pausedListeners) {
            try { l.run(); } catch (Throwable e) { log.warn("Error in batch worker onPaused listener", e); }
        }
    }

    private void emitResumed() {
        for (var l : resumedListeners) {
            try { l.run(); } catch (Throwable e) { log.warn("Error in batch worker onResumed listener", e); }
        }
    }

    private void emitError(Throwable error) {
        for (var l : errorListeners) {
            try { l.accept(error); } catch (Throwable e) { log.warn("Error in batch worker onError listener", e); }
        }
    }

    @Override
    public boolean cancelJob(String jobId) {
        return cancelJob(jobId, "User requested cancellation");
    }

    @Override
    public boolean cancelJob(String jobId, String reason) {
        if (jobId == null) {
            return false;
        }
        ActiveBatchExecution<T> batchExecution = activeJobExecutions.get(jobId);
        if (batchExecution != null) {
            for (Job<T> job : batchExecution.jobs()) {
                job.setCancelled(true, reason);
                job.getCancellationToken().cancel(reason);
            }
            batchExecution.thread().interrupt();
            log.info("Cancelled running batch containing job [id: {}] on queue {}: {}", jobId, queueName, reason);
            return true;
        }
        return false;
    }

    @Override
    public int cancelAllJobs() {
        return cancelAllJobs("Worker cancellation requested");
    }

    @Override
    public int cancelAllJobs(String reason) {
        int count = 0;
        for (ActiveBatchExecution<T> batch : new ArrayList<>(activeBatches)) {
            for (Job<T> job : batch.jobs()) {
                job.setCancelled(true, reason);
                job.getCancellationToken().cancel(reason);
                count++;
            }
            batch.thread().interrupt();
        }
        return count;
    }

    @Override
    public boolean isJobActive(String jobId) {
        return jobId != null && activeJobExecutions.containsKey(jobId);
    }

    /**
     * Dynamically throttles a virtual group across the cluster for the specified duration.
     *
     * @param groupId virtual group identifier
     * @param duration duration to throttle
     * @return true if rate limit was applied
     */
    public boolean rateLimitGroup(String groupId, Duration duration) {
        return rateLimitGroup(groupId, 0, duration);
    }

    public boolean rateLimitGroup(String groupId, int maxJobs, Duration duration) {
        return rateLimitGroup(groupId, maxJobs, duration != null ? duration.toMillis() : 0L);
    }

    public boolean rateLimitGroup(String groupId, int maxJobs, long durationMs) {
        return extensionScripts.setGroupRateLimit(connectionManager.getBinaryConnection(), queueKeys, groupId,
                maxJobs, durationMs);
    }

    @Override
    public int getActiveJobCount() {
        return activeJobExecutions.size();
    }

    public long getMaxBatchBytes() {
        return maxBatchBytes;
    }

    @Override
    public void close() {
        if (running.compareAndSet(true, false)) {
            log.info("Closing OxMQ Batch Worker [{}] for queue {}", workerId, queueName);

            Thread pThread = pollerThread;
            if (pThread != null) {
                pThread.interrupt();
                try {
                    pThread.join(2000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }

            if (dispatcherExecutor != null && customExecutor == null) {
                dispatcherExecutor.shutdown();
                try {
                    if (!dispatcherExecutor.awaitTermination(drainTimeoutMs, TimeUnit.MILLISECONDS)) {
                        log.warn("Batch worker [{}] tasks did not finish within drain timeout, forcing shutdown", workerId);
                        dispatcherExecutor.shutdownNow();
                    }
                } catch (InterruptedException e) {
                    dispatcherExecutor.shutdownNow();
                    Thread.currentThread().interrupt();
                }
            }

            if (lockExtender != null) {
                lockExtender.close();
            }

            if (stalledJobSentinel != null) {
                stalledJobSentinel.close();
            }

            if (controlListener != null) {
                connectionManager.unsubscribeChannel(queueKeys.toKey("control"), controlListener);
                controlListener = null;
            }

            log.info("OxMQ Batch Worker [{}] stopped successfully", workerId);
        }
        if (ownsConnectionManager && connectionManager != null && !connectionManager.isClosed()) {
            connectionManager.close();
        }
    }

    public static class Builder<T> {
        private String queueName;
        private String prefix;
        private String workerId;
        private BatchJobProcessor<T, ?> processor;
        private Class<T> payloadClass;
        private int batchSize = 10;
        private int minBatchSize = 1;
        private long batchTimeoutMs = 0;
        private boolean useVirtualThreads = true;
        private ExecutorService customExecutor;
        private long lockDurationMs = 30_000;
        private long drainTimeoutMs = 10_000;
        private long pollIntervalMs = 50;
        private int maxStalledCount = 2;
        private RedisConnectionManager connectionManager;
        private LuaScriptManager scriptManager;
        private JobSerializer serializer;
        private OxmqMetrics metrics;
        private List<io.oxmq.interceptor.JobInterceptor> interceptors;

        public Builder<T> interceptor(io.oxmq.interceptor.JobInterceptor interceptor) {
            if (interceptor != null) {
                if (this.interceptors == null) {
                    this.interceptors = new ArrayList<>();
                }
                this.interceptors.add(interceptor);
            }
            return this;
        }

        public Builder<T> interceptors(List<io.oxmq.interceptor.JobInterceptor> interceptors) {
            if (interceptors != null && !interceptors.isEmpty()) {
                if (this.interceptors == null) {
                    this.interceptors = new ArrayList<>();
                }
                this.interceptors.addAll(interceptors);
            }
            return this;
        }

        public Builder<T> queueName(String queueName) {
            this.queueName = queueName;
            return this;
        }

        public Builder<T> prefix(String prefix) {
            this.prefix = prefix;
            return this;
        }

        public Builder<T> workerId(String workerId) {
            this.workerId = workerId;
            return this;
        }

        public Builder<T> processor(BatchJobProcessor<T, ?> processor) {
            this.processor = processor;
            return this;
        }

        public Builder<T> payloadClass(Class<T> payloadClass) {
            this.payloadClass = payloadClass;
            return this;
        }

        public Builder<T> batchSize(int batchSize) {
            this.batchSize = batchSize;
            return this;
        }

        public Builder<T> minBatchSize(int minBatchSize) {
            this.minBatchSize = Math.max(1, minBatchSize);
            return this;
        }

        public Builder<T> batchTimeout(Duration batchTimeout) {
            this.batchTimeoutMs = batchTimeout != null ? batchTimeout.toMillis() : 0;
            return this;
        }

        public Builder<T> batchTimeoutMs(long batchTimeoutMs) {
            this.batchTimeoutMs = Math.max(0, batchTimeoutMs);
            return this;
        }

        private long maxBatchBytes = 0;

        public Builder<T> maxBatchBytes(long maxBatchBytes) {
            this.maxBatchBytes = maxBatchBytes;
            return this;
        }

        public Builder<T> useVirtualThreads(boolean useVirtualThreads) {
            this.useVirtualThreads = useVirtualThreads;
            return this;
        }

        public Builder<T> executor(ExecutorService customExecutor) {
            this.customExecutor = customExecutor;
            return this;
        }

        public Builder<T> lockDuration(Duration lockDuration) {
            this.lockDurationMs = lockDuration.toMillis();
            return this;
        }

        public Builder<T> lockDurationMs(long lockDurationMs) {
            this.lockDurationMs = lockDurationMs;
            return this;
        }

        public Builder<T> drainTimeout(Duration drainTimeout) {
            this.drainTimeoutMs = drainTimeout.toMillis();
            return this;
        }

        public Builder<T> drainTimeoutMs(long drainTimeoutMs) {
            this.drainTimeoutMs = drainTimeoutMs;
            return this;
        }

        public Builder<T> pollInterval(Duration pollInterval) {
            this.pollIntervalMs = pollInterval.toMillis();
            return this;
        }

        public Builder<T> pollIntervalMs(long pollIntervalMs) {
            this.pollIntervalMs = pollIntervalMs;
            return this;
        }

        public Builder<T> maxStalledCount(int maxStalledCount) {
            this.maxStalledCount = maxStalledCount;
            return this;
        }

        private int concurrency = 1;
        private boolean ownsConnectionManager = false;
        private boolean groupAffinity = false;
        private int groupConcurrency = 0;

        public Builder<T> concurrency(int concurrency) {
            this.concurrency = concurrency;
            return this;
        }

        public Builder<T> groupAffinity(boolean groupAffinity) {
            this.groupAffinity = groupAffinity;
            return this;
        }

        public Builder<T> groupConcurrency(int groupConcurrency) {
            this.groupConcurrency = Math.max(0, groupConcurrency);
            return this;
        }

        public Builder<T> redisUri(String redisUri) {
            if (this.ownsConnectionManager && this.connectionManager != null) {
                this.connectionManager.close();
            }
            this.connectionManager = new RedisConnectionManager(redisUri);
            this.ownsConnectionManager = true;
            return this;
        }

        public Builder<T> redisClient(RedisClient redisClient) {
            if (this.ownsConnectionManager && this.connectionManager != null) {
                this.connectionManager.close();
            }
            this.connectionManager = new RedisConnectionManager(redisClient);
            this.ownsConnectionManager = true;
            return this;
        }

        public Builder<T> connectionManager(RedisConnectionManager connectionManager) {
            this.connectionManager = connectionManager;
            this.ownsConnectionManager = false;
            return this;
        }

        public Builder<T> scriptManager(LuaScriptManager scriptManager) {
            this.scriptManager = scriptManager;
            return this;
        }

        public Builder<T> serializer(JobSerializer serializer) {
            this.serializer = serializer;
            return this;
        }

        public Builder<T> metrics(OxmqMetrics metrics) {
            this.metrics = metrics;
            return this;
        }

        public OxmqBatchWorker<T> build() {
            if (connectionManager == null) {
                this.connectionManager = new RedisConnectionManager("redis://localhost:6379");
                this.ownsConnectionManager = true;
            }
            return new OxmqBatchWorker<>(this);
        }
    }
}

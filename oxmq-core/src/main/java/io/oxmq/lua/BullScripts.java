package io.oxmq.lua;

import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.oxmq.client.QueueKeys;
import io.oxmq.serializer.BullMsgPack;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.CompletableFuture;

/**
 * Strongly-typed caller for BullMQ Lua scripts executing on Redis.
 */
public class BullScripts {

    private static final Logger log = LoggerFactory.getLogger(BullScripts.class);

    private final LuaScriptManager scriptManager;

    private static final byte[] RETURNVALUE_BYTES = "returnvalue".getBytes(StandardCharsets.UTF_8);
    private static final byte[] FAILED_REASON_BYTES = "failedReason".getBytes(StandardCharsets.UTF_8);
    private static final byte[] COMPLETED_BYTES = "completed".getBytes(StandardCharsets.UTF_8);
    private static final byte[] FAILED_BYTES = "failed".getBytes(StandardCharsets.UTF_8);
    private static final byte[] FETCH_NEXT_TRUE_BYTES = "1".getBytes(StandardCharsets.UTF_8);
    private static final byte[] EMPTY_BYTES = new byte[0];
    private static final byte[] ZERO_BYTES = "0".getBytes(StandardCharsets.UTF_8);
    private static final byte[] ONE_BYTES = "1".getBytes(StandardCharsets.UTF_8);
    private static final byte[] RUSH_RPUSH_BYTES = "RPUSH".getBytes(StandardCharsets.UTF_8);
    private static final byte[] RUSH_LPUSH_BYTES = "LPUSH".getBytes(StandardCharsets.UTF_8);

    private static final byte[][] ORPHAN_STATE_SUFFIX_BYTES = {
        "8".getBytes(StandardCharsets.UTF_8),
        "wait".getBytes(StandardCharsets.UTF_8),
        "active".getBytes(StandardCharsets.UTF_8),
        "delayed".getBytes(StandardCharsets.UTF_8),
        "paused".getBytes(StandardCharsets.UTF_8),
        "completed".getBytes(StandardCharsets.UTF_8),
        "failed".getBytes(StandardCharsets.UTF_8),
        "prioritized".getBytes(StandardCharsets.UTF_8),
        "waiting-children".getBytes(StandardCharsets.UTF_8)
    };
    private static final byte[][] ORPHAN_SUBKEY_SUFFIX_BYTES = {
        "6".getBytes(StandardCharsets.UTF_8),
        "logs".getBytes(StandardCharsets.UTF_8),
        "dependencies".getBytes(StandardCharsets.UTF_8),
        "processed".getBytes(StandardCharsets.UTF_8),
        "failed".getBytes(StandardCharsets.UTF_8),
        "unsuccessful".getBytes(StandardCharsets.UTF_8),
        "lock".getBytes(StandardCharsets.UTF_8)
    };

    private static byte[] toPropValBytes(String propVal) {
        if ("returnvalue".equals(propVal)) return RETURNVALUE_BYTES;
        if ("failedReason".equals(propVal)) return FAILED_REASON_BYTES;
        return propVal != null ? propVal.getBytes(StandardCharsets.UTF_8) : EMPTY_BYTES;
    }

    private static byte[] toTargetBytes(String target) {
        if ("completed".equals(target)) return COMPLETED_BYTES;
        if ("failed".equals(target)) return FAILED_BYTES;
        return target != null ? target.getBytes(StandardCharsets.UTF_8) : EMPTY_BYTES;
    }

    public BullScripts(LuaScriptManager scriptManager) {
        this.scriptManager = Objects.requireNonNull(scriptManager, "scriptManager must not be null");
    }

    public BullScripts() {
        this(new LuaScriptManager());
    }

    public String addStandardJob(StatefulRedisConnection<String, byte[]> connection,
                                 QueueKeys keys, String customId, String name,
                                 String jsonData, Map<String, Object> opts, long timestamp) {
        return addStandardJob(connection, keys, customId, name, jsonData, opts, timestamp, false);
    }

    public String addStandardJob(StatefulRedisConnection<String, byte[]> connection,
                                 QueueKeys keys, String customId, String name,
                                 String jsonData, Map<String, Object> opts, long timestamp,
                                 boolean deferParentRelease) {
        String[] redisKeys = keys.getAddStandardJobKeys();
        Map<String, Object> safeOpts = opts != null ? opts : Map.of();

        String parentKey = (String) safeOpts.get("parentKey");
        @SuppressWarnings("unchecked")
        Map<String, Object> parent = (Map<String, Object>) safeOpts.get("parent");
        String repeatJobKey = (String) safeOpts.get("repeatJobKey");
        String deduplicationId = (String) safeOpts.get("deduplicationId");

        byte[] packedArgs = BullMsgPack.buildAddJobArgs(
            keys.toKey(""), customId, name, timestamp,
            parentKey, parent, repeatJobKey, deduplicationId, deferParentRelease
        );
        byte[] packedOpts = BullMsgPack.pack(BullMsgPack.encodeOpts(safeOpts));
        byte[] dataBytes = jsonData != null ? jsonData.getBytes(StandardCharsets.UTF_8) : "{}".getBytes(StandardCharsets.UTF_8);

        Object result = scriptManager.evalBinary(connection, LuaScript.ADD_STANDARD_JOB,
            ScriptOutputType.VALUE, redisKeys, packedArgs, dataBytes, packedOpts);

        return parseJobIdResult(result, "addStandardJob");
    }

    public CompletableFuture<String> addStandardJobAsync(StatefulRedisConnection<String, byte[]> connection,
                                                           QueueKeys keys, String customId, String name,
                                                           String jsonData, Map<String, Object> opts, long timestamp) {
        return addStandardJobAsync(connection, keys, customId, name, jsonData, opts, timestamp, false);
    }

    public CompletableFuture<String> addStandardJobAsync(StatefulRedisConnection<String, byte[]> connection,
                                                           QueueKeys keys, String customId, String name,
                                                           String jsonData, Map<String, Object> opts, long timestamp,
                                                           boolean deferParentRelease) {
        String[] redisKeys = keys.getAddStandardJobKeys();
        Map<String, Object> safeOpts = opts != null ? opts : Map.of();

        String parentKey = (String) safeOpts.get("parentKey");
        @SuppressWarnings("unchecked")
        Map<String, Object> parent = (Map<String, Object>) safeOpts.get("parent");
        String repeatJobKey = (String) safeOpts.get("repeatJobKey");
        String deduplicationId = (String) safeOpts.get("deduplicationId");

        byte[] packedArgs = BullMsgPack.buildAddJobArgs(
            keys.toKey(""), customId, name, timestamp,
            parentKey, parent, repeatJobKey, deduplicationId, deferParentRelease
        );
        byte[] packedOpts = BullMsgPack.pack(BullMsgPack.encodeOpts(safeOpts));
        byte[] dataBytes = jsonData != null ? jsonData.getBytes(StandardCharsets.UTF_8) : "{}".getBytes(StandardCharsets.UTF_8);

        return scriptManager.evalBinaryAsync(connection, LuaScript.ADD_STANDARD_JOB,
            ScriptOutputType.VALUE, redisKeys, packedArgs, dataBytes, packedOpts)
            .toCompletableFuture()
            .thenApply(res -> parseJobIdResult(res, "addStandardJob"));
    }

    public String addDelayedJob(StatefulRedisConnection<String, byte[]> connection,
                                QueueKeys keys, String customId, String name,
                                String jsonData, Map<String, Object> opts, long timestamp, long delay) {
        return addDelayedJob(connection, keys, customId, name, jsonData, opts, timestamp, delay, false);
    }

    public String addDelayedJob(StatefulRedisConnection<String, byte[]> connection,
                                QueueKeys keys, String customId, String name,
                                String jsonData, Map<String, Object> opts, long timestamp, long delay,
                                boolean deferParentRelease) {
        String[] redisKeys = keys.getAddDelayedJobKeys();
        Map<String, Object> safeOpts = opts != null ? new HashMap<>(opts) : new HashMap<>();
        if (delay > 0 && !safeOpts.containsKey("delay")) {
            safeOpts.put("delay", delay);
        }

        String parentKey = (String) safeOpts.get("parentKey");
        @SuppressWarnings("unchecked")
        Map<String, Object> parent = (Map<String, Object>) safeOpts.get("parent");
        String repeatJobKey = (String) safeOpts.get("repeatJobKey");
        String deduplicationId = (String) safeOpts.get("deduplicationId");

        byte[] packedArgs = BullMsgPack.buildAddJobArgs(
            keys.toKey(""), customId, name, timestamp,
            parentKey, parent, repeatJobKey, deduplicationId, deferParentRelease
        );
        byte[] packedOpts = BullMsgPack.pack(BullMsgPack.encodeOpts(safeOpts));
        byte[] dataBytes = jsonData != null ? jsonData.getBytes(StandardCharsets.UTF_8) : "{}".getBytes(StandardCharsets.UTF_8);

        Object result = scriptManager.evalBinary(connection, LuaScript.ADD_DELAYED_JOB,
            ScriptOutputType.VALUE, redisKeys, packedArgs, dataBytes, packedOpts);

        return parseJobIdResult(result, "addDelayedJob");
    }

    public CompletableFuture<String> addDelayedJobAsync(StatefulRedisConnection<String, byte[]> connection,
                                                         QueueKeys keys, String customId, String name,
                                                         String jsonData, Map<String, Object> opts, long timestamp, long delay) {
        return addDelayedJobAsync(connection, keys, customId, name, jsonData, opts, timestamp, delay, false);
    }

    public CompletableFuture<String> addDelayedJobAsync(StatefulRedisConnection<String, byte[]> connection,
                                                         QueueKeys keys, String customId, String name,
                                                         String jsonData, Map<String, Object> opts, long timestamp, long delay,
                                                         boolean deferParentRelease) {
        String[] redisKeys = keys.getAddDelayedJobKeys();
        Map<String, Object> safeOpts = opts != null ? new HashMap<>(opts) : new HashMap<>();
        if (delay > 0 && !safeOpts.containsKey("delay")) {
            safeOpts.put("delay", delay);
        }

        String parentKey = (String) safeOpts.get("parentKey");
        @SuppressWarnings("unchecked")
        Map<String, Object> parent = (Map<String, Object>) safeOpts.get("parent");
        String repeatJobKey = (String) safeOpts.get("repeatJobKey");
        String deduplicationId = (String) safeOpts.get("deduplicationId");

        byte[] packedArgs = BullMsgPack.buildAddJobArgs(
            keys.toKey(""), customId, name, timestamp,
            parentKey, parent, repeatJobKey, deduplicationId, deferParentRelease
        );
        byte[] packedOpts = BullMsgPack.pack(BullMsgPack.encodeOpts(safeOpts));
        byte[] dataBytes = jsonData != null ? jsonData.getBytes(StandardCharsets.UTF_8) : "{}".getBytes(StandardCharsets.UTF_8);

        return scriptManager.evalBinaryAsync(connection, LuaScript.ADD_DELAYED_JOB,
            ScriptOutputType.VALUE, redisKeys, packedArgs, dataBytes, packedOpts)
            .toCompletableFuture()
            .thenApply(res -> parseJobIdResult(res, "addDelayedJob"));
    }

    public String addPrioritizedJob(StatefulRedisConnection<String, byte[]> connection,
                                    QueueKeys keys, String customId, String name,
                                    String jsonData, Map<String, Object> opts, long timestamp, int priority) {
        return addPrioritizedJob(connection, keys, customId, name, jsonData, opts, timestamp, priority, false);
    }

    public String addPrioritizedJob(StatefulRedisConnection<String, byte[]> connection,
                                    QueueKeys keys, String customId, String name,
                                    String jsonData, Map<String, Object> opts, long timestamp, int priority,
                                    boolean deferParentRelease) {
        String[] redisKeys = keys.getAddPrioritizedJobKeys();
        Map<String, Object> safeOpts = opts != null ? new HashMap<>(opts) : new HashMap<>();
        if (priority > 0 && !safeOpts.containsKey("priority")) {
            safeOpts.put("priority", priority);
        }

        String parentKey = (String) safeOpts.get("parentKey");
        @SuppressWarnings("unchecked")
        Map<String, Object> parent = (Map<String, Object>) safeOpts.get("parent");
        String repeatJobKey = (String) safeOpts.get("repeatJobKey");
        String deduplicationId = (String) safeOpts.get("deduplicationId");

        byte[] packedArgs = BullMsgPack.buildAddJobArgs(
            keys.toKey(""), customId, name, timestamp,
            parentKey, parent, repeatJobKey, deduplicationId, deferParentRelease
        );
        byte[] packedOpts = BullMsgPack.pack(BullMsgPack.encodeOpts(safeOpts));
        byte[] dataBytes = jsonData != null ? jsonData.getBytes(StandardCharsets.UTF_8) : "{}".getBytes(StandardCharsets.UTF_8);

        Object result = scriptManager.evalBinary(connection, LuaScript.ADD_PRIORITIZED_JOB,
            ScriptOutputType.VALUE, redisKeys, packedArgs, dataBytes, packedOpts);

        return parseJobIdResult(result, "addPrioritizedJob");
    }

    public CompletableFuture<String> addPrioritizedJobAsync(StatefulRedisConnection<String, byte[]> connection,
                                                             QueueKeys keys, String customId, String name,
                                                             String jsonData, Map<String, Object> opts, long timestamp, int priority) {
        return addPrioritizedJobAsync(connection, keys, customId, name, jsonData, opts, timestamp, priority, false);
    }

    public CompletableFuture<String> addPrioritizedJobAsync(StatefulRedisConnection<String, byte[]> connection,
                                                             QueueKeys keys, String customId, String name,
                                                             String jsonData, Map<String, Object> opts, long timestamp, int priority,
                                                             boolean deferParentRelease) {
        String[] redisKeys = keys.getAddPrioritizedJobKeys();
        Map<String, Object> safeOpts = opts != null ? new HashMap<>(opts) : new HashMap<>();
        if (priority > 0 && !safeOpts.containsKey("priority")) {
            safeOpts.put("priority", priority);
        }

        String parentKey = (String) safeOpts.get("parentKey");
        @SuppressWarnings("unchecked")
        Map<String, Object> parent = (Map<String, Object>) safeOpts.get("parent");
        String repeatJobKey = (String) safeOpts.get("repeatJobKey");
        String deduplicationId = (String) safeOpts.get("deduplicationId");

        byte[] packedArgs = BullMsgPack.buildAddJobArgs(
            keys.toKey(""), customId, name, timestamp,
            parentKey, parent, repeatJobKey, deduplicationId, deferParentRelease
        );
        byte[] packedOpts = BullMsgPack.pack(BullMsgPack.encodeOpts(safeOpts));
        byte[] dataBytes = jsonData != null ? jsonData.getBytes(StandardCharsets.UTF_8) : "{}".getBytes(StandardCharsets.UTF_8);

        return scriptManager.evalBinaryAsync(connection, LuaScript.ADD_PRIORITIZED_JOB,
            ScriptOutputType.VALUE, redisKeys, packedArgs, dataBytes, packedOpts)
            .toCompletableFuture()
            .thenApply(res -> parseJobIdResult(res, "addPrioritizedJob"));
    }

    public String addParentJob(StatefulRedisConnection<String, byte[]> connection,
                               QueueKeys keys, String customId, String name,
                               String jsonData, Map<String, Object> opts, long timestamp) {
        return addParentJob(connection, keys, customId, name, jsonData, opts, timestamp, false);
    }

    public String addParentJob(StatefulRedisConnection<String, byte[]> connection,
                               QueueKeys keys, String customId, String name,
                               String jsonData, Map<String, Object> opts, long timestamp,
                               boolean deferParentRelease) {
        String[] redisKeys = keys.getAddParentJobKeys();
        Map<String, Object> safeOpts = opts != null ? opts : Map.of();

        String parentKey = (String) safeOpts.get("parentKey");
        @SuppressWarnings("unchecked")
        Map<String, Object> parent = (Map<String, Object>) safeOpts.get("parent");
        String repeatJobKey = (String) safeOpts.get("repeatJobKey");
        String deduplicationId = (String) safeOpts.get("deduplicationId");

        byte[] packedArgs = BullMsgPack.buildAddJobArgs(
            keys.toKey(""), customId, name, timestamp,
            parentKey, parent, repeatJobKey, deduplicationId, deferParentRelease
        );
        byte[] packedOpts = BullMsgPack.pack(BullMsgPack.encodeOpts(safeOpts));
        byte[] dataBytes = jsonData != null ? jsonData.getBytes(StandardCharsets.UTF_8) : "{}".getBytes(StandardCharsets.UTF_8);

        Object result = scriptManager.evalBinary(connection, LuaScript.ADD_PARENT_JOB,
            ScriptOutputType.VALUE, redisKeys, packedArgs, dataBytes, packedOpts);

        return parseJobIdResult(result, "addParentJob");
    }

    /**
     * Releases a parent job from {@code waiting-children} if it has no remaining pending dependencies.
     * Used after inserting a flow tree with {@code deferParentRelease = true} (BullMQ v6.7+).
     */
    public void releaseParentIfNoPendingDependencies(StatefulRedisConnection<String, byte[]> connection,
                                                       String parentKey, String parentQueuePrefix,
                                                       String parentId, long timestamp) {
        String[] redisKeys = new String[] {
            parentKey,
            parentKey + ":dependencies"
        };
        byte[] queueKeyBytes = parentQueuePrefix.getBytes(StandardCharsets.UTF_8);
        byte[] parentIdBytes = parentId.getBytes(StandardCharsets.UTF_8);
        byte[] tsBytes = String.valueOf(timestamp).getBytes(StandardCharsets.UTF_8);
        scriptManager.evalBinary(connection, LuaScript.RELEASE_PARENT_IF_NO_PENDING_DEPENDENCIES,
            ScriptOutputType.STATUS, redisKeys, queueKeyBytes, parentIdBytes, tsBytes);
    }

    public List<Object> moveToActive(StatefulRedisConnection<String, byte[]> connection,
                                     QueueKeys keys, String token, int lockDurationMs,
                                     Map<String, Object> limiter, String workerName, long timestamp) {
        String[] redisKeys = keys.getMoveToActiveKeys();

        Map<String, Object> workerOpts = new HashMap<>(4);
        workerOpts.put("token", token != null ? token : "0");
        workerOpts.put("lockDuration", lockDurationMs);
        if (limiter != null && !limiter.isEmpty()) {
            workerOpts.put("limiter", limiter);
        }
        if (workerName != null && !workerName.isBlank()) {
            workerOpts.put("name", workerName);
        }

        byte[] prefixBytes = keys.getPrefixBytes();
        byte[] tsBytes = String.valueOf(timestamp).getBytes(StandardCharsets.UTF_8);
        byte[] optsBytes = BullMsgPack.pack(workerOpts);

        return scriptManager.evalBinary(connection, LuaScript.MOVE_TO_ACTIVE,
            ScriptOutputType.MULTI, redisKeys, prefixBytes, tsBytes, optsBytes);
    }

    public List<Object> moveToActive(StatefulRedisConnection<String, byte[]> connection,
                                     QueueKeys keys, byte[] cachedOptsBytes, long timestamp) {
        String[] redisKeys = keys.getMoveToActiveKeys();
        byte[] prefixBytes = keys.getPrefixBytes();
        byte[] tsBytes = String.valueOf(timestamp).getBytes(StandardCharsets.UTF_8);

        return scriptManager.evalBinary(connection, LuaScript.MOVE_TO_ACTIVE,
            ScriptOutputType.MULTI, redisKeys, prefixBytes, tsBytes, cachedOptsBytes);
    }

    public Object moveToFinished(StatefulRedisConnection<String, byte[]> connection,
                                 QueueKeys keys, String jobId, String value,
                                 String propVal, String target, String token,
                                 boolean fetchNext, Map<String, Object> jobOpts) {
        return moveToFinished(connection, keys, jobId, value, propVal, target, token, fetchNext, jobOpts, 30000);
    }

    public Object moveToFinished(StatefulRedisConnection<String, byte[]> connection,
                                 QueueKeys keys, String jobId, String value,
                                 String propVal, String target, String token,
                                 boolean fetchNext, Map<String, Object> jobOpts, int lockDurationMs) {
        String[] redisKeys = keys.getMoveToFinishedKeys(target, jobId);

        long timestamp = System.currentTimeMillis();
        Map<String, Object> packedOpts = new HashMap<>();
        packedOpts.put("token", token != null ? token : "0");
        packedOpts.put("keepJobs", resolveKeepJobs(target, jobOpts));
        packedOpts.put("maxMetricsSize", "");
        packedOpts.put("attempts", (jobOpts != null && jobOpts.get("attempts") != null) ? jobOpts.get("attempts") : 1);
        if (fetchNext) {
            packedOpts.put("lockDuration", lockDurationMs > 0 ? lockDurationMs : 30000);
        }
        if (jobOpts != null) {
            packedOpts.put("fpof", Boolean.TRUE.equals(jobOpts.get("failParentOnFailure")));
            packedOpts.put("cpof", Boolean.TRUE.equals(jobOpts.get("continueParentOnFailure")));
            packedOpts.put("idof", Boolean.TRUE.equals(jobOpts.get("ignoreDependencyOnFailure")));
            packedOpts.put("rdof", Boolean.TRUE.equals(jobOpts.get("removeDependencyOnFailure")));
        }

        byte[] jobIdBytes = jobId.getBytes(StandardCharsets.UTF_8);
        byte[] tsBytes = String.valueOf(timestamp).getBytes(StandardCharsets.UTF_8);
        byte[] propValBytes = toPropValBytes(propVal);
        byte[] valueBytes = (value != null && !value.isEmpty()) ? value.getBytes(StandardCharsets.UTF_8) : EMPTY_BYTES;
        byte[] targetBytes = toTargetBytes(target);
        byte[] fetchNextBytes = fetchNext ? FETCH_NEXT_TRUE_BYTES : EMPTY_BYTES;
        byte[] prefixBytes = keys.getPrefixBytes();
        byte[] optsBytes = BullMsgPack.pack(packedOpts);
        byte[] emptyFieldsBytes = EMPTY_BYTES;

        return scriptManager.evalBinary(connection, LuaScript.MOVE_TO_FINISHED,
            ScriptOutputType.MULTI, redisKeys, jobIdBytes, tsBytes, propValBytes,
            valueBytes, targetBytes, fetchNextBytes, prefixBytes, optsBytes, emptyFieldsBytes);
    }

    public CompletableFuture<Object> moveToFinishedAsync(StatefulRedisConnection<String, byte[]> connection,
                                                         QueueKeys keys, String jobId, String value,
                                                         String propVal, String target, String token,
                                                         boolean fetchNext, Map<String, Object> jobOpts) {
        return moveToFinishedAsync(connection, keys, jobId, value, propVal, target, token, fetchNext, jobOpts, 30000);
    }

    public CompletableFuture<Object> moveToFinishedAsync(StatefulRedisConnection<String, byte[]> connection,
                                                         QueueKeys keys, String jobId, String value,
                                                         String propVal, String target, String token,
                                                         boolean fetchNext, Map<String, Object> jobOpts, int lockDurationMs) {
        String[] redisKeys = keys.getMoveToFinishedKeys(target, jobId);

        long timestamp = System.currentTimeMillis();
        Map<String, Object> packedOpts = new HashMap<>();
        packedOpts.put("token", token != null ? token : "0");
        packedOpts.put("keepJobs", resolveKeepJobs(target, jobOpts));
        packedOpts.put("maxMetricsSize", "");
        packedOpts.put("attempts", (jobOpts != null && jobOpts.get("attempts") != null) ? jobOpts.get("attempts") : 1);
        if (fetchNext) {
            packedOpts.put("lockDuration", lockDurationMs > 0 ? lockDurationMs : 30000);
        }
        if (jobOpts != null) {
            packedOpts.put("fpof", Boolean.TRUE.equals(jobOpts.get("failParentOnFailure")));
            packedOpts.put("cpof", Boolean.TRUE.equals(jobOpts.get("continueParentOnFailure")));
            packedOpts.put("idof", Boolean.TRUE.equals(jobOpts.get("ignoreDependencyOnFailure")));
            packedOpts.put("rdof", Boolean.TRUE.equals(jobOpts.get("removeDependencyOnFailure")));
        }

        byte[] jobIdBytes = jobId.getBytes(StandardCharsets.UTF_8);
        byte[] tsBytes = String.valueOf(timestamp).getBytes(StandardCharsets.UTF_8);
        byte[] propValBytes = toPropValBytes(propVal);
        byte[] valueBytes = (value != null && !value.isEmpty()) ? value.getBytes(StandardCharsets.UTF_8) : EMPTY_BYTES;
        byte[] targetBytes = toTargetBytes(target);
        byte[] fetchNextBytes = fetchNext ? FETCH_NEXT_TRUE_BYTES : EMPTY_BYTES;
        byte[] prefixBytes = keys.getPrefixBytes();
        byte[] optsBytes = BullMsgPack.pack(packedOpts);
        byte[] emptyFieldsBytes = EMPTY_BYTES;

        return scriptManager.evalBinaryAsync(connection, LuaScript.MOVE_TO_FINISHED,
            ScriptOutputType.MULTI, redisKeys, jobIdBytes, tsBytes, propValBytes,
            valueBytes, targetBytes, fetchNextBytes, prefixBytes, optsBytes, emptyFieldsBytes)
            .toCompletableFuture();
    }

    public boolean extendLock(StatefulRedisConnection<String, byte[]> connection,
                              QueueKeys keys, String jobId, String token, int durationMs) {
        String[] redisKeys = new String[] {
            keys.toJobLockKey(jobId),
            keys.getKey("stalled")
        };

        byte[] tokenBytes = token.getBytes(StandardCharsets.UTF_8);
        byte[] durationBytes = String.valueOf(durationMs).getBytes(StandardCharsets.UTF_8);
        byte[] jobIdBytes = jobId.getBytes(StandardCharsets.UTF_8);

        Long result = scriptManager.evalBinary(connection, LuaScript.EXTEND_LOCK,
            ScriptOutputType.INTEGER, redisKeys, tokenBytes, durationBytes, jobIdBytes);

        return result != null && result == 1L;
    }

    public List<String> extendLocks(StatefulRedisConnection<String, byte[]> connection,
                                    QueueKeys keys, List<String> jobIds, List<String> tokens, int durationMs) {
        if (jobIds == null || jobIds.isEmpty()) {
            return List.of();
        }
        String[] redisKeys = keys.getStalledKeyArray();

        byte[] baseKeyBytes = keys.getPrefixBytes();
        byte[] tokensBytes = BullMsgPack.pack(tokens);
        byte[] jobIdsBytes = BullMsgPack.pack(jobIds);
        byte[] durationBytes = String.valueOf(durationMs).getBytes(StandardCharsets.UTF_8);

        List<Object> rawResult = scriptManager.evalBinary(connection, LuaScript.EXTEND_LOCKS,
            ScriptOutputType.MULTI, redisKeys, baseKeyBytes, tokensBytes, jobIdsBytes, durationBytes);

        if (rawResult == null || rawResult.isEmpty()) {
            return List.of();
        }
        List<String> failedJobIds = new ArrayList<>(rawResult.size());
        for (Object item : rawResult) {
            if (item instanceof byte[] bytes) {
                failedJobIds.add(new String(bytes, StandardCharsets.UTF_8));
            } else if (item != null) {
                failedJobIds.add(item.toString());
            }
        }
        return failedJobIds;
    }

    public List<Object> moveStalledJobsToWait(StatefulRedisConnection<String, byte[]> connection,
                                             QueueKeys keys, int maxStalledCount, int stalledIntervalMs) {
        String[] redisKeys = keys.getMoveStalledKeys();

        long timestamp = System.currentTimeMillis();
        byte[] maxStalledBytes = String.valueOf(maxStalledCount).getBytes(StandardCharsets.UTF_8);
        byte[] prefixBytes = keys.getPrefixBytes();
        byte[] tsBytes = String.valueOf(timestamp).getBytes(StandardCharsets.UTF_8);
        byte[] intervalBytes = String.valueOf(stalledIntervalMs).getBytes(StandardCharsets.UTF_8);

        return scriptManager.evalBinary(connection, LuaScript.MOVE_STALLED_JOBS_TO_WAIT,
            ScriptOutputType.MULTI, redisKeys, maxStalledBytes, prefixBytes, tsBytes, intervalBytes);
    }

    public int updateProgress(StatefulRedisConnection<String, byte[]> connection,
                              QueueKeys keys, String jobId, String progressJson) {
        String[] redisKeys = new String[] {
            keys.toJobKey(jobId),
            keys.getKey("events"),
            keys.getKey("meta")
        };

        byte[] jobIdBytes = jobId.getBytes(StandardCharsets.UTF_8);
        byte[] progressBytes = (progressJson != null ? progressJson : "0").getBytes(StandardCharsets.UTF_8);

        Long result = scriptManager.evalBinary(connection, LuaScript.UPDATE_PROGRESS,
            ScriptOutputType.INTEGER, redisKeys, jobIdBytes, progressBytes);

        return result != null ? result.intValue() : -1;
    }

    public int addLog(StatefulRedisConnection<String, byte[]> connection,
                      QueueKeys keys, String jobId, String logRow, int keepLogs) {
        String[] redisKeys = new String[] {
            keys.toJobKey(jobId),
            keys.toJobLogsKey(jobId)
        };

        byte[] jobIdBytes = jobId.getBytes(StandardCharsets.UTF_8);
        byte[] logBytes = (logRow != null ? logRow : "").getBytes(StandardCharsets.UTF_8);
        byte[] keepLogsBytes = (keepLogs > 0 ? String.valueOf(keepLogs) : "").getBytes(StandardCharsets.UTF_8);

        Long result = scriptManager.evalBinary(connection, LuaScript.ADD_LOG,
            ScriptOutputType.INTEGER, redisKeys, jobIdBytes, logBytes, keepLogsBytes);

        return result != null ? result.intValue() : -1;
    }

    public void pause(StatefulRedisConnection<String, byte[]> connection,
                      QueueKeys keys, boolean pause) {
        String[] redisKeys = new String[] {
            keys.getKey(pause ? "wait" : "paused"),
            keys.getKey(pause ? "paused" : "wait"),
            keys.getKey("meta"),
            keys.getKey("prioritized"),
            keys.getKey("events"),
            keys.getKey("delayed"),
            keys.getKey("marker")
        };

        byte[] actionBytes = (pause ? "paused" : "resumed").getBytes(StandardCharsets.UTF_8);
        byte[] emitEventBytes = "1".getBytes(StandardCharsets.UTF_8);

        scriptManager.evalBinary(connection, LuaScript.PAUSE,
            ScriptOutputType.INTEGER, redisKeys, actionBytes, emitEventBytes);
    }

    public Long obliterate(StatefulRedisConnection<String, byte[]> connection,
                           QueueKeys keys, int count, boolean force) {
        String[] redisKeys = new String[] {
            keys.getKey("meta"),
            keys.toKey("")
        };

        byte[] countBytes = String.valueOf(count).getBytes(StandardCharsets.UTF_8);
        byte[] forceBytes = (force ? "1" : "").getBytes(StandardCharsets.UTF_8);

        return scriptManager.evalBinary(connection, LuaScript.OBLITERATE,
            ScriptOutputType.INTEGER, redisKeys, countBytes, forceBytes);
    }

    public Long cleanJobsInSet(StatefulRedisConnection<String, byte[]> connection,
                               QueueKeys keys, String set, long graceMs, int limit) {
        String[] redisKeys = new String[] {
            keys.toKey(set),
            keys.getKey("events"),
            keys.getKey("repeat")
        };

        long timestamp = System.currentTimeMillis();
        byte[] prefixBytes = keys.getPrefixBytes();
        byte[] graceBytes = String.valueOf(timestamp - graceMs).getBytes(StandardCharsets.UTF_8);
        byte[] limitBytes = String.valueOf(limit).getBytes(StandardCharsets.UTF_8);
        byte[] setBytes = set.getBytes(StandardCharsets.UTF_8);

        Object result = scriptManager.evalBinary(connection, LuaScript.CLEAN_JOBS_IN_SET,
            ScriptOutputType.MULTI, redisKeys, prefixBytes, graceBytes, limitBytes, setBytes);

        if (result instanceof List<?> list) {
            return (long) list.size();
        } else if (result instanceof Number n) {
            return n.longValue();
        }
        return 0L;
    }

    private byte[] packFieldsToUpdate(Map<String, Object> fieldsToUpdate) {
        if (fieldsToUpdate == null || fieldsToUpdate.isEmpty()) {
            return new byte[0];
        }
        List<Object> flatList = new ArrayList<>(fieldsToUpdate.size() * 2);
        for (Map.Entry<String, Object> entry : fieldsToUpdate.entrySet()) {
            flatList.add(entry.getKey());
            flatList.add(entry.getValue());
        }
        return BullMsgPack.pack(flatList);
    }

    public Object moveToDelayed(StatefulRedisConnection<String, byte[]> connection,
                                QueueKeys keys, String jobId, String token, long delayMs, boolean skipAttempt,
                                Map<String, Object> fieldsToUpdate) {
        String[] redisKeys = keys.getMoveToDelayedKeys(jobId);

        long now = System.currentTimeMillis();
        byte[] prefixBytes = keys.getPrefixBytes();
        byte[] tsBytes = String.valueOf(now).getBytes(StandardCharsets.UTF_8);
        byte[] jobIdBytes = jobId.getBytes(StandardCharsets.UTF_8);
        byte[] tokenBytes = (token != null && !token.equals("0")) ? token.getBytes(StandardCharsets.UTF_8) : ZERO_BYTES;
        byte[] delayBytes = String.valueOf(delayMs).getBytes(StandardCharsets.UTF_8);
        byte[] skipAttemptBytes = skipAttempt ? ONE_BYTES : ZERO_BYTES;
        byte[] fieldsBytes = packFieldsToUpdate(fieldsToUpdate);
        byte[] fetchNextBytes = EMPTY_BYTES;
        byte[] optsBytes = BullMsgPack.EMPTY_MAP_BYTES;

        return scriptManager.evalBinary(connection, LuaScript.MOVE_TO_DELAYED,
            ScriptOutputType.INTEGER, redisKeys, prefixBytes, tsBytes, jobIdBytes,
            tokenBytes, delayBytes, skipAttemptBytes, fieldsBytes, fetchNextBytes, optsBytes);
    }

    public Object moveToDelayed(StatefulRedisConnection<String, byte[]> connection,
                                QueueKeys keys, String jobId, String token, long delayMs, boolean skipAttempt) {
        return moveToDelayed(connection, keys, jobId, token, delayMs, skipAttempt, null);
    }

    public Object moveToDelayed(StatefulRedisConnection<String, byte[]> connection,
                                QueueKeys keys, String jobId, String token, long delayMs) {
        return moveToDelayed(connection, keys, jobId, token, delayMs, false, null);
    }

    public CompletableFuture<Object> moveToDelayedAsync(StatefulRedisConnection<String, byte[]> connection,
                                                        QueueKeys keys, String jobId, String token, long delayMs, boolean skipAttempt,
                                                        Map<String, Object> fieldsToUpdate) {
        String[] redisKeys = keys.getMoveToDelayedKeys(jobId);

        long now = System.currentTimeMillis();
        byte[] prefixBytes = keys.getPrefixBytes();
        byte[] tsBytes = String.valueOf(now).getBytes(StandardCharsets.UTF_8);
        byte[] jobIdBytes = jobId.getBytes(StandardCharsets.UTF_8);
        byte[] tokenBytes = (token != null && !token.equals("0")) ? token.getBytes(StandardCharsets.UTF_8) : ZERO_BYTES;
        byte[] delayBytes = String.valueOf(delayMs).getBytes(StandardCharsets.UTF_8);
        byte[] skipAttemptBytes = skipAttempt ? ONE_BYTES : ZERO_BYTES;
        byte[] fieldsBytes = packFieldsToUpdate(fieldsToUpdate);
        byte[] fetchNextBytes = EMPTY_BYTES;
        byte[] optsBytes = BullMsgPack.EMPTY_MAP_BYTES;

        return scriptManager.evalBinaryAsync(connection, LuaScript.MOVE_TO_DELAYED,
            ScriptOutputType.INTEGER, redisKeys, prefixBytes, tsBytes, jobIdBytes,
            tokenBytes, delayBytes, skipAttemptBytes, fieldsBytes, fetchNextBytes, optsBytes)
            .toCompletableFuture();
    }

    public int retryJob(StatefulRedisConnection<String, byte[]> connection,
                        QueueKeys keys, String jobId, String token, boolean lifo,
                        Map<String, Object> fieldsToUpdate) {
        String[] redisKeys = keys.getRetryJobKeys(jobId);

        long now = System.currentTimeMillis();
        byte[] prefixBytes = keys.getPrefixBytes();
        byte[] tsBytes = String.valueOf(now).getBytes(StandardCharsets.UTF_8);
        byte[] pushCmdBytes = lifo ? RUSH_RPUSH_BYTES : RUSH_LPUSH_BYTES;
        byte[] jobIdBytes = jobId.getBytes(StandardCharsets.UTF_8);
        byte[] tokenBytes = (token != null && !token.equals("0")) ? token.getBytes(StandardCharsets.UTF_8) : ZERO_BYTES;
        byte[] fieldsBytes = packFieldsToUpdate(fieldsToUpdate);

        Long result = scriptManager.evalBinary(connection, LuaScript.RETRY_JOB,
            ScriptOutputType.INTEGER, redisKeys, prefixBytes, tsBytes, pushCmdBytes,
            jobIdBytes, tokenBytes, fieldsBytes);

        return result != null ? result.intValue() : -1;
    }

    public CompletableFuture<Integer> retryJobAsync(StatefulRedisConnection<String, byte[]> connection,
                                                   QueueKeys keys, String jobId, String token, boolean lifo,
                                                   Map<String, Object> fieldsToUpdate) {
        String[] redisKeys = keys.getRetryJobKeys(jobId);

        long now = System.currentTimeMillis();
        byte[] prefixBytes = keys.getPrefixBytes();
        byte[] tsBytes = String.valueOf(now).getBytes(StandardCharsets.UTF_8);
        byte[] pushCmdBytes = lifo ? RUSH_RPUSH_BYTES : RUSH_LPUSH_BYTES;
        byte[] jobIdBytes = jobId.getBytes(StandardCharsets.UTF_8);
        byte[] tokenBytes = (token != null && !token.equals("0")) ? token.getBytes(StandardCharsets.UTF_8) : ZERO_BYTES;
        byte[] fieldsBytes = packFieldsToUpdate(fieldsToUpdate);

        return scriptManager.evalBinaryAsync(connection, LuaScript.RETRY_JOB,
            ScriptOutputType.INTEGER, redisKeys, prefixBytes, tsBytes, pushCmdBytes,
            jobIdBytes, tokenBytes, fieldsBytes)
            .toCompletableFuture()
            .thenApply(res -> res instanceof Number n ? n.intValue() : -1);
    }

    public int retryJob(StatefulRedisConnection<String, byte[]> connection,
                        QueueKeys keys, String jobId, String token, boolean lifo) {
        return retryJob(connection, keys, jobId, token, lifo, null);
    }

    public int reprocessJob(StatefulRedisConnection<String, byte[]> connection,
                            QueueKeys keys, String jobId, String state, boolean lifo,
                            boolean resetAttemptsMade, boolean resetAttemptsStarted) {
        String stateKey = keys.getKey(state != null ? state : "failed");
        String[] redisKeys = new String[] {
            keys.toJobKey(jobId),
            keys.getKey("events"),
            stateKey,
            keys.getKey("wait"),
            keys.getKey("meta"),
            keys.getKey("active"),
            keys.getKey("marker"),
            keys.getKey("prioritized"),
            keys.getKey("pc")
        };

        String propVal = "failed".equals(state) ? "failedReason" : "returnvalue";
        byte[] jobIdBytes = jobId.getBytes(StandardCharsets.UTF_8);
        byte[] pushCmdBytes = (lifo ? "RPUSH" : "LPUSH").getBytes(StandardCharsets.UTF_8);
        byte[] propValBytes = propVal.getBytes(StandardCharsets.UTF_8);
        byte[] prevStateBytes = (state != null ? state : "failed").getBytes(StandardCharsets.UTF_8);
        byte[] resetAtmBytes = (resetAttemptsMade ? "1" : "0").getBytes(StandardCharsets.UTF_8);
        byte[] resetAtsBytes = (resetAttemptsStarted ? "1" : "0").getBytes(StandardCharsets.UTF_8);

        Long result = scriptManager.evalBinary(connection, LuaScript.REPROCESS_JOB,
            ScriptOutputType.INTEGER, redisKeys, jobIdBytes, pushCmdBytes, propValBytes,
            prevStateBytes, resetAtmBytes, resetAtsBytes);

        return result != null ? result.intValue() : -1;
    }

    public int promote(StatefulRedisConnection<String, byte[]> connection,
                       QueueKeys keys, String jobId) {
        String[] redisKeys = new String[] {
            keys.getKey("delayed"),
            keys.getKey("wait"),
            keys.getKey("paused"),
            keys.getKey("meta"),
            keys.getKey("prioritized"),
            keys.getKey("active"),
            keys.getKey("pc"),
            keys.getKey("events"),
            keys.getKey("marker")
        };

        byte[] prefixBytes = keys.getPrefixBytes();
        byte[] jobIdBytes = jobId.getBytes(StandardCharsets.UTF_8);

        Long result = scriptManager.evalBinary(connection, LuaScript.PROMOTE,
            ScriptOutputType.INTEGER, redisKeys, prefixBytes, jobIdBytes);

        return result != null ? result.intValue() : -1;
    }

    public int changeDelay(StatefulRedisConnection<String, byte[]> connection,
                           QueueKeys keys, String jobId, long delayMs) {
        String[] redisKeys = new String[] {
            keys.getKey("delayed"),
            keys.getKey("meta"),
            keys.getKey("marker"),
            keys.getKey("events")
        };

        long now = System.currentTimeMillis();
        byte[] delayBytes = String.valueOf(delayMs).getBytes(StandardCharsets.UTF_8);
        byte[] tsBytes = String.valueOf(now).getBytes(StandardCharsets.UTF_8);
        byte[] jobIdBytes = jobId.getBytes(StandardCharsets.UTF_8);
        byte[] jobKeyBytes = keys.toJobKey(jobId).getBytes(StandardCharsets.UTF_8);

        Long result = scriptManager.evalBinary(connection, LuaScript.CHANGE_DELAY,
            ScriptOutputType.INTEGER, redisKeys, delayBytes, tsBytes, jobIdBytes, jobKeyBytes);

        return result != null ? result.intValue() : -1;
    }

    public int changePriority(StatefulRedisConnection<String, byte[]> connection,
                              QueueKeys keys, String jobId, int priority, boolean lifo) {
        String[] redisKeys = new String[] {
            keys.getKey("wait"),
            keys.getKey("paused"),
            keys.getKey("meta"),
            keys.getKey("prioritized"),
            keys.getKey("active"),
            keys.getKey("pc"),
            keys.getKey("marker")
        };

        byte[] priorityBytes = String.valueOf(priority).getBytes(StandardCharsets.UTF_8);
        byte[] prefixBytes = keys.getPrefixBytes();
        byte[] jobIdBytes = jobId.getBytes(StandardCharsets.UTF_8);
        byte[] lifoBytes = (lifo ? "1" : "").getBytes(StandardCharsets.UTF_8);

        Long result = scriptManager.evalBinary(connection, LuaScript.CHANGE_PRIORITY,
            ScriptOutputType.INTEGER, redisKeys, priorityBytes, prefixBytes, jobIdBytes, lifoBytes);

        return result != null ? result.intValue() : -1;
    }

    public int removeJob(StatefulRedisConnection<String, byte[]> connection,
                         QueueKeys keys, String jobId, boolean removeChildren) {
        String[] redisKeys = new String[] {
            keys.toJobKey(jobId),
            keys.getKey("repeat")
        };

        byte[] jobIdBytes = jobId.getBytes(StandardCharsets.UTF_8);
        byte[] removeChildrenBytes = (removeChildren ? "1" : "0").getBytes(StandardCharsets.UTF_8);
        byte[] prefixBytes = keys.getPrefixBytes();

        Long result = scriptManager.evalBinary(connection, LuaScript.REMOVE_JOB,
            ScriptOutputType.INTEGER, redisKeys, jobIdBytes, removeChildrenBytes, prefixBytes);

        return result != null ? result.intValue() : 0;
    }

    public int updateData(StatefulRedisConnection<String, byte[]> connection,
                          QueueKeys keys, String jobId, String jsonData) {
        String[] redisKeys = new String[] {
            keys.toJobKey(jobId)
        };

        byte[] dataBytes = (jsonData != null ? jsonData : "{}").getBytes(StandardCharsets.UTF_8);

        Long result = scriptManager.evalBinary(connection, LuaScript.UPDATE_DATA,
            ScriptOutputType.INTEGER, redisKeys, dataBytes);

        return result != null ? result.intValue() : -1;
    }

    public void drain(StatefulRedisConnection<String, byte[]> connection,
                      QueueKeys keys, boolean delayed) {
        String[] redisKeys = new String[] {
            keys.getKey("wait"),
            keys.getKey("paused"),
            keys.getKey("delayed"),
            keys.getKey("prioritized"),
            keys.getKey("repeat")
        };

        byte[] prefixBytes = keys.getPrefixBytes();
        byte[] delayedBytes = (delayed ? "1" : "").getBytes(StandardCharsets.UTF_8);

        scriptManager.evalBinary(connection, LuaScript.DRAIN,
            ScriptOutputType.STATUS, redisKeys, prefixBytes, delayedBytes);
    }

    public String getState(StatefulRedisConnection<String, byte[]> connection,
                           QueueKeys keys, String jobId) {
        String[] redisKeys = new String[] {
            keys.getKey("completed"),
            keys.getKey("failed"),
            keys.getKey("delayed"),
            keys.getKey("active"),
            keys.getKey("wait"),
            keys.getKey("paused"),
            keys.getKey("waiting-children"),
            keys.getKey("prioritized")
        };

        byte[] jobIdBytes = jobId.getBytes(StandardCharsets.UTF_8);

        Object result = scriptManager.evalBinary(connection, LuaScript.GET_STATE,
            ScriptOutputType.STATUS, redisKeys, jobIdBytes);

        if (result instanceof byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        } else if (result != null) {
            return result.toString();
        }
        return "unknown";
    }

    public List<Long> getCounts(StatefulRedisConnection<String, byte[]> connection,
                               QueueKeys keys, String... types) {
        String[] redisKeys = new String[] {
            keys.toKey("")
        };

        byte[][] args = new byte[types.length][];
        for (int i = 0; i < types.length; i++) {
            args[i] = types[i].getBytes(StandardCharsets.UTF_8);
        }

        List<Object> rawList = scriptManager.evalBinary(connection, LuaScript.GET_COUNTS,
            ScriptOutputType.MULTI, redisKeys, args);

        List<Long> counts = new ArrayList<>();
        if (rawList != null) {
            for (Object obj : rawList) {
                if (obj instanceof Number n) {
                    counts.add(n.longValue());
                } else if (obj instanceof byte[] b) {
                    counts.add(Long.parseLong(new String(b, StandardCharsets.UTF_8)));
                } else {
                    counts.add(0L);
                }
            }
        }
        return counts;
    }

    public boolean removeDeduplicationKey(StatefulRedisConnection<String, byte[]> connection,
                                         QueueKeys keys, String deduplicationId, String jobId) {
        String[] redisKeys = new String[] {
            keys.toKey("de:" + deduplicationId)
        };

        byte[] jobIdBytes = (jobId != null ? jobId : "").getBytes(StandardCharsets.UTF_8);

        Long result = scriptManager.evalBinary(connection, LuaScript.REMOVE_DEDUPLICATION_KEY,
            ScriptOutputType.INTEGER, redisKeys, jobIdBytes);

        return result != null && result == 1L;
    }

    public String addJobScheduler(StatefulRedisConnection<String, byte[]> connection,
                                  QueueKeys keys, String jobSchedulerId, long nextMillis,
                                  String jobName, String jsonData, Map<String, Object> opts,
                                  Long every, String pattern, String tz) {
        String[] redisKeys = new String[] {
            keys.getKey("repeat"),
            keys.getKey("delayed"),
            keys.getKey("wait"),
            keys.getKey("paused"),
            keys.getKey("meta"),
            keys.getKey("prioritized"),
            keys.getKey("marker"),
            keys.getKey("id"),
            keys.getKey("events"),
            keys.getKey("pc"),
            keys.getKey("active")
        };

        Map<String, Object> schedulerOpts = new HashMap<>();
        schedulerOpts.put("name", jobName);
        if (every != null) schedulerOpts.put("every", every);
        if (pattern != null && !pattern.isBlank()) schedulerOpts.put("pattern", pattern);
        if (tz != null && !tz.isBlank()) schedulerOpts.put("tz", tz);
        if (opts != null) {
            if (opts.get("limit") != null) schedulerOpts.put("limit", opts.get("limit"));
            if (opts.get("endDate") != null) schedulerOpts.put("endDate", opts.get("endDate"));
            if (opts.get("startDate") != null) schedulerOpts.put("startDate", opts.get("startDate"));
            if (opts.get("offset") != null) schedulerOpts.put("offset", opts.get("offset"));
            if (opts.get("tz") != null && (tz == null || tz.isBlank())) schedulerOpts.put("tz", opts.get("tz"));
            if (opts.get("repeat") instanceof Map<?, ?> repeatMap) {
                if (repeatMap.get("limit") != null) schedulerOpts.put("limit", repeatMap.get("limit"));
                if (repeatMap.get("endDate") != null) schedulerOpts.put("endDate", repeatMap.get("endDate"));
                if (repeatMap.get("startDate") != null) schedulerOpts.put("startDate", repeatMap.get("startDate"));
                if (repeatMap.get("offset") != null) schedulerOpts.put("offset", repeatMap.get("offset"));
                if (repeatMap.get("tz") != null && (tz == null || tz.isBlank())) schedulerOpts.put("tz", repeatMap.get("tz"));
            }
        }

        byte[] nextMillisBytes = String.valueOf(nextMillis).getBytes(StandardCharsets.UTF_8);
        byte[] repeatOptsBytes = BullMsgPack.pack(schedulerOpts);
        byte[] schedulerIdBytes = jobSchedulerId.getBytes(StandardCharsets.UTF_8);
        byte[] dataBytes = (jsonData != null ? jsonData : "{}").getBytes(StandardCharsets.UTF_8);
        byte[] templateOptsBytes = BullMsgPack.pack(opts != null ? BullMsgPack.encodeOpts(opts) : Map.of());
        byte[] delayedOptsBytes = BullMsgPack.pack(opts != null ? BullMsgPack.encodeOpts(opts) : Map.of());
        byte[] nowBytes = String.valueOf(System.currentTimeMillis()).getBytes(StandardCharsets.UTF_8);
        byte[] prefixBytes = keys.getPrefixBytes();
        byte[] producerBytes = "".getBytes(StandardCharsets.UTF_8);

        Object result = scriptManager.evalBinary(connection, LuaScript.ADD_JOB_SCHEDULER,
            ScriptOutputType.MULTI, redisKeys, nextMillisBytes, repeatOptsBytes,
            schedulerIdBytes, dataBytes, templateOptsBytes, delayedOptsBytes,
            nowBytes, prefixBytes, producerBytes);

        if (result instanceof List<?> list && !list.isEmpty()) {
            Object first = list.get(0);
            if (first instanceof Number num && num.longValue() < 0) {
                throw new IllegalStateException("addJobScheduler returned error code: " + num);
            }
            if (first instanceof byte[] bytes) {
                String val = new String(bytes, StandardCharsets.UTF_8);
                if ("-10".equals(val) || "-11".equals(val)) {
                    throw new IllegalStateException("addJobScheduler returned error code: " + val);
                }
                return val;
            }
            if (first != null) {
                String val = first.toString();
                if ("-10".equals(val) || "-11".equals(val)) {
                    throw new IllegalStateException("addJobScheduler returned error code: " + val);
                }
                return val;
            }
            return null;
        }
        return parseJobIdResult(result, "addJobScheduler");
    }

    public int removeJobScheduler(StatefulRedisConnection<String, byte[]> connection,
                                  QueueKeys keys, String jobSchedulerId) {
        String[] redisKeys = new String[] {
            keys.getKey("repeat"),
            keys.getKey("delayed"),
            keys.getKey("events")
        };

        byte[] schedulerIdBytes = jobSchedulerId.getBytes(StandardCharsets.UTF_8);
        byte[] prefixBytes = keys.getPrefixBytes();

        Long result = scriptManager.evalBinary(connection, LuaScript.REMOVE_JOB_SCHEDULER,
            ScriptOutputType.INTEGER, redisKeys, schedulerIdBytes, prefixBytes);

        return result != null ? result.intValue() : 1;
    }

    public Long moveJobsToWait(StatefulRedisConnection<String, byte[]> connection,
                               QueueKeys keys, String state, int count, Long timestamp) {
        String[] redisKeys = new String[] {
            keys.toKey(""),
            keys.getKey("events"),
            keys.getKey(state),
            keys.getKey("wait"),
            keys.getKey("paused"),
            keys.getKey("meta"),
            keys.getKey("active"),
            keys.getKey("marker")
        };

        byte[] countBytes = String.valueOf(count).getBytes(StandardCharsets.UTF_8);
        byte[] tsBytes = String.valueOf(timestamp != null ? timestamp : System.currentTimeMillis()).getBytes(StandardCharsets.UTF_8);
        byte[] stateBytes = state.getBytes(StandardCharsets.UTF_8);

        return scriptManager.evalBinary(connection, LuaScript.MOVE_JOBS_TO_WAIT,
            ScriptOutputType.INTEGER, redisKeys, countBytes, tsBytes, stateBytes);
    }

    public List<Long> getCountsPerPriority(StatefulRedisConnection<String, byte[]> connection,
                                           QueueKeys keys, int... priorities) {
        String[] redisKeys = new String[] {
            keys.getKey("wait"),
            keys.getKey("prioritized")
        };

        byte[][] args = new byte[priorities.length][];
        for (int i = 0; i < priorities.length; i++) {
            args[i] = String.valueOf(priorities[i]).getBytes(StandardCharsets.UTF_8);
        }

        List<Object> rawList = scriptManager.evalBinary(connection, LuaScript.GET_COUNTS_PER_PRIORITY,
            ScriptOutputType.MULTI, redisKeys, args);

        List<Long> counts = new ArrayList<>();
        if (rawList != null) {
            for (Object obj : rawList) {
                if (obj instanceof Number n) {
                    counts.add(n.longValue());
                } else if (obj instanceof byte[] b) {
                    counts.add(Long.parseLong(new String(b, StandardCharsets.UTF_8)));
                } else {
                    counts.add(0L);
                }
            }
        }
        return counts;
    }

    public List<List<String>> getRanges(StatefulRedisConnection<String, byte[]> connection,
                                        QueueKeys keys, long start, long end, boolean asc, String... states) {
        String[] redisKeys = new String[] {
            keys.toKey("")
        };

        byte[][] args = new byte[3 + states.length][];
        args[0] = String.valueOf(start).getBytes(StandardCharsets.UTF_8);
        args[1] = String.valueOf(end).getBytes(StandardCharsets.UTF_8);
        args[2] = (asc ? "1" : "0").getBytes(StandardCharsets.UTF_8);
        for (int i = 0; i < states.length; i++) {
            args[3 + i] = states[i].getBytes(StandardCharsets.UTF_8);
        }

        List<Object> rawList = scriptManager.evalBinary(connection, LuaScript.GET_RANGES,
            ScriptOutputType.MULTI, redisKeys, args);

        List<List<String>> results = new ArrayList<>();
        if (rawList != null) {
            for (Object item : rawList) {
                List<String> subList = new ArrayList<>();
                if (item instanceof List<?> list) {
                    for (Object elem : list) {
                        if (elem instanceof byte[] b) {
                            subList.add(new String(b, StandardCharsets.UTF_8));
                        } else if (elem != null) {
                            subList.add(elem.toString());
                        }
                    }
                }
                results.add(subList);
            }
        }
        return results;
    }

    public List<Long> getDependencyCounts(StatefulRedisConnection<String, byte[]> connection,
                                          QueueKeys keys, String jobId, String... types) {
        String jobKey = keys.toJobKey(jobId);
        String[] redisKeys = new String[] {
            jobKey + ":processed",
            jobKey + ":dependencies",
            jobKey + ":failed",
            jobKey + ":unsuccessful"
        };

        byte[][] args = new byte[types.length][];
        for (int i = 0; i < types.length; i++) {
            args[i] = types[i].getBytes(StandardCharsets.UTF_8);
        }

        List<Object> rawList = scriptManager.evalBinary(connection, LuaScript.GET_DEPENDENCY_COUNTS,
            ScriptOutputType.MULTI, redisKeys, args);

        List<Long> counts = new ArrayList<>();
        if (rawList != null) {
            for (Object obj : rawList) {
                if (obj instanceof Number n) {
                    counts.add(n.longValue());
                } else if (obj instanceof byte[] b) {
                    counts.add(Long.parseLong(new String(b, StandardCharsets.UTF_8)));
                } else {
                    counts.add(0L);
                }
            }
        }
        return counts;
    }

    public boolean removeChildDependency(StatefulRedisConnection<String, byte[]> connection,
                                         QueueKeys keys, String jobId, String parentKey) {
        String[] redisKeys = new String[] {
            keys.toKey("")
        };

        byte[] jobKeyBytes = keys.toJobKey(jobId).getBytes(StandardCharsets.UTF_8);
        byte[] parentKeyBytes = parentKey.getBytes(StandardCharsets.UTF_8);

        Long result = scriptManager.evalBinary(connection, LuaScript.REMOVE_CHILD_DEPENDENCY,
            ScriptOutputType.INTEGER, redisKeys, jobKeyBytes, parentKeyBytes);

        return result != null && result == 0L;
    }

    public void removeUnprocessedChildren(StatefulRedisConnection<String, byte[]> connection,
                                          QueueKeys keys, String jobId) {
        String[] redisKeys = new String[] {
            keys.toJobKey(jobId),
            keys.getKey("meta")
        };

        byte[] prefixBytes = keys.getPrefixBytes();
        byte[] jobIdBytes = jobId.getBytes(StandardCharsets.UTF_8);

        scriptManager.evalBinary(connection, LuaScript.REMOVE_UNPROCESSED_CHILDREN,
            ScriptOutputType.STATUS, redisKeys, prefixBytes, jobIdBytes);
    }

    public List<Object> getJobScheduler(StatefulRedisConnection<String, byte[]> connection,
                                        QueueKeys keys, String jobSchedulerId) {
        String[] redisKeys = new String[] {
            keys.getKey("repeat")
        };

        byte[] schedulerIdBytes = jobSchedulerId.getBytes(StandardCharsets.UTF_8);

        return scriptManager.evalBinary(connection, LuaScript.GET_JOB_SCHEDULER,
            ScriptOutputType.MULTI, redisKeys, schedulerIdBytes);
    }

    public boolean isMaxed(StatefulRedisConnection<String, byte[]> connection,
                           QueueKeys keys) {
        String[] redisKeys = new String[] {
            keys.getKey("meta"),
            keys.getKey("active")
        };

        Long result = scriptManager.evalBinary(connection, LuaScript.IS_MAXED,
            ScriptOutputType.INTEGER, redisKeys);

        return result != null && result == 1L;
    }

    public Long removeOrphanedJobs(StatefulRedisConnection<String, byte[]> connection,
                                   QueueKeys keys, List<String> candidateJobIds) {
        if (candidateJobIds == null || candidateJobIds.isEmpty()) {
            return 0L;
        }
        // Protect live virtual-group jobs (waiting, prioritized, delayed) from being treated as orphans
        var sync = connection.sync();
        List<String> filteredCandidates = new ArrayList<>(candidateJobIds.size());
        String groupKeyField = "groupKey";
        String groupsDelayedKey = keys.getKey("groups:delayed");
        for (String candidateId : candidateJobIds) {
            if (candidateId == null || candidateId.isBlank()) {
                continue;
            }
            String jobKey = keys.toJobKey(candidateId);
            if (Boolean.FALSE.equals(sync.exists(jobKey) > 0)) {
                continue;
            }
            byte[] groupBytes = sync.hget(jobKey, groupKeyField);
            if (groupBytes != null && groupBytes.length > 0) {
                String gid = new String(groupBytes, StandardCharsets.UTF_8);
                if (!gid.isBlank()) {
                    byte[] candidateBytes = candidateId.getBytes(StandardCharsets.UTF_8);
                    Long inWait = sync.lpos(keys.toKey("groups:" + gid), candidateBytes);
                    Double inPrio = sync.zscore(keys.toKey("groups:" + gid + ":prioritized"), candidateBytes);
                    Double inDelayed = sync.zscore(groupsDelayedKey, candidateBytes);
                    if (inWait != null || inPrio != null || inDelayed != null) {
                        continue;
                    }
                }
            }
            filteredCandidates.add(candidateId);
        }
        if (filteredCandidates.isEmpty()) {
            return 0L;
        }
        String[] redisKeys = keys.getToKeyEmptyArray();
        int candidateCount = filteredCandidates.size();
        byte[][] args = new byte[ORPHAN_STATE_SUFFIX_BYTES.length + ORPHAN_SUBKEY_SUFFIX_BYTES.length + candidateCount][];
        System.arraycopy(ORPHAN_STATE_SUFFIX_BYTES, 0, args, 0, ORPHAN_STATE_SUFFIX_BYTES.length);
        System.arraycopy(ORPHAN_SUBKEY_SUFFIX_BYTES, 0, args, ORPHAN_STATE_SUFFIX_BYTES.length, ORPHAN_SUBKEY_SUFFIX_BYTES.length);
        int offset = ORPHAN_STATE_SUFFIX_BYTES.length + ORPHAN_SUBKEY_SUFFIX_BYTES.length;
        for (int i = 0; i < candidateCount; i++) {
            args[offset + i] = filteredCandidates.get(i).getBytes(StandardCharsets.UTF_8);
        }

        return scriptManager.evalBinary(connection, LuaScript.REMOVE_ORPHANED_JOBS,
            ScriptOutputType.INTEGER, redisKeys, args);
    }

    private String parseJobIdResult(Object result, String commandName) {
        if (result instanceof byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        } else if (result instanceof Long num) {
            if (num < 0) {
                throw new IllegalStateException(commandName + " returned error code: " + num);
            }
            return String.valueOf(num);
        } else if (result != null) {
            return result.toString();
        }
        return null;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> resolveKeepJobs(String target, Map<String, Object> jobOpts) {
        if (jobOpts == null) {
            return Map.of("count", -1);
        }
        Object conf = "completed".equals(target) ? jobOpts.get("removeOnComplete") : jobOpts.get("removeOnFail");
        if (conf == null) {
            return Map.of("count", -1);
        }
        if (Boolean.TRUE.equals(conf)) {
            return Map.of("count", 0);
        }
        if (Boolean.FALSE.equals(conf)) {
            return Map.of("count", -1);
        }
        if (conf instanceof Number num) {
            return Map.of("count", num.intValue());
        }
        if (conf instanceof Map<?, ?> map) {
            Map<String, Object> result = new HashMap<>();
            map.forEach((k, v) -> result.put(String.valueOf(k), v));
            if (!result.containsKey("count") && !result.containsKey("age")) {
                result.put("count", -1);
            }
            return result;
        }
        return Map.of("count", -1);
    }

    @SuppressWarnings("unchecked")
    public List<Object> isFinished(StatefulRedisConnection<String, byte[]> connection,
                                  QueueKeys keys, String jobId, boolean fetchValue) {
        String[] redisKeys = new String[] {
            keys.getKey("completed"),
            keys.getKey("failed"),
            keys.toJobKey(jobId)
        };
        byte[] jobIdBytes = jobId.getBytes(StandardCharsets.UTF_8);
        byte[] fetchValueBytes = (fetchValue ? "1" : "0").getBytes(StandardCharsets.UTF_8);

        Object res = scriptManager.evalBinary(connection, LuaScript.IS_FINISHED,
            ScriptOutputType.MULTI, redisKeys, jobIdBytes, fetchValueBytes);
        if (res instanceof List<?> list) {
            return (List<Object>) list;
        } else if (res instanceof Number num) {
            return List.of(num);
        }
        return List.of();
    }

    public int moveToWaitingChildren(StatefulRedisConnection<String, byte[]> connection,
                                     QueueKeys keys, String jobId, String token,
                                     String childKey, long timestamp) {
        String[] redisKeys = new String[] {
            keys.getKey("active"),
            keys.getKey("waiting-children"),
            keys.toJobKey(jobId),
            keys.toJobKey(jobId) + ":dependencies",
            keys.toJobKey(jobId) + ":unsuccessful",
            keys.getKey("stalled"),
            keys.getKey("events")
        };
        byte[] tokenBytes = (token != null ? token : "0").getBytes(StandardCharsets.UTF_8);
        byte[] childKeyBytes = (childKey != null ? childKey : "").getBytes(StandardCharsets.UTF_8);
        byte[] tsBytes = String.valueOf(timestamp).getBytes(StandardCharsets.UTF_8);
        byte[] jobIdBytes = jobId.getBytes(StandardCharsets.UTF_8);
        byte[] prefixBytes = keys.getPrefixBytes();

        Long result = scriptManager.evalBinary(connection, LuaScript.MOVE_TO_WAITING_CHILDREN,
            ScriptOutputType.INTEGER, redisKeys, tokenBytes, childKeyBytes, tsBytes, jobIdBytes, prefixBytes);

        return result != null ? result.intValue() : -1;
    }

    public boolean releaseLock(StatefulRedisConnection<String, byte[]> connection,
                               QueueKeys keys, String jobId, String token) {
        String[] redisKeys = new String[] {
            keys.toJobLockKey(jobId)
        };
        byte[] tokenBytes = token.getBytes(StandardCharsets.UTF_8);

        Long result = scriptManager.evalBinary(connection, LuaScript.RELEASE_LOCK,
            ScriptOutputType.INTEGER, redisKeys, tokenBytes);

        return result != null && result == 1L;
    }

    public int moveJobFromActiveToWait(StatefulRedisConnection<String, byte[]> connection,
                                       QueueKeys keys, String jobId, String token) {
        String[] redisKeys = keys.getMoveJobFromActiveToWaitKeys();
        byte[] jobIdBytes = jobId.getBytes(StandardCharsets.UTF_8);
        byte[] tokenBytes = (token != null && !token.equals("0")) ? token.getBytes(StandardCharsets.UTF_8) : ZERO_BYTES;
        byte[] jobKeyBytes = keys.toJobKey(jobId).getBytes(StandardCharsets.UTF_8);

        Long result = scriptManager.evalBinary(connection, LuaScript.MOVE_JOB_FROM_ACTIVE_TO_WAIT,
            ScriptOutputType.INTEGER, redisKeys, jobIdBytes, tokenBytes, jobKeyBytes);

        return result != null ? result.intValue() : 0;
    }

    public int saveStacktrace(StatefulRedisConnection<String, byte[]> connection,
                              QueueKeys keys, String jobId, String stacktrace, String failedReason) {
        String[] redisKeys = new String[] {
            keys.toJobKey(jobId)
        };
        byte[] stackBytes = (stacktrace != null ? stacktrace : "").getBytes(StandardCharsets.UTF_8);
        byte[] reasonBytes = (failedReason != null ? failedReason : "").getBytes(StandardCharsets.UTF_8);

        Long result = scriptManager.evalBinary(connection, LuaScript.SAVE_STACKTRACE,
            ScriptOutputType.INTEGER, redisKeys, stackBytes, reasonBytes);

        return result != null ? result.intValue() : -1;
    }

    public CompletableFuture<Integer> saveStacktraceAsync(StatefulRedisConnection<String, byte[]> connection,
                                                          QueueKeys keys, String jobId, String stacktrace, String failedReason) {
        String[] redisKeys = new String[] {
            keys.toJobKey(jobId)
        };
        byte[] stackBytes = (stacktrace != null ? stacktrace : "").getBytes(StandardCharsets.UTF_8);
        byte[] reasonBytes = (failedReason != null ? failedReason : "").getBytes(StandardCharsets.UTF_8);

        return scriptManager.evalBinaryAsync(connection, LuaScript.SAVE_STACKTRACE,
            ScriptOutputType.INTEGER, redisKeys, stackBytes, reasonBytes)
            .thenApply(result -> result != null ? ((Number) result).intValue() : -1);
    }

    public String updateJobScheduler(StatefulRedisConnection<String, byte[]> connection,
                                     QueueKeys keys, String jobSchedulerId, long nextMillis,
                                     String jsonData, Map<String, Object> opts, long timestamp) {
        Double prevScore = connection.sync().zscore(keys.getKey("repeat"), jobSchedulerId.getBytes(StandardCharsets.UTF_8));
        String currentJobId = prevScore != null
                ? "repeat:" + jobSchedulerId + ":" + prevScore.longValue()
                : "";
        return updateJobScheduler(connection, keys, jobSchedulerId, nextMillis, jsonData, opts, timestamp, currentJobId);
    }

    public String updateJobScheduler(StatefulRedisConnection<String, byte[]> connection,
                                     QueueKeys keys, String jobSchedulerId, long nextMillis,
                                     String jsonData, Map<String, Object> opts, long timestamp,
                                     String currentJobId) {
        String[] redisKeys = new String[] {
            keys.getKey("repeat"),
            keys.getKey("delayed"),
            keys.getKey("wait"),
            keys.getKey("paused"),
            keys.getKey("meta"),
            keys.getKey("prioritized"),
            keys.getKey("marker"),
            keys.getKey("id"),
            keys.getKey("events"),
            keys.getKey("pc"),
            keys.toKey("repeat:" + jobSchedulerId),
            keys.getKey("active")
        };
        byte[] nextMillisBytes = String.valueOf(nextMillis).getBytes(StandardCharsets.UTF_8);
        byte[] schedulerIdBytes = jobSchedulerId.getBytes(StandardCharsets.UTF_8);
        byte[] dataBytes = jsonData != null ? jsonData.getBytes(StandardCharsets.UTF_8) : "{}".getBytes(StandardCharsets.UTF_8);
        byte[] packedOpts = BullMsgPack.pack(BullMsgPack.encodeOpts(opts != null ? opts : Map.of()));
        byte[] tsBytes = String.valueOf(timestamp).getBytes(StandardCharsets.UTF_8);
        byte[] prefixBytes = keys.getPrefixBytes();
        byte[] producerIdBytes = (currentJobId != null ? currentJobId : "").getBytes(StandardCharsets.UTF_8);

        Object result = scriptManager.evalBinary(connection, LuaScript.UPDATE_JOB_SCHEDULER,
            ScriptOutputType.VALUE, redisKeys, nextMillisBytes, schedulerIdBytes, dataBytes, packedOpts, tsBytes, prefixBytes, producerIdBytes);

        return parseJobIdResult(result, "updateJobScheduler");
    }

    @SuppressWarnings("unchecked")
    public List<Object> getJobs(StatefulRedisConnection<String, byte[]> connection,
                                QueueKeys keys, int start, int end, boolean asc,
                                int maxIterations, String... states) {
        String[] redisKeys = new String[] {
            keys.toKey("")
        };
        byte[][] args = new byte[4 + states.length][];
        args[0] = String.valueOf(start).getBytes(StandardCharsets.UTF_8);
        args[1] = String.valueOf(end).getBytes(StandardCharsets.UTF_8);
        args[2] = (asc ? "1" : "0").getBytes(StandardCharsets.UTF_8);
        args[3] = String.valueOf(maxIterations > 0 ? maxIterations : 1000).getBytes(StandardCharsets.UTF_8);
        for (int i = 0; i < states.length; i++) {
            args[4 + i] = states[i].getBytes(StandardCharsets.UTF_8);
        }

        Object result = scriptManager.evalBinary(connection, LuaScript.GET_JOBS,
            ScriptOutputType.MULTI, redisKeys, args);

        return result instanceof List<?> list ? (List<Object>) list : List.of();
    }

    @SuppressWarnings("unchecked")
    public List<Object> paginate(StatefulRedisConnection<String, byte[]> connection,
                                 String targetKey, int pageStart, int pageEnd,
                                 String cursor, int offset, int maxIterations, boolean fetchJobs) {
        String[] redisKeys = new String[] { targetKey };
        byte[][] args = fetchJobs
            ? new byte[][] {
                String.valueOf(pageStart).getBytes(StandardCharsets.UTF_8),
                String.valueOf(pageEnd).getBytes(StandardCharsets.UTF_8),
                (cursor != null ? cursor : "0").getBytes(StandardCharsets.UTF_8),
                String.valueOf(offset).getBytes(StandardCharsets.UTF_8),
                String.valueOf(maxIterations > 0 ? maxIterations : 100).getBytes(StandardCharsets.UTF_8),
                ONE_BYTES
            }
            : new byte[][] {
                String.valueOf(pageStart).getBytes(StandardCharsets.UTF_8),
                String.valueOf(pageEnd).getBytes(StandardCharsets.UTF_8),
                (cursor != null ? cursor : "0").getBytes(StandardCharsets.UTF_8),
                String.valueOf(offset).getBytes(StandardCharsets.UTF_8),
                String.valueOf(maxIterations > 0 ? maxIterations : 100).getBytes(StandardCharsets.UTF_8)
            };
        Object result = scriptManager.evalBinary(connection, LuaScript.PAGINATE,
            ScriptOutputType.MULTI, redisKeys, args);

        return result instanceof List<?> list ? (List<Object>) list : List.of();
    }

    @SuppressWarnings("unchecked")
    public List<Object> getMetrics(StatefulRedisConnection<String, byte[]> connection,
                                   QueueKeys keys, String type, int start, int end) {
        String[] redisKeys = new String[] {
            keys.getKey("metrics:" + type),
            keys.getKey("metrics:" + type + ":data")
        };
        byte[] startBytes = String.valueOf(start).getBytes(StandardCharsets.UTF_8);
        byte[] endBytes = String.valueOf(end).getBytes(StandardCharsets.UTF_8);

        Object result = scriptManager.evalBinary(connection, LuaScript.GET_METRICS,
            ScriptOutputType.MULTI, redisKeys, startBytes, endBytes);

        return result instanceof List<?> list ? (List<Object>) list : List.of();
    }

    public Long getRateLimitTtl(StatefulRedisConnection<String, byte[]> connection,
                                QueueKeys keys, int maxJobs) {
        String[] redisKeys = new String[] {
            keys.getKey("limiter"),
            keys.getKey("meta")
        };
        byte[] maxBytes = String.valueOf(maxJobs).getBytes(StandardCharsets.UTF_8);

        return scriptManager.evalBinary(connection, LuaScript.GET_RATE_LIMIT_TTL,
            ScriptOutputType.INTEGER, redisKeys, maxBytes);
    }

    public String getStateV2(StatefulRedisConnection<String, byte[]> connection,
                             QueueKeys keys, String jobId) {
        String[] redisKeys = new String[] {
            keys.getKey("completed"),
            keys.getKey("failed"),
            keys.getKey("delayed"),
            keys.getKey("active"),
            keys.getKey("wait"),
            keys.getKey("paused"),
            keys.getKey("waiting-children"),
            keys.getKey("prioritized")
        };
        byte[] jobIdBytes = jobId.getBytes(StandardCharsets.UTF_8);

        Object result = scriptManager.evalBinary(connection, LuaScript.GET_STATE_V2,
            ScriptOutputType.STATUS, redisKeys, jobIdBytes);

        if (result instanceof byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        } else if (result != null) {
            return result.toString();
        }
        return "unknown";
    }

    public boolean isJobInList(StatefulRedisConnection<String, byte[]> connection,
                               String listKey, String jobId) {
        String[] redisKeys = new String[] { listKey };
        byte[] jobIdBytes = jobId.getBytes(StandardCharsets.UTF_8);

        Long result = scriptManager.evalBinary(connection, LuaScript.IS_JOB_IN_LIST,
            ScriptOutputType.INTEGER, redisKeys, jobIdBytes);

        return result != null && result == 1L;
    }

    public LuaScriptManager getScriptManager() {
        return scriptManager;
    }
}

package io.oxmq.lua;

import io.lettuce.core.RedisException;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.oxmq.client.QueueKeys;
import io.oxmq.exception.GroupMaxSizeExceededException;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/**
 * High-performance Java bridge for invoking OxMQ Extension Lua scripts (Apache 2.0).
 * Encapsulates Redis key schemas and serialization for virtual queue groups and batch dequeue.
 */
public class ExtensionScripts {

    private final LuaScriptManager scriptManager;
    private static final byte[] EMPTY_BYTES = new byte[0];
    private static final byte[] ZERO_BYTES = "0".getBytes(StandardCharsets.UTF_8);
    private static final byte[] DEFAULT_JSON_BYTES = "{}".getBytes(StandardCharsets.UTF_8);

    public ExtensionScripts(LuaScriptManager scriptManager) {
        this.scriptManager = scriptManager;
    }

    public LuaScriptManager getScriptManager() {
        return scriptManager;
    }

    private static byte[] utf8(String value) {
        return (value != null && !value.isEmpty()) ? value.getBytes(StandardCharsets.UTF_8) : EMPTY_BYTES;
    }

    private static byte[] jsonOrDefault(String value) {
        return (value != null && !value.isEmpty()) ? value.getBytes(StandardCharsets.UTF_8) : DEFAULT_JSON_BYTES;
    }

    private static byte[] num(long value) {
        return value == 0L ? ZERO_BYTES : String.valueOf(value).getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Enqueues a job into a virtual group (no dedup TTL, no delay, default event trimming).
     */
    public String addGroupJob(StatefulRedisConnection<String, byte[]> connection,
                              QueueKeys keys, String customJobId, String jobName,
                              String jsonData, String optsJson, String groupId,
                              long maxSize, int priority, String deduplicationId,
                              long timestamp) {
        return addGroupJob(connection, keys, customJobId, jobName, jsonData, optsJson,
                groupId, maxSize, priority, deduplicationId, 0L, 0L, 0L, timestamp);
    }

    /**
     * Enqueues a job into a virtual group with full support for dedup TTL, event trimming, and delays.
     */
    public String addGroupJob(StatefulRedisConnection<String, byte[]> connection,
                              QueueKeys keys, String customJobId, String jobName,
                              String jsonData, String optsJson, String groupId,
                              long maxSize, int priority, String deduplicationId,
                              long deduplicationTtlMs, long maxLenEvents, long delayMs,
                              long timestamp) {
        String[] redisKeys = keys.getAddGroupJobKeys(groupId);

        try {
            Object result = scriptManager.evalBinary(connection, ExtensionLuaScript.ADD_GROUP_JOB,
                    ScriptOutputType.VALUE, redisKeys,
                    keys.getPrefixBytes(), utf8(customJobId), utf8(jobName), num(timestamp),
                    jsonOrDefault(jsonData), jsonOrDefault(optsJson), utf8(groupId),
                    num(maxSize), num(priority), utf8(deduplicationId),
                    num(Math.max(0L, deduplicationTtlMs)), num(Math.max(0L, maxLenEvents)),
                    num(Math.max(0L, delayMs)));

            if (result instanceof byte[] b) {
                return new String(b, StandardCharsets.UTF_8);
            }
            return result != null ? result.toString() : null;
        } catch (RedisException e) {
            if (e.getMessage() != null && e.getMessage().contains("GROUP_MAX_SIZE_EXCEEDED")) {
                throw new GroupMaxSizeExceededException(groupId, maxSize);
            }
            throw e;
        }
    }

    public CompletableFuture<String> addGroupJobAsync(StatefulRedisConnection<String, byte[]> connection,
                                                      QueueKeys keys, String customJobId, String jobName,
                                                      String jsonData, String optsJson, String groupId,
                                                      long maxSize, int priority, String deduplicationId,
                                                      long timestamp) {
        return addGroupJobAsync(connection, keys, customJobId, jobName, jsonData, optsJson,
                groupId, maxSize, priority, deduplicationId, 0L, 0L, 0L, timestamp);
    }

    public CompletableFuture<String> addGroupJobAsync(StatefulRedisConnection<String, byte[]> connection,
                                                      QueueKeys keys, String customJobId, String jobName,
                                                      String jsonData, String optsJson, String groupId,
                                                      long maxSize, int priority, String deduplicationId,
                                                      long deduplicationTtlMs, long maxLenEvents, long delayMs,
                                                      long timestamp) {
        String[] redisKeys = keys.getAddGroupJobKeys(groupId);

        return scriptManager.evalBinaryAsync(connection, ExtensionLuaScript.ADD_GROUP_JOB,
                ScriptOutputType.VALUE, redisKeys,
                keys.getPrefixBytes(), utf8(customJobId), utf8(jobName), num(timestamp),
                jsonOrDefault(jsonData), jsonOrDefault(optsJson), utf8(groupId),
                num(maxSize), num(priority), utf8(deduplicationId),
                num(Math.max(0L, deduplicationTtlMs)), num(Math.max(0L, maxLenEvents)),
                num(Math.max(0L, delayMs)))
                .toCompletableFuture()
                .handle((result, ex) -> {
                    if (ex != null) {
                        Throwable cause = ex.getCause() != null ? ex.getCause() : ex;
                        if (cause.getMessage() != null && cause.getMessage().contains("GROUP_MAX_SIZE_EXCEEDED")) {
                            throw new GroupMaxSizeExceededException(groupId, maxSize);
                        }
                        if (cause instanceof RuntimeException re) {
                            throw re;
                        }
                        throw new CompletionException(cause);
                    }
                    if (result instanceof byte[] b) {
                        return new String(b, StandardCharsets.UTF_8);
                    }
                    return result != null ? result.toString() : null;
                });
    }

    /**
     * Pops the next available job across virtual groups using fair round-robin scheduling.
     */
    public List<Object> moveToActiveGroup(StatefulRedisConnection<String, byte[]> connection,
                                          QueueKeys keys, String workerId,
                                          long lockDurationMs, int maxGroupConcurrency,
                                          long nowTimestamp) {
        return moveToActiveGroup(connection, keys, workerId, lockDurationMs, maxGroupConcurrency, nowTimestamp, 0L);
    }

    public List<Object> moveToActiveGroup(StatefulRedisConnection<String, byte[]> connection,
                                          QueueKeys keys, String workerId,
                                          long lockDurationMs, int maxGroupConcurrency,
                                          long nowTimestamp, long maxLenEvents) {
        String[] redisKeys = keys.getMoveToActiveGroupKeys();

        return scriptManager.evalBinary(connection, ExtensionLuaScript.MOVE_TO_ACTIVE_GROUP,
                ScriptOutputType.MULTI, redisKeys,
                keys.getPrefixBytes(), utf8(workerId), num(lockDurationMs),
                num(maxGroupConcurrency), num(nowTimestamp), num(Math.max(0L, maxLenEvents)));
    }

    /**
     * Pops a batch of jobs with strict Group Affinity (all jobs from the exact same group).
     */
    public List<Object> moveToActiveBatchGroup(StatefulRedisConnection<String, byte[]> connection,
                                               QueueKeys keys, String workerId,
                                               long lockDurationMs, int maxBatchSize,
                                               int maxGroupConcurrency, long nowTimestamp) {
        return moveToActiveBatchGroup(connection, keys, workerId, lockDurationMs, maxBatchSize,
                maxGroupConcurrency, nowTimestamp, 0L);
    }

    public List<Object> moveToActiveBatchGroup(StatefulRedisConnection<String, byte[]> connection,
                                               QueueKeys keys, String workerId,
                                               long lockDurationMs, int maxBatchSize,
                                               int maxGroupConcurrency, long nowTimestamp, long maxLenEvents) {
        String[] redisKeys = new String[] {
            keys.toKey("groups:waiting"),
            keys.toKey("groups:active:count"),
            keys.toKey("groups:paused"),
            keys.toKey("groups:limited"),
            keys.toKey("groups:maxed"),
            keys.getKey("active"),
            keys.getKey("events"),
            keys.getKey("meta")
        };

        return scriptManager.evalBinary(connection, ExtensionLuaScript.MOVE_TO_ACTIVE_BATCH_GROUP,
                ScriptOutputType.MULTI, redisKeys,
                keys.getPrefixBytes(), utf8(workerId), num(lockDurationMs),
                num(maxBatchSize), num(maxGroupConcurrency), num(nowTimestamp),
                num(Math.max(0L, maxLenEvents)));
    }

    /**
     * Atomically pops a batch of standard jobs (prioritized first, then FIFO wait list).
     */
    public List<Object> moveToActiveBatch(StatefulRedisConnection<String, byte[]> connection,
                                          QueueKeys keys, String workerId, long lockDurationMs,
                                          int maxBatchSize, long nowTimestamp) {
        return moveToActiveBatch(connection, keys, workerId, lockDurationMs, maxBatchSize, nowTimestamp, 0L);
    }

    public List<Object> moveToActiveBatch(StatefulRedisConnection<String, byte[]> connection,
                                          QueueKeys keys, String workerId, long lockDurationMs,
                                          int maxBatchSize, long nowTimestamp, long maxLenEvents) {
        String[] redisKeys = new String[] {
            keys.getKey("wait"),
            keys.getKey("active"),
            keys.getKey("prioritized"),
            keys.getKey("events"),
            keys.getKey("marker"),
            keys.getKey("paused"),
            keys.getKey("meta"),
            keys.getKey("limiter")
        };

        return scriptManager.evalBinary(connection, ExtensionLuaScript.MOVE_TO_ACTIVE_BATCH,
                ScriptOutputType.MULTI, redisKeys,
                keys.getPrefixBytes(), utf8(workerId), num(lockDurationMs),
                num(maxBatchSize), num(nowTimestamp), num(Math.max(0L, maxLenEvents)));
    }

    /**
     * Decrements the group's active count when a job finishes or fails.
     */
    public long decrementGroupActive(StatefulRedisConnection<String, byte[]> connection,
                                     QueueKeys keys, String groupId, int maxGroupConcurrency) {
        String[] redisKeys = keys.getDecrementGroupActiveKeys();

        Long result = scriptManager.evalBinary(connection, ExtensionLuaScript.DECREMENT_GROUP_ACTIVE,
                ScriptOutputType.INTEGER, redisKeys,
                keys.getPrefixBytes(), utf8(groupId), num(maxGroupConcurrency), num(System.currentTimeMillis()));
        return result != null ? result : 0;
    }

    /**
     * Asynchronously decrements the group's active count when a job finishes or fails.
     */
    public CompletableFuture<Long> decrementGroupActiveAsync(StatefulRedisConnection<String, byte[]> connection,
                                                             QueueKeys keys, String groupId, int maxGroupConcurrency) {
        String[] redisKeys = keys.getDecrementGroupActiveKeys();

        return scriptManager.evalBinaryAsync(connection, ExtensionLuaScript.DECREMENT_GROUP_ACTIVE,
                ScriptOutputType.INTEGER, redisKeys,
                keys.getPrefixBytes(), utf8(groupId), num(maxGroupConcurrency), num(System.currentTimeMillis()))
                .toCompletableFuture()
                .thenApply(res -> res instanceof Number n ? n.longValue() : 0L);
    }

    /**
     * Pauses a virtual group.
     */
    public boolean pauseGroup(StatefulRedisConnection<String, byte[]> connection,
                              QueueKeys keys, String groupId) {
        return pauseGroup(connection, keys, groupId, 0L);
    }

    public boolean pauseGroup(StatefulRedisConnection<String, byte[]> connection,
                              QueueKeys keys, String groupId, long maxLenEvents) {
        String[] redisKeys = new String[] {
            keys.toKey("groups:waiting"),
            keys.toKey("groups:paused"),
            keys.getKey("events")
        };

        Long result = scriptManager.evalBinary(connection, ExtensionLuaScript.PAUSE_GROUP,
                ScriptOutputType.INTEGER, redisKeys, utf8(groupId), num(Math.max(0L, maxLenEvents)));
        return result != null && result == 1;
    }

    /**
     * Resumes a paused virtual group.
     */
    public boolean resumeGroup(StatefulRedisConnection<String, byte[]> connection,
                               QueueKeys keys, String groupId) {
        return resumeGroup(connection, keys, groupId, 0L);
    }

    public boolean resumeGroup(StatefulRedisConnection<String, byte[]> connection,
                               QueueKeys keys, String groupId, long maxLenEvents) {
        String[] redisKeys = new String[] {
            keys.toKey("groups:waiting"),
            keys.toKey("groups:paused"),
            keys.toKey("groups:maxed"),
            keys.getKey("events"),
            keys.toKey("groups:limited"),
            keys.getKey("marker")
        };

        Long result = scriptManager.evalBinary(connection, ExtensionLuaScript.RESUME_GROUP,
                ScriptOutputType.INTEGER, redisKeys,
                keys.getPrefixBytes(), utf8(groupId), num(System.currentTimeMillis()), num(Math.max(0L, maxLenEvents)));
        return result != null && result == 1;
    }

    /**
     * Deletes all pending jobs in a virtual group and cleans up indices.
     */
    public long deleteGroup(StatefulRedisConnection<String, byte[]> connection,
                            QueueKeys keys, String groupId) {
        return deleteGroup(connection, keys, groupId, 0L);
    }

    public long deleteGroup(StatefulRedisConnection<String, byte[]> connection,
                            QueueKeys keys, String groupId, long maxLenEvents) {
        String[] redisKeys = new String[] {
            keys.toKey("groups:waiting"),
            keys.toKey("groups:paused"),
            keys.toKey("groups:maxed"),
            keys.toKey("groups:limited"),
            keys.toKey("groups:active:count"),
            keys.getKey("events")
        };

        Long result = scriptManager.evalBinary(connection, ExtensionLuaScript.DELETE_GROUP,
                ScriptOutputType.INTEGER, redisKeys,
                keys.getPrefixBytes(), utf8(groupId), num(Math.max(0L, maxLenEvents)));
        return result != null ? result : 0;
    }

    /**
     * Sets either an immediate cooldown ({@code maxJobs <= 0}) or a persistent windowed rate-limit
     * rule ({@code maxJobs >= 1} jobs per {@code durationMs}) on a virtual group.
     */
    public boolean setGroupRateLimit(StatefulRedisConnection<String, byte[]> connection,
                                     QueueKeys keys, String groupId, int maxJobs, long durationMs) {
        return setGroupRateLimit(connection, keys, groupId, maxJobs, durationMs, 0L);
    }

    public boolean setGroupRateLimit(StatefulRedisConnection<String, byte[]> connection,
                                     QueueKeys keys, String groupId, int maxJobs, long durationMs, long maxLenEvents) {
        if (groupId == null || groupId.isBlank() || durationMs <= 0) {
            return false;
        }
        String[] redisKeys = new String[] {
            keys.toKey("groups:waiting"),
            keys.toKey("groups:limited"),
            keys.getKey("events"),
            keys.toKey("groups:" + groupId + ":limit")
        };

        long expireTs = System.currentTimeMillis() + durationMs;
        Long result = scriptManager.evalBinary(connection, ExtensionLuaScript.SET_GROUP_RATE_LIMIT,
                ScriptOutputType.INTEGER, redisKeys,
                utf8(groupId), num(expireTs), num(durationMs), num(Math.max(0, maxJobs)), num(Math.max(0L, maxLenEvents)));
        return result != null && result == 1;
    }

    /**
     * Applies an immediate cooldown to a virtual group (0 jobs allowed for {@code durationMs}).
     */
    public boolean setGroupRateLimit(StatefulRedisConnection<String, byte[]> connection,
                                     QueueKeys keys, String groupId, long durationMs) {
        return setGroupRateLimit(connection, keys, groupId, 0, durationMs);
    }

    public record GroupEntry(String id, long count) {}

    /**
     * Retrieves groups by status ('waiting', 'limited', 'maxed', 'paused') with pagination.
     */
    public List<GroupEntry> getGroupsByStatus(StatefulRedisConnection<String, byte[]> connection,
                                              QueueKeys keys, String status, long start, long stop) {
        String targetKey;
        if ("waiting".equals(status)) {
            targetKey = keys.toKey("groups:waiting");
        } else if ("limited".equals(status)) {
            targetKey = keys.toKey("groups:limited");
        } else if ("maxed".equals(status)) {
            targetKey = keys.toKey("groups:maxed");
        } else if ("paused".equals(status)) {
            targetKey = keys.toKey("groups:paused");
        } else {
            return Collections.emptyList();
        }

        String[] redisKeys = new String[] { targetKey };
        List<Object> raw = scriptManager.evalBinary(connection, ExtensionLuaScript.GET_GROUPS_BY_STATUS,
                ScriptOutputType.MULTI, redisKeys,
                keys.getPrefixBytes(), utf8(status), num(start), num(stop), num(System.currentTimeMillis()));

        if (raw == null || raw.isEmpty()) {
            return Collections.emptyList();
        }

        List<GroupEntry> entries = new ArrayList<>();
        for (Object item : raw) {
            if (item instanceof List<?> pair && pair.size() >= 2) {
                String id = pair.get(0) instanceof byte[] b ? new String(b, StandardCharsets.UTF_8) : String.valueOf(pair.get(0));
                String cntStr = pair.get(1) instanceof byte[] b ? new String(b, StandardCharsets.UTF_8) : String.valueOf(pair.get(1));
                long count = 0;
                try {
                    count = Long.parseLong(cntStr);
                } catch (NumberFormatException ignored) {}
                entries.add(new GroupEntry(id, count));
            }
        }
        return entries;
    }

    /**
     * Retrieves a paginated list of job IDs for a group in execution order (prioritized first, then FIFO).
     */
    public List<String> getGroupJobs(StatefulRedisConnection<String, byte[]> connection,
                                     QueueKeys keys, String groupId, long start, long stop) {
        String[] redisKeys = new String[] {
            keys.toKey("groups:" + groupId),
            keys.toKey("groups:" + groupId + ":prioritized")
        };

        List<Object> raw = scriptManager.evalBinary(connection, ExtensionLuaScript.GET_GROUP_JOBS,
                ScriptOutputType.MULTI, redisKeys,
                keys.getPrefixBytes(), num(start), num(stop));

        if (raw == null || raw.isEmpty()) {
            return Collections.emptyList();
        }

        List<String> jobIds = new ArrayList<>(raw.size());
        for (Object item : raw) {
            if (item instanceof byte[] b) {
                jobIds.add(new String(b, StandardCharsets.UTF_8));
            } else if (item != null) {
                jobIds.add(item.toString());
            }
        }
        return jobIds;
    }

    /**
     * Self-heals and repairs a desynchronized virtual group stuck in groups:maxed,
     * or repairs all maxed groups if groupId is null/empty.
     */
    public int repairGroup(StatefulRedisConnection<String, byte[]> connection,
                           QueueKeys keys, String groupId, int defaultGroupConcurrency) {
        String[] redisKeys = new String[] {
            keys.toKey("groups:waiting"),
            keys.toKey("groups:maxed"),
            keys.toKey("groups:active:count"),
            keys.toKey("groups:paused"),
            keys.toKey("groups:limited"),
            keys.getKey("active")
        };

        Long result = scriptManager.evalBinary(connection, ExtensionLuaScript.REPAIR_GROUP,
                ScriptOutputType.INTEGER, redisKeys,
                keys.getPrefixBytes(), utf8(groupId), num(defaultGroupConcurrency), num(System.currentTimeMillis()));

        return result != null ? result.intValue() : 0;
    }
}

package io.oxmq;

import io.lettuce.core.api.sync.RedisCommands;
import io.oxmq.client.QueueKeys;
import io.oxmq.client.RedisConnectionManager;
import io.oxmq.interceptor.InterceptorDecision;
import io.oxmq.interceptor.JobInterceptor;
import io.oxmq.lua.ExtensionScripts;
import io.oxmq.lua.LuaScriptManager;
import io.oxmq.model.*;
import io.oxmq.rate.RateLimiter;
import io.oxmq.tracing.TraceContext;
import io.oxmq.util.CronEvaluator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

@DisplayName("Core Bug Fix Regression Tests (v1.11.0)")
class CoreFixesRegressionTest {

    private RedisConnectionManager connectionManager;
    private String queueName;
    private OxmqQueue<String> queue;

    @BeforeEach
    void setUp() {
        connectionManager = new RedisConnectionManager("redis://localhost:6379");
        queueName = "reg-test-" + UUID.randomUUID();
        queue = OxmqQueue.<String>builder()
                .name(queueName)
                .connectionManager(connectionManager)
                .build();
    }

    @AfterEach
    void tearDown() {
        if (queue != null) {
            try { queue.obliterate(); } catch (Exception ignored) {}
            try { queue.close(); } catch (Exception ignored) {}
        }
        if (connectionManager != null && !connectionManager.isClosed()) {
            try { connectionManager.close(); } catch (Exception ignored) {}
        }
    }

    @Test
    @DisplayName("KeepJobs.age emits count=-1 and rounds sub-second positive durations up to 1s")
    void testKeepJobsAgeSemantics() {
        KeepJobs fiveMin = KeepJobs.age(Duration.ofMinutes(5));
        assertEquals(-1, fiveMin.getCount());
        assertEquals(300L, fiveMin.getAgeSeconds());
        Map<String, Object> map = fiveMin.toMap();
        assertEquals(-1, map.get("count"));
        assertEquals(300L, map.get("age"));

        KeepJobs subSecond = KeepJobs.age(Duration.ofMillis(100));
        assertEquals(-1, subSecond.getCount());
        assertEquals(1L, subSecond.getAgeSeconds());
    }

    @Test
    @DisplayName("BackoffStrategy.Exponential guards against long overflow on high attempt counts")
    void testExponentialBackoffNoOverflow() {
        BackoffStrategy.Exponential exp = new BackoffStrategy.Exponential(1000L, 60_000L);
        assertEquals(1000L, exp.calculateDelayMs(1));
        assertEquals(2000L, exp.calculateDelayMs(2));
        assertEquals(60_000L, exp.calculateDelayMs(10));
        assertEquals(60_000L, exp.calculateDelayMs(63));
        assertEquals(60_000L, exp.calculateDelayMs(1000));
    }

    @Test
    @DisplayName("Cancel message codec preserves job IDs and reasons containing colons")
    void testCancelMessageCodecWithColons() {
        String jobId = "tenant:acme:job:42";
        String reason = "timeout: upstream 504: retry later";
        String encoded = OxmqWorker.encodeCancelMessage(jobId, reason);
        String[] decoded = OxmqWorker.decodeCancelMessage(encoded);
        assertNotNull(decoded);
        assertEquals(jobId, decoded[0]);
        assertEquals(reason, decoded[1]);

        String[] legacy = OxmqWorker.decodeCancelMessage("CANCEL:99:legacy reason:extra");
        assertNotNull(legacy);
        assertEquals("99", legacy[0]);
        assertEquals("legacy reason:extra", legacy[1]);
    }

    @Test
    @DisplayName("OxmqClient.forService().close() does not close parent shared RedisConnectionManager")
    void testForServiceDoesNotCloseParentConnectionManager() {
        try (OxmqClient root = OxmqClient.builder()
                .redisUri("redis://localhost:6379")
                .prefix("root-" + UUID.randomUUID())
                .build()) {
            OxmqClient scoped = root.forService("billing-" + UUID.randomUUID());
            scoped.close();
            assertFalse(root.getConnectionManager().isClosed(),
                    "Closing a derived forService() client must not close parent's RedisConnectionManager");
            assertEquals("PONG", root.getConnectionManager().sync().ping());
        }
    }

    @Test
    @DisplayName("RateLimiter.tryAcquire atomically enforces fixed-window limits and exposes TTL")
    void testRateLimiterTryAcquire() {
        String prefix = "bull:rl-test-" + UUID.randomUUID();
        RateLimiter limiter = new RateLimiter(
                connectionManager.getCommandConnection(),
                new LuaScriptManager(),
                prefix,
                2,
                Duration.ofSeconds(10)
        );
        try {
            assertTrue(limiter.tryAcquire());
            assertTrue(limiter.tryAcquire());
            assertFalse(limiter.tryAcquire());
            long ttl = limiter.getRemainingTtlMs();
            assertTrue(ttl > 0 && ttl <= 10_000L, "Expected positive TTL <= 10s, got " + ttl);
        } finally {
            connectionManager.sync().del(prefix + ":limiter");
        }
    }

    @Test
    @DisplayName("decrementGroupActive clears groups:maxed even when group is paused to prevent deadlock on resume")
    void testPausedMaxedGroupDoesNotDeadlockOnResume() throws Exception {
        String groupId = "paused-maxed-tenant";
        QueueKeys keys = new QueueKeys(queueName);
        ExtensionScripts ext = new ExtensionScripts(new LuaScriptManager());

        Job<String> j1 = queue.add("job-1", "d1",
                JobOptions.builder().group(GroupOptions.builder().id(groupId).build()).build());
        Job<String> j2 = queue.add("job-2", "d2",
                JobOptions.builder().group(GroupOptions.builder().id(groupId).build()).build());

        queue.setGroupConcurrency(groupId, 1);
        List<Object> moved = ext.moveToActiveGroup(connectionManager.getBinaryConnection(), keys,
                "manual-worker", 30_000L, 1, System.currentTimeMillis());
        assertNotNull(moved);
        assertEquals(j1.getId(), new String((byte[]) moved.get(1)));

        RedisCommands<String, String> sync = connectionManager.sync();
        assertTrue(sync.sismember(keys.toKey("groups:maxed"), groupId));

        assertTrue(queue.pauseGroup(groupId));
        ext.decrementGroupActive(connectionManager.getBinaryConnection(), keys, groupId, 1);

        assertFalse(sync.sismember(keys.toKey("groups:maxed"), groupId),
                "groups:maxed must be cleared even while group is paused");

        assertTrue(queue.resumeGroup(groupId));

        CountDownLatch latch = new CountDownLatch(1);
        try (OxmqWorker<String> worker = OxmqWorker.<String>builder()
                .queueName(queueName)
                .connectionManager(connectionManager)
                .groupConcurrency(1)
                .pollIntervalMs(25)
                .processor(job -> {
                    if (j2.getId().equals(job.getId())) {
                        latch.countDown();
                    }
                    return "ok";
                })
                .build()) {
            worker.start();
            assertTrue(latch.await(5, TimeUnit.SECONDS), "Second job must run after resuming paused maxed group");
        }
    }

    @Test
    @DisplayName("removeOrphanedJobs protects live virtual group waiting, prioritized, and delayed jobs")
    void testRemoveOrphanedJobsProtectsGroupJobs() {
        String gid = "protected-group";
        Job<String> waiting = queue.add("w", "d",
                JobOptions.builder().group(GroupOptions.builder().id(gid).build()).build());
        Job<String> prio = queue.add("p", "d",
                JobOptions.builder().group(GroupOptions.builder().id(gid).priority(2).build()).build());
        Job<String> delayed = queue.add("del", "d",
                JobOptions.builder().group(GroupOptions.builder().id(gid).build()).delayMs(60_000).build());

        long removed = queue.removeOrphanedJobs(List.of(waiting.getId(), prio.getId(), delayed.getId()));
        assertEquals(0L, removed, "Live virtual group jobs must never be removed as orphans");
        assertNotNull(queue.getJob(waiting.getId()));
        assertNotNull(queue.getJob(prio.getId()));
        assertNotNull(queue.getJob(delayed.getId()));
        assertEquals(JobState.DELAYED, queue.getJobState(delayed.getId()));
        assertEquals(JobState.WAITING, queue.getJobState(waiting.getId()));
        assertEquals(JobState.PRIORITIZED, queue.getJobState(prio.getId()));
    }

    @Test
    @DisplayName("CronEvaluator enforces Vixie OR semantics and rejects invalid steps")
    void testCronEvaluatorVixieSemanticsAndValidation() {
        assertThrows(IllegalArgumentException.class, () -> CronEvaluator.parse("*/0 * * * *"));
        assertThrows(IllegalArgumentException.class, () -> CronEvaluator.parse("*/-2 * * * *"));

        // 15th of month OR Monday: 2026-06-15 is Monday, 2026-06-08 is Monday (before 15th)
        CronEvaluator eval = CronEvaluator.parse("0 9 15 * 1");
        long from = ZonedDateTime.of(2026, 6, 7, 10, 0, 0, 0, ZoneOffset.UTC).toInstant().toEpochMilli();
        ZonedDateTime next = ZonedDateTime.ofInstant(Instant.ofEpochMilli(eval.nextExecution(from, "UTC")), ZoneOffset.UTC);
        assertEquals(2026, next.getYear());
        assertEquals(6, next.getMonthValue());
        assertEquals(8, next.getDayOfMonth());
        assertEquals(9, next.getHour());
    }

    @Test
    @DisplayName("TraceContext validates strict W3C format, exposes isSampled(), and preserves existing telemetry")
    void testTraceContextValidationAndTelemetryMerge() {
        assertNull(TraceContext.parse("ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", null));
        assertNull(TraceContext.parse("00-00000000000000000000000000000000-00f067aa0ba902b7-01", null));
        assertNull(TraceContext.parse("00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01", null));

        TraceContext ctx = TraceContext.parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", "vendor=1");
        assertNotNull(ctx);
        assertTrue(ctx.isSampled());

        JobOptions opts = new JobOptions();
        opts.setTelemetry(new HashMap<>(Map.of("customKey", "customVal")));
        ctx.inject(opts);
        assertEquals("customVal", opts.getTelemetry().get("customKey"));
        assertEquals(ctx.asTraceparent(), opts.getTelemetry().get("traceparent"));
    }

    @Test
    @DisplayName("OxmqBatchWorker enforces strict groupAffinity and runs JobInterceptors")
    void testBatchWorkerGroupAffinityAndInterceptors() throws Exception {
        queue.add("a1", "v1", JobOptions.builder().group(GroupOptions.builder().id("group-a").build()).build());
        queue.add("a2", "v2", JobOptions.builder().group(GroupOptions.builder().id("group-a").build()).build());
        queue.add("b1", "v3", JobOptions.builder().group(GroupOptions.builder().id("group-b").build()).build());
        queue.add("plain", "v4");

        List<Set<String>> seenBatchGroups = new CopyOnWriteArrayList<>();
        AtomicInteger beforeCount = new AtomicInteger();
        AtomicInteger afterCount = new AtomicInteger();
        CountDownLatch latch = new CountDownLatch(3);
        CountDownLatch afterLatch = new CountDownLatch(3);

        JobInterceptor interceptor = new JobInterceptor() {
            @Override
            public InterceptorDecision beforeProcess(Job<?> job) {
                beforeCount.incrementAndGet();
                return InterceptorDecision.proceed();
            }

            @Override
            public void afterProcess(Job<?> job, Object result, Duration duration) {
                afterCount.incrementAndGet();
                afterLatch.countDown();
            }
        };

        try (OxmqBatchWorker<String> batchWorker = OxmqBatchWorker.<String>builder()
                .queueName(queueName)
                .connectionManager(connectionManager)
                .batchSize(5)
                .groupAffinity(true)
                .pollIntervalMs(25)
                .interceptor(interceptor)
                .processor(jobs -> {
                    Set<String> groups = new HashSet<>();
                    for (Job<String> j : jobs) {
                        groups.add(String.valueOf(j.getGroupKey()));
                        latch.countDown();
                    }
                    seenBatchGroups.add(groups);
                    return "ok";
                })
                .build()) {
            batchWorker.start();
            assertTrue(latch.await(5, TimeUnit.SECONDS), "All 3 grouped jobs should be processed");
            assertTrue(afterLatch.await(5, TimeUnit.SECONDS), "Interceptor afterProcess should run for all 3 jobs");
            assertTrue(beforeCount.get() >= 3);
            assertTrue(afterCount.get() >= 3);
            for (Set<String> groups : seenBatchGroups) {
                assertEquals(1, groups.size(), "Strict groupAffinity must never mix groups in one batch: " + groups);
            }
        }
    }

    @Test
    @DisplayName("addAsync routes delayed group jobs to groups:delayed and reports DELAYED state")
    void testAddAsyncDelayedGroupJob() throws Exception {
        Job<String> job = queue.addAsync("delayed-grp-async", "payload",
                JobOptions.builder().group(GroupOptions.builder().id("async-grp").build()).delayMs(15_000).build())
                .get(5, TimeUnit.SECONDS);
        assertEquals(JobState.DELAYED, queue.getJobState(job.getId()));
        assertEquals(1L, queue.count(JobState.DELAYED));
    }
}

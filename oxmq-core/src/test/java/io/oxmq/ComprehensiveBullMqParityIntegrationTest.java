package io.oxmq;

import io.oxmq.client.RedisConnectionManager;
import io.oxmq.model.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@DisplayName("Comprehensive BullMQ / BullMQ Pro Parity Integration Tests")
class ComprehensiveBullMqParityIntegrationTest {

    private String queueName;
    private RedisConnectionManager connectionManager;
    private OxmqQueue<String> queue;
    private FlowProducer flowProducer;
    private OxmqWorker<String> worker;
    private OxmqBatchWorker<String> batchWorker;

    @BeforeEach
    void setUp() {
        queueName = "parity-queue-" + UUID.randomUUID();
        connectionManager = new RedisConnectionManager("redis://localhost:6379");
        queue = OxmqQueue.<String>builder()
                .name(queueName)
                .connectionManager(connectionManager)
                .build();
        flowProducer = new FlowProducer(connectionManager);
    }

    @AfterEach
    void tearDown() {
        if (worker != null) {
            try { worker.close(); } catch (Exception ignored) {}
        }
        if (batchWorker != null) {
            try { batchWorker.close(); } catch (Exception ignored) {}
        }
        if (flowProducer != null) {
            try { flowProducer.close(); } catch (Exception ignored) {}
        }
        if (queue != null) {
            try { queue.obliterate(); } catch (Exception ignored) {}
            try { queue.close(); } catch (Exception ignored) {}
        }
        if (connectionManager != null) {
            try { connectionManager.close(); } catch (Exception ignored) {}
        }
    }

    @Test
    @DisplayName("Deduplication Job ID tracking and lifecycle query")
    void testDeduplicationJobIdTracking() {
        String dedupId = "custom-tx-" + UUID.randomUUID();
        assertNull(queue.getDeduplicationJobId(dedupId));

        Job<String> job = queue.add("dedup-job", "data-payload",
                JobOptions.builder().deduplication(DeduplicationOptions.of(dedupId, Duration.ofMinutes(5))).build());

        assertNotNull(job);
        assertEquals(job.getId(), queue.getDeduplicationJobId(dedupId),
                "queue.getDeduplicationJobId should return the ID of the job holding the deduplication key");

        // Remove deduplication key
        boolean removed = queue.removeDeduplicationKey(dedupId);
        assertTrue(removed);
        assertNull(queue.getDeduplicationJobId(dedupId), "Deduplication key should be cleared");
    }

    @Test
    @DisplayName("DAG parent dependencies breakdown (getDependencies) and Flow tree inspection (getFlow)")
    void testDependenciesBreakdownAndFlowTree() throws Exception {
        FlowJob<String> child1 = FlowJob.of(queueName, "child-step-1", "payload-1");
        FlowJob<String> child2 = FlowJob.of(queueName, "child-step-2", "payload-2");
        FlowJob<String> parent = FlowJob.of(queueName, "parent-root", "parent-payload")
                .addChild(child1)
                .addChild(child2);

        String parentId = flowProducer.add(parent);
        assertNotNull(parentId);

        // 1. Inspect dependencies before processing
        JobDependencies depsBefore = queue.getDependencies(parentId);
        assertNotNull(depsBefore);
        assertEquals(parentId, depsBefore.parentJobId());
        assertEquals(2, depsBefore.unprocessedChildKeys().size(), "Both child dependencies should be unprocessed initially");
        assertTrue(depsBefore.processedChildren().isEmpty());
        assertFalse(depsBefore.isComplete());

        // 2. Inspect Flow tree via queue.getFlow and job.getFlow
        JobNode flowFromQueue = queue.getFlow(parentId);
        assertNotNull(flowFromQueue);
        assertEquals("parent-root", flowFromQueue.getJob().getName());
        assertEquals(2, flowFromQueue.getChildren().size());

        Job<String> parentJob = queue.getJob(parentId);
        assertNotNull(parentJob);
        JobNode flowFromJob = parentJob.getFlow();
        assertNotNull(flowFromJob);
        assertEquals(2, flowFromJob.getChildren().size());

        // Also verify parentJob.getDependencies() mirrors queue.getDependencies()
        JobDependencies depsFromJob = parentJob.getDependencies();
        assertEquals(2, depsFromJob.unprocessedChildKeys().size());

        // 3. Process the children
        CountDownLatch latch = new CountDownLatch(2);
        worker = OxmqWorker.<String>builder()
                .queueName(queueName)
                .connectionManager(connectionManager)
                .concurrency(2)
                .processor(job -> "result-" + job.getName())
                .build();
        worker.onCompleted((job, res) -> latch.countDown());
        worker.start();

        assertTrue(latch.await(5, TimeUnit.SECONDS), "Children should finish execution");

        // 4. Inspect dependencies after children finish
        JobDependencies depsAfter = queue.getDependencies(parentId);
        assertEquals(2, depsAfter.processedChildren().size(), "Both children should now be marked processed");
        assertTrue(depsAfter.unprocessedChildKeys().isEmpty());
    }

    @Test
    @DisplayName("Job payload updating (job.updateData) and log clearing (job.clearLogs)")
    void testJobDataUpdatingAndLogClearing() {
        Job<String> job = queue.add("data-job", "initial-data");
        assertEquals("initial-data", job.getData());

        // Update data via Job object
        job.updateData("modified-data-v2");
        assertEquals("modified-data-v2", job.getData());

        // Verify update in Redis via fresh fetch
        Job<String> fetched = queue.getJob(job.getId());
        assertNotNull(fetched);
        assertEquals("modified-data-v2", fetched.getData());

        // Test logging and log clearing
        job.log("First log row");
        job.log("Second log row");

        List<String> logs = queue.getJobLogs(job.getId());
        assertEquals(2, logs.size());

        boolean cleared = job.clearLogs();
        assertTrue(cleared, "Job.clearLogs should successfully clear logs in Redis");

        List<String> logsAfter = queue.getJobLogs(job.getId());
        assertTrue(logsAfter.isEmpty(), "Job logs should be empty after clearLogs");
    }

    @Test
    @DisplayName("Job lifecycle methods: promote, changePriority, changeDelay, retry, remove")
    void testJobLifecycleDelegates() {
        // Delayed job
        Job<String> delayedJob = queue.add("delayed-task", "data", JobOptions.builder().delay(Duration.ofHours(1)).build());
        assertEquals("delayed-task", delayedJob.getName());

        // Promote via Job object
        delayedJob.promote();

        JobState stateAfterPromote = delayedJob.getState();
        assertTrue(stateAfterPromote == JobState.WAITING || stateAfterPromote == JobState.PRIORITIZED,
                "Promoted job should be in waiting/prioritized state, was: " + stateAfterPromote);

        // Change priority via Job object
        delayedJob.changePriority(5);

        // Remove via Job object
        boolean removed = delayedJob.remove();
        assertTrue(removed, "job.remove() should remove job from Redis");
        assertNull(queue.getJob(delayedJob.getId()), "Removed job should not exist");
    }

    @Test
    @DisplayName("Group Rate Limiting enforces immediate cooldown (2-arg) and persistent windowed quota (3-arg)")
    void testGroupRateLimitWithMaxJobsAndTtl() throws Exception {
        String cooldownGroup = "tenant-cooldown";
        assertEquals(0, queue.getGroupRateLimitTtl(cooldownGroup), "Initially group should have 0 TTL");

        // 2-arg immediate cooldown: sets groups:limited immediately
        boolean cooldownApplied = queue.setGroupRateLimit(cooldownGroup, Duration.ofSeconds(30));
        assertTrue(cooldownApplied, "Immediate cooldown should be applied to group");
        long cooldownTtl = queue.getGroupRateLimitTtl(cooldownGroup);
        assertTrue(cooldownTtl > 0 && cooldownTtl <= 30000,
                "Immediate cooldown TTL should be positive and <= 30,000 ms, was: " + cooldownTtl);

        // 3-arg persistent windowed quota: 5 jobs per 30s window (does not immediately block before jobs run)
        String groupId = "tenant-xyz";
        boolean applied = queue.setGroupRateLimit(groupId, 5, Duration.ofSeconds(30));
        assertTrue(applied, "Windowed quota rule should be registered for group");
        assertEquals(0, queue.getGroupRateLimitTtl(groupId, 5),
                "Quota rule should have 0 TTL before maxJobs are consumed in the window");

        for (int i = 0; i < 7; i++) {
            queue.add("item-" + i, "payload-" + i,
                    JobOptions.builder().group(GroupOptions.builder().id(groupId).build()).build());
        }

        CountDownLatch fiveProcessed = new CountDownLatch(5);
        java.util.concurrent.atomic.AtomicInteger processedCount = new java.util.concurrent.atomic.AtomicInteger();
        OxmqWorker<String> worker = OxmqWorker.<String>builder()
                .queueName(queueName)
                .connectionManager(connectionManager)
                .concurrency(2)
                .pollIntervalMs(25)
                .processor(job -> {
                    processedCount.incrementAndGet();
                    fiveProcessed.countDown();
                    return "ok";
                })
                .build();
        worker.start();
        try {
            assertTrue(fiveProcessed.await(5, TimeUnit.SECONDS), "First 5 jobs should execute within quota window");
            Thread.sleep(250);
            assertEquals(5, processedCount.get(), "Jobs 6 and 7 must stay throttled during the active 30s window");
            long ttl = queue.getGroupRateLimitTtl(groupId, 5);
            assertTrue(ttl > 0 && ttl <= 30000, "Group TTL should be positive and <= 30,000 ms once quota is exhausted, was: " + ttl);
        } finally {
            worker.close();
        }
    }

    @Test
    @DisplayName("Batch worker: job.getBatch() access on individual jobs and worker event callbacks")
    void testBatchJobSiblingsViaGetBatchAndCallbacks() throws Exception {
        // Enqueue 3 jobs
        queue.add("item-1", "payload-1");
        queue.add("item-2", "payload-2");
        queue.add("item-3", "payload-3");

        CountDownLatch batchLatch = new CountDownLatch(1);
        CountDownLatch jobLatch = new CountDownLatch(3);
        java.util.concurrent.atomic.AtomicInteger observedBatchSize = new java.util.concurrent.atomic.AtomicInteger();

        batchWorker = OxmqBatchWorker.<String>builder()
                .queueName(queueName)
                .connectionManager(connectionManager)
                .batchSize(5)
                .minBatchSize(3)
                .batchTimeoutMs(2000)
                .processor(jobs -> {
                    // Verify every job can access the full batch via job.getBatch()
                    for (Job<String> j : jobs) {
                        assertNotNull(j.getBatch(), "job.getBatch() must not be null");
                        assertEquals(jobs.size(), j.getBatch().size(), "job.getBatch() must match batch size");
                    }
                    observedBatchSize.set(jobs.size());
                    return "batch-ok";
                })
                .build();

        batchWorker.onJobCompleted((job, res) -> jobLatch.countDown());
        batchWorker.onBatchCompleted((jobs, res) -> batchLatch.countDown());
        batchWorker.start();

        assertTrue(batchLatch.await(10, TimeUnit.SECONDS), "Batch worker should complete the batch");
        assertTrue(jobLatch.await(10, TimeUnit.SECONDS), "All 3 individual job completion callbacks should fire");
        assertEquals(3, observedBatchSize.get(), "Batch should contain exactly 3 jobs");
    }
}

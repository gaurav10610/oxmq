# Migrating from BullMQ (Node.js) to OxMQ (Java 17+ / 21+)

OxMQ executes **64 unmodified upstream BullMQ v6.7.16 Lua scripts** (+ 72 shared includes) against the exact same Redis key topology (`bull:<queue>:*`), so migration can be **incremental and zero-downtime** — Node.js and Java services can share the same Redis queues simultaneously.

---

## Side-by-Side API Mapping

| Concept | BullMQ (TypeScript) | OxMQ (Java 17+ / 21+) |
| :--- | :--- | :--- |
| Queue | `new Queue('orders', { connection })` | `OxmqQueue.<Order>builder().name("orders").redisUri(uri).payloadClass(Order.class).build()` |
| Add job | `queue.add('charge', data, opts)` | `queue.add("charge", data, JobOptions.builder()...build())` |
| Bulk add | `queue.addBulk([...])` | `queue.addBulk(List.of(JobRequest.of(...)))` |
| Worker | `new Worker('orders', async job => ..., { concurrency: 50 })` | `OxmqWorker.<Order>builder().queueName("orders").concurrency(50).processor(job -> ...).build().start()` |
| Batch worker (Pro) | `new WorkerPro('events', async jobs => ...)` | `OxmqBatchWorker.<Event>builder().queueName("events").batchSize(50).groupAffinity(true).processor(jobs -> ...).build().start()` |
| Group enqueue (Pro) | `queue.add('sync', data, { group: { id: 't1', priority: 1 } })` | `queue.add("sync", data, JobOptions.builder().group(GroupOptions.builder().id("t1").priority(1).build()).build())` |
| Group cooldown (Pro) | `queue.setGroupRateLimit('t1', 30000)` | `queue.setGroupRateLimit("t1", Duration.ofSeconds(30))` |
| Group quota rule (Pro) | `queue.setGroupRateLimit('t1', 10, 60000)` | `queue.setGroupRateLimit("t1", 10, Duration.ofMinutes(1))` |
| Flows (DAGs) | `new FlowProducer({ connection }).add(tree)` | `new FlowProducer(connectionManager).add(rootFlowJob)` |
| Events | `new QueueEvents('orders', { connection })` | `QueueEvents.builder().queueName("orders").redisUri(uri).build().start()` |
| Request-reply | `job.waitUntilFinished(queueEvents, 15000)` | `job.waitUntilFinished(queueEvents, Duration.ofSeconds(15))` |
| Async wait | `job.waitUntilFinished(queueEvents)` | `job.waitUntilFinishedAsync(queueEvents).orTimeout(15, TimeUnit.SECONDS)` |
| Cancel active job | `abortController.abort()` | `queue.cancelJob(job.getId(), "reason")` (check `job.getCancellationToken()`) |
| Retention | `{ removeOnComplete: { count: 1000, age: 86400 } }` | `.removeOnComplete(KeepJobs.of(1000, Duration.ofDays(1)))` |
| Age-only retention | `{ removeOnComplete: { age: 3600 } }` | `.removeOnComplete(KeepJobs.age(Duration.ofHours(1)))` |

---

## Zero-Downtime Polyglot Migration Strategy

1. **Keep the same Redis prefix**: Both BullMQ and OxMQ default to `bull`. Set `.prefix("my-service")` in OxMQ if your BullMQ queues use a custom prefix.
2. **Start with a Java shadow consumer or new queue**: Point a Spring Boot `@OxmqListener` or `OxmqWorker` at an existing BullMQ queue using JSON payloads (`JacksonJobSerializer`).
3. **Verify in Bull-Board**: Both Node.js and Java jobs appear identically in the same Bull-Board UI.
4. **Move producers at your own pace**: Switch TypeScript producers to `oxmqTemplate.send(...)` when ready — no Redis flush or schema migration required.
5. **Note on Virtual Queue Groups**: Groups use OxMQ's isolated Apache 2.0 extension scripts (`lua/extensions/`) under `bull:<queue>:groups:*`. Standard BullMQ OSS jobs and OxMQ group jobs can coexist on the same Redis instance.

## Common Gotchas

- **Priority direction**: Just like BullMQ, `priority = 0` is **immediate FIFO** (goes to `wait`), while `priority >= 1` goes to `prioritized` where **lower number = higher priority** (`1` beats `10`).
- **Age-only retention**: `KeepJobs.age(Duration)` emits `count: -1, age: seconds` (matching BullMQ's rule that `count: 0` deletes immediately).
- **Group rate limit arguments**: 2-arg `setGroupRateLimit(groupId, Duration)` applies an immediate cooldown (`groups:limited`); 3-arg `setGroupRateLimit(groupId, maxJobs, Duration)` registers a persistent windowed quota enforced across dequeues.

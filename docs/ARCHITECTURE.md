# Architecture & Engine Internals

This document details the architectural design, low-level Redis data structures, concurrency model, DAG execution engine, Batch Dequeue pipeline, and distributed tracing protocols implemented in **OxMQ**.

<div style="margin: 2rem 0; border-radius: 14px; overflow: hidden;">
  <img src="/assets/oxmq-architecture.svg" alt="OxMQ Architecture Diagram" style="width: 100%; display: block;" />
  <p style="font-size: 0.9rem; color: #94a3b8; text-align: center; margin: 0.8rem 0 0.4rem 0;">
    <em>OxMQ Architecture: 64 unmodified BullMQ v6.7.16 Lua scripts (+ 72 includes), 12 isolated Apache 2.0 extension scripts, Project Loom Virtual Threads, and observability.</em>
  </p>
</div>

---

## 1. End-to-End Flow (At a Glance)

OxMQ is built around four simple layers:

1. **Application API** — `OxmqQueue`, `FlowProducer`, `OxmqWorker`, `OxmqBatchWorker`, `QueueEvents`, and Spring Boot's `@OxmqListener` / `OxmqTemplate`.
2. **Dispatcher & Watchdog** — Java 21 Virtual Threads (auto platform-pool fallback on Java 17), `LockExtender`, `StalledJobSentinel`, `TraceContext`, and `JobInterceptor` plugins.
3. **Atomic Lua Layer** — `LuaScriptManager` caches SHA-1 digests (`EVALSHA`) for **64 unmodified BullMQ v6.7.16 scripts** (+ 72 includes) and **12 Apache 2.0 extension scripts**.
4. **Redis Data Structures** — standard BullMQ keys (`wait`, `active`, `delayed`, `prioritized`, `completed`, `failed`, `events`, `limiter`, `meta`) plus isolated `groups:*` keys for multi-tenancy.

Key guarantees:
- **Atomic state transitions** — single-roundtrip Lua scripts prevent race conditions.
- **No thread pinning** — `ReentrantLock` and multiplexed Lettuce connections keep carrier threads free.
- **Bounded memory** — `KeepJobs` trimming, `maxLenEvents`, `maxBatchBytes`, and 8 KB stack-trace caps.
- **Zero-data-loss backpressure** — optional `JobInterceptor` gates delay low-priority work with `skipAttempt: true`.

---

## 2. Low-Level Redis Data Model & Hash Field Dictionary

Every job in OxMQ is stored in Redis as a Hash at the key `bull:<queue>:<jobId>`. The table below details every canonical field, its serialization encoding, and its purpose across the lifecycle:

| Hash Field | Canonical Wire Key | Type | Description |
| :--- | :--- | :--- | :--- |
| `name` | `name` | String | Logical task name (e.g. `send-email`, `process-invoice`). |
| `data` | `data` | String (JSON) | Serialized payload object. |
| `opts` | `opts` | String (JSON) | Serialized `JobOptions` (attempts, backoff, delay, retention, `traceparent`, `tracestate`, `telemetry`). |
| `timestamp` | `timestamp` | Int64 | Epoch millisecond timestamp when the job was initially enqueued. |
| `processedOn` | `pro` (legacy: `processedOn`) | Int64 | Epoch millisecond timestamp when a worker locked the job and entered `ACTIVE`. |
| `processedBy` | `pb` | String | Worker identifier holding/having executed the job lock. |
| `finishedOn` | `finishedOn` | Int64 | Epoch millisecond timestamp when execution terminated (`COMPLETED` or `FAILED`). |
| `attemptsStarted` | `ats` (legacy: `attemptsStarted`) | Int32 | Number of times a worker claimed the job and entered `ACTIVE`. |
| `attemptsMade` | `atm` (legacy: `attemptsMade`) | Int32 | Number of times the job finished an execution attempt. |
| `returnvalue` | `returnvalue` | String (JSON) | Value returned by the worker upon successful completion. |
| `failedReason` | `failedReason` | String | Error message if the job failed (capped at 8 KB). |
| `stacktrace` | `stacktrace` | String (JSON) | Exception stack trace list (capped at 8 KB). |
| `progress` | `progress` | Number / JSON | Real-time progress metric or JSON payload reported by the worker. |
| `repeatJobKey` | `rjk` (legacy: `repeatJobKey`) | String | Associated job scheduler ID for recurring jobs. |
| `deduplicationId` | `deid` | String | Active deduplication ID (paired with `de:<id>` / `dn:<id>` keys). |
| `groupKey` | `groupKey` (alias: `gid`) | String | Virtual queue group ID for multi-tenant isolation. |
| `parentKey` | `parentKey` | String | Parent job Redis key for DAG child jobs. |

> **Related Job Keys (Separate Redis Structures):** The job ID itself is the key suffix (`bull:<queue>:<jobId>`). Completed DAG child return values live in `bull:<queue>:<jobId>:processed`, failed ignored children live in `bull:<queue>:<jobId>:failed`, pending child keys live in `bull:<queue>:<jobId>:dependencies`, logs live in `bull:<queue>:<jobId>:logs`, and active locks live in `bull:<queue>:<jobId>:lock`. W3C trace context (`traceparent`, `tracestate`, `telemetry`) is stored inside `opts` JSON — not as top-level hash fields.

---

## 3. Lock Watchdog & Stalled Recovery State Machine

To guarantee that long-running jobs never lose their locks while healthy, and crashed worker nodes are swiftly recovered, OxMQ coordinates a **heartbeat lock timer** with a **stalled job sentinel**:

<div style="margin: 24px 0; border-radius: 12px; overflow: hidden; border: 1px solid rgba(255, 255, 255, 0.1); box-shadow: 0 10px 30px rgba(0,0,0,0.5);">
  <img src="/assets/oxmq-lock-watchdog.svg" alt="Lock Watchdog & Stalled Sentinel Architecture" style="width: 100%; display: block;" />
</div>

> [!NOTE]
> The auto-heartbeat timer uses non-blocking Lettuce connections to multiplex heartbeat calls across all active tasks on a single TCP socket, preventing socket exhaustion.

---

## 4. Atomic Polling & Rate Limiter Execution Pipeline

Every job dequeue operation in OxMQ executes BullMQ's official `moveToActive-11.lua` (and `OxmqBatchWorker` bulk dequeue scripts). This evaluates queue state, cluster concurrency caps, and sliding-window rate limits atomically in a single Redis roundtrip:

<div class="oxmq-motion-wrapper">
  <video autoplay loop muted playsinline style="width: 100%; display: block;" poster="/assets/oxmq-batch-dequeue.gif">
    <source src="/assets/oxmq-batch-dequeue.mp4" type="video/mp4" />
    <img src="/assets/oxmq-batch-dequeue.gif" alt="OxMQ Batch Dequeue Motion Diagram" style="width: 100%; display: block;" />
  </video>
</div>

### Execution Rules inside `moveToActive-11.lua`:
1. **Queue Metadata Check**: Reads `concurrency`, `paused`, `max`, and `duration` from `bull:<queue>:meta`.
2. **Concurrency Enforced**: If `concurrency` is configured and `LLEN bull:<queue>:active >= concurrency`, returns `{0, 0, 0, 0}`.
3. **Rate Limit Enforced**: If `max` and `duration` are configured, checks the counter `bull:<queue>:limiter`. If count &ge; max, returns `{0, 0, expireTimeMs, 0}`. The worker unmounts and sleeps for `expireTimeMs` without polling.
4. **Atomic Dispatch**: If clear, executes `RPOPLPUSH wait active` (or `ZPOPMIN prioritized active`), sets the lock key, records `processedOn`, and returns the full job hash.

---

## 5. Parent-Child DAG Workflow Engine (`FlowProducer`)

OxMQ's `FlowProducer` orchestrates complex directed acyclic graphs (DAGs) without external workflow engines:

<div class="oxmq-motion-wrapper">
  <video autoplay loop muted playsinline style="width: 100%; display: block;" poster="/assets/oxmq-dag-workflow.gif">
    <source src="/assets/oxmq-dag-workflow.mp4" type="video/mp4" />
    <img src="/assets/oxmq-dag-workflow.gif" alt="OxMQ Parent-Child DAG Workflow Motion Diagram" style="width: 100%; display: block;" />
  </video>
</div>

### Mechanical Steps during DAG Completion:
1. **Atomic Leaf Execution**: Child jobs run concurrently across worker nodes.
2. **Result Propagation**: When a child finishes, `moveToFinished-14.lua` saves its return value into the parent's `bull:<parentQueue>:<parentId>:processed` hash and removes it from `:dependencies`.
3. **Parent Promotion**: When the dependency counter reaches 0, Redis automatically transitions the parent from `waiting-children` to `wait`.
4. **Failure Policies**:
   - `failParentOnFailure = true`: Any child failure immediately fails the parent.
   - `ignoreDependencyOnFailure = true`: The child error is recorded in `{parentJob}:failed` (accessible via `parentJob.getIgnoredChildrenFailures()`), and the parent continues execution.

---

## 6. Redis Cluster CRC16 Slot Allocation & Hash-Tag Routing

Redis Cluster partitions keys across 16,384 hash slots. Multi-key Lua scripts (`moveToActive`, `moveToFinished`, `addBulk`) require that all evaluated keys belong to the **same hash slot**, or Redis aborts with a `CROSSSLOT Keys in request don't hash to the same slot` error.

OxMQ guarantees cluster safety via automated hash-tags `{prefix:queue}` and a deterministic 7-tier precedence hierarchy:

<div style="margin: 24px 0; border-radius: 12px; overflow: hidden; border: 1px solid rgba(255, 255, 255, 0.1); box-shadow: 0 10px 30px rgba(0,0,0,0.5);">
  <img src="/assets/oxmq-namespace-hierarchy.svg" alt="Redis Cluster Hash-Tag Routing & 7-Tier Precedence Ladder" style="width: 100%; display: block;" />
</div>

When building cross-queue DAG workflows, use `FlowProducer.forCluster("{myWorkflow}")` to ensure parents and children share the identical cluster slot.

---

## 7. OpenTelemetry Distributed Tracing Protocol

OxMQ natively propagates W3C Trace Context across queues, workers, and microservices:

<div style="margin: 24px 0; border-radius: 12px; overflow: hidden; border: 1px solid rgba(255, 255, 255, 0.1); box-shadow: 0 10px 30px rgba(0,0,0,0.5);">
  <img src="/assets/oxmq-distributed-tracing.svg" alt="OpenTelemetry W3C Distributed Tracing Protocol" style="width: 100%; display: block;" />
</div>

---

## 8. Virtual Thread Concurrency vs Platform Threads

When tasks perform blocking I/O (such as JDBC database queries, third-party REST API calls, or file reads), Java 21 Project Loom unmounts the Virtual Thread from its underlying OS carrier thread:

```
Platform Threads (Java 17 LTS):
[OS Carrier Thread #1] ====> [Blocks on Database Query (100ms)] ====> CPU Idle / Thread Pinned

Virtual Threads (Java 21 Loom):
[OS Carrier Thread #1] ====> [Task A blocks on DB]
                           |
                           +---> Carrier thread immediately switches to Task B!
                                 (Task A virtual thread unmounts in user space with ~1 KB heap)
```

- **Memory Footprint**: ~1 KB heap per virtual thread vs ~1 MB stack per platform thread.
- **Concurrency Limit**: 10,000+ concurrent workers on a single JVM node with zero carrier thread starvation.
- **Graceful Fallback**: On Java 17 LTS runtimes, OxMQ's `DispatcherExecutorFactory` transparently falls back to an optimized dynamic platform thread pool.

---

## 9. Multi-Tenant Virtual Groups & Fair Share Scheduling

In multi-tenant SaaS environments, noisy neighbors can flood queues with thousands of requests, starving smaller tenants. OxMQ's **Virtual Groups** engine solves this via deterministic round-robin arbitration:

<div style="margin: 24px 0; border-radius: 12px; overflow: hidden; border: 1px solid rgba(255, 255, 255, 0.1); box-shadow: 0 10px 30px rgba(0,0,0,0.5);">
  <img src="/assets/oxmq-virtual-groups.svg" alt="Multi-Tenant Virtual Groups & Fair Circular Scheduling Architecture" style="width: 100%; display: block;" />
</div>

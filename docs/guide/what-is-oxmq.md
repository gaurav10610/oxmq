# What is OxMQ?

**OxMQ** brings [BullMQ](https://github.com/taskforcesh/bullmq)'s proven Redis job-queue architecture to **Java 17+ and Java 21+ (Project Loom)** — no Node.js worker fleet required.

It executes **64 unmodified upstream BullMQ v6.7.16 Lua scripts** (+ 72 shared includes) directly inside Redis, so Java and Node.js services can share the same queues and monitor everything in [Bull-Board](https://github.com/felixmosh/bull-board).

---

## The Problem

Java teams building background job processing usually hit one of three trade-offs:

1. **Kafka / RabbitMQ** — great for event streaming, heavy to operate for delayed retries, rate limits, DAG workflows, and ad-hoc job cancellation.
2. **Legacy Java Redis queues** — built around fixed OS thread pools that stall or eat RAM under blocking I/O (HTTP APIs, DB queries, LLM calls).
3. **BullMQ parity gap** — Node.js teams had BullMQ (and BullMQ Pro features like Groups and Batching), with no wire-compatible Java equivalent.

---

## What OxMQ Gives You

- **Virtual Threads with Java 17 fallback** — runs I/O-bound workers on Java 21 Project Loom; automatically falls back to a platform thread pool on Java 17 LTS.
- **Unmodified BullMQ v6.7.16 Lua** — byte-for-byte SHA-256 verified (`./scripts/sync-bullmq-lua.sh --verify`) for true JS ↔ Java interoperability.
- **Virtual Queue Groups (Apache 2.0)** — fair round-robin multi-tenancy, intra-group priority, per-group concurrency & rate limits, and crash self-healing (`repairGroup`).
- **Atomic Batch Dequeue & Partial Failures** — `OxmqBatchWorker` with `maxBatchBytes` heap guard and strict `groupAffinity`.
- **DAG Workflows (`FlowProducer`)** — atomic parent-child trees with `deferParentRelease` and Redis Cluster `{tag}` slot safety.
- **Request-Reply & Cancellation** — `waitUntilFinished` via Redis Streams and cluster-wide `cancelJob(id, reason)` over Pub/Sub.
- **Service-Level Isolation** — isolate microservices on one shared Redis cluster using `oxmq.prefix` (or `spring.application.name`).
- **Memory Guardrails** — atomic `KeepJobs` retention, `maxLenEvents` stream trimming, and optional `JobInterceptor` backpressure gates (`skipAttempt: true`).
- **Spring Boot 3 Starter** — `@EnableOxmq`, `@OxmqListener`, `@OxmqBatchListener`, `@OxmqHandler`, Actuator `/actuator/oxmq-groups`, and opt-in `@EnableOxmqOutbox`.

---

## High-Level Architecture

<div style="margin: 1.5rem 0; border-radius: 12px; overflow: hidden;">
  <img src="/assets/oxmq-architecture.svg" alt="OxMQ Architecture Diagram" style="width: 100%; display: block;" />
</div>

---

## Next Steps

- [Quickstart Guide](/guide/quickstart) — build your first queue and worker in 5 minutes.
- [Spring Boot 3+ Starter](/guide/spring-boot) — declarative `@OxmqListener` setup.
- [Migrating from BullMQ](/guide/migrating-from-bullmq) — side-by-side TS ↔ Java API mapping.
- [Virtual Threads](/guide/virtual-threads) — how Loom concurrency works in OxMQ.

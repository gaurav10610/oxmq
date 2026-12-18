# Architectural Comparison: OxMQ vs. BullMQ

An objective engineering comparison of **OxMQ** (Java 17+ / Java 21 Project Loom) against **BullMQ OSS** (MIT), **BullMQ Pro** (commercial), and alternative JVM schedulers.

OxMQ executes **64 unmodified upstream BullMQ v6.7.16 Lua scripts** (plus **72 shared includes**) directly inside Redis, ensuring canonical wire-format compatibility while adding **12 Apache 2.0 extension scripts** (`lua/extensions/`) for multi-tenant Virtual Queue Groups and atomic Batch Dequeue.

---

## OxMQ vs. BullMQ OSS vs. BullMQ Pro

| Capability | OxMQ (Apache 2.0, Free) | BullMQ OSS (MIT, Free) | BullMQ Pro (Commercial) |
| :--- | :---: | :---: | :---: |
| **Target Runtime** | Java 17+ LTS / Java 21+ Loom | Node.js / TypeScript | Node.js / TypeScript |
| **Concurrency Model** | Virtual Threads (Loom) / Platform pool (Java 17) | Single-threaded event loop + sandboxed workers | Single-threaded event loop + sandboxed workers |
| **Upstream BullMQ Lua Scripts** | **64 unmodified v6.7.16 scripts + 72 includes** | Native BullMQ scripts | Native + proprietary Pro scripts |
| **Job States, Retries, Backoff, Delays, Priority** | Built-in | Built-in | Built-in |
| **Parent-Child DAGs (`FlowProducer`, `getFlow`, `getDependencies`)** | Built-in (`deferParentRelease` race-free insert) | Built-in (MIT OSS) | Built-in |
| **Job Cancellation (`cancelJob` / `AbortController`)** | Built-in (cluster Pub/Sub `<queue>:control`) | Built-in (MIT OSS) | Built-in |
| **Deduplication & `keepLastIfActive`** | Built-in (`de:` / `dn:` TTL + query/release) | Built-in (MIT OSS) | Built-in |
| **Recurring Job Schedulers (Cron / Every)** | Built-in | Built-in (MIT OSS) | Built-in |
| **Global Rate Limit & Concurrency** | Built-in | Built-in (MIT OSS) | Built-in |
| **Bull-Board Web UI Compatibility** | Native (zero Node.js code needed) | Native | Native |
| **Virtual Queue Groups (fair round-robin)** | **Built-in (`lua/extensions/`, Apache 2.0)** | Not included | **Commercial license** |
| **Intra-Group Priority & `maxSize` Bounds** | **Built-in** | Not included | **Commercial license** |
| **Per-Group Concurrency Overrides** | **Built-in (`setGroupConcurrency`)** | Not included | **Commercial license** |
| **Windowed Group Rate Limit & Cooldown** | **Built-in (`setGroupRateLimit` 2-arg / 3-arg)** | Not included | **Commercial license** |
| **Group Pause / Resume / Delete / Repair** | **Built-in (`repairGroup`, `repairMaxedGroups`)** | Not included | **Commercial license** |
| **Atomic Batch Dequeue with Group Affinity** | **Built-in (`OxmqBatchWorker`, `job.getBatch()`)** | Not included | **Commercial license (`WorkerPro`)** |
| **Item-Level Batch Partial Failure** | **Built-in (`job.setAsFailed(err)`)** | Not included | **Commercial license** |
| **Reactive Stream Processors** | **Built-in (`reactiveProcessor`, `Flux`, `Mono`, `Flow.Publisher`)** | Not included | **Commercial license (Observables)** |
| **Per-Job-Type Watchdog Timeouts** | **Built-in (`worker.jobTimeout(name, dur)`, `@OxmqListener.jobTimeouts`)** | Manual timer wrappers | Manual timer wrappers |
| **Job Checkpointing / Resumable Steps** | **Built-in (`job.checkpoint(step, state)`)** | Manual persistence | Manual persistence |
| **Spring Boot 3 Starter & Actuator** | **Built-in (`@EnableOxmq`, `@OxmqListener`, `/actuator/oxmq-groups`)** | N/A (Node.js) | N/A (Node.js) |
| **Outbox SPI (`@EnableOxmqOutbox`)** | Opt-in SPI + built-in `InMemoryOxmqOutboxRepository` (bring your own JDBC/JPA repo for durable DB outbox) | External CDC / custom | External CDC / custom |
| **OpenTelemetry W3C Trace Context** | Built-in (`traceparent`, `tracestate`) | Optional OTel plugin | Optional OTel plugin |
| **Distributed Pub/Sub Relay (`OxmqRelay`)** | Built-in (wildcards `*` / `>`, retained msgs, heartbeats) | N/A (Relay scripts in v6.7+) | N/A |

> **Accuracy note**: `FlowProducer` / `getFlow`, `getDependencies`, deduplication, and cancellation are **MIT open source** in BullMQ — OxMQ celebrates upstream BullMQ and never mischaracterizes MIT features as paywalled. The features historically unique to BullMQ Pro are **Groups**, **Batches with group affinity & partial failure**, and **Observables / Reactive streams** — all implemented openly in OxMQ under Apache 2.0.

---

## Landscape Comparison (Java & Polyglot)

| Dimension | OxMQ (Java 17/21) | BullMQ (Node.js) | JobRunr (Java) | Quartz (Java) | Kafka / RabbitMQ |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Primary Backing Store** | Redis 6.2+ / 7.x | Redis 6.2+ / 7.x | SQL / NoSQL | SQL (JDBC) | Dedicated broker cluster |
| **Core Model** | Distributed jobs, groups & DAGs | Distributed jobs & DAGs | Background methods | Cron / trigger scheduling | Streaming / messaging |
| **Virtual Queue Groups** | Built-in (free) | Pro license | Pro license | Manual | Manual partitioning |
| **Parent-Child DAGs** | Native `FlowProducer` | Native `FlowProducer` | Pro batches | Manual | External orchestrator |
| **Polyglot JS ↔ Java** | Yes (exact BullMQ wire format) | Yes | No | No | Yes |
| **Operational Footprint** | Reuses existing Redis | Reuses existing Redis | Reuses existing DB | Reuses existing DB | Heavy cluster ops |
| **Web UI** | Bull-Board UI | Bull-Board UI | Built-in dashboard | Third-party | Broker UI |

---

## When to Choose OxMQ

- You run **Java 17+ / 21+ (especially Spring Boot 3)** and want BullMQ's Redis-backed job semantics without running a Node.js worker fleet.
- You already operate **Redis** and want multi-tenant **fair round-robin Virtual Queue Groups**, **per-group rate limits**, **batch dequeue with group affinity**, and **DAG flows** under **Apache 2.0**.
- You need **polyglot interoperability**: a Node.js API can enqueue via BullMQ and a Java 21 Loom worker can execute via OxMQ on the exact same Redis keys (and monitor both in **Bull-Board**).
- You want **verifiable upstream parity**: run `./scripts/sync-bullmq-lua.sh --verify` to prove all 136 upstream BullMQ v6.7.16 Lua files are unmodified.

## Measuring Performance in Your Environment

Throughput depends heavily on Redis RTT, payload size, persistence (`AOF` vs `RDB`), and business logic. Reproduce JMH microbenchmarks directly against your own Redis instance:

```bash
mvn clean package -pl oxmq-benchmarks -DskipTests
java -jar oxmq-benchmarks/target/benchmarks.jar -f 1 -wi 3 -i 5
```

For end-to-end scale runners (requires a dedicated Redis instance):

```bash
mvn exec:java -pl oxmq-benchmarks \
  -Dexec.mainClass=io.oxmq.benchmarks.InflectionPointBenchmarkRunner \
  -Doxmq.benchmark.allowFlushDb=true
```

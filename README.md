<p align="center">
  <img src="docs/assets/oxmq-icon.png" alt="OxMQ Logo" width="128" style="border-radius: 20px;">
</p>

<h1 align="center">OxMQ</h1>

<p align="center">
  <b>The Distributed Job Queue &amp; DAG Workflow Engine for Java 17+ &amp; Java 21 Loom</b><br/>
  <i>BullMQ v6.7.16 Wire Parity • Virtual Queue Groups • Batch Dequeue • Spring Boot 3 Starter • Apache 2.0</i>
</p>

<p align="center">
  <a href="https://gaurav10610.github.io/oxmq/"><img src="https://img.shields.io/badge/Docs-GitHub%20Pages-blue.svg" alt="Documentation"></a>
  <a href="https://github.com/gaurav10610/oxmq/releases/tag/v1.11.0"><img src="https://img.shields.io/badge/Release-v1.11.0-blue.svg" alt="Release v1.11.0"></a>
  <a href="https://github.com/gaurav10610/oxmq/packages"><img src="https://img.shields.io/badge/GitHub%20Packages-v1.11.0-181717.svg" alt="GitHub Packages v1.11.0"></a>
  <a href="https://opensource.org/licenses/Apache-2.0"><img src="https://img.shields.io/badge/License-Apache%202.0-blue.svg" alt="Apache 2.0 License"></a>
  <a href="https://openjdk.org/projects/jdk/17/"><img src="https://img.shields.io/badge/Java-17%2B%20%7C%2021%2B%20LTS-orange.svg" alt="Java 17+ and 21+ LTS"></a>
  <a href="https://spring.io/projects/spring-boot"><img src="https://img.shields.io/badge/Spring%20Boot-3.x-6DB33F.svg" alt="Spring Boot 3"></a>
  <a href="https://github.com/taskforcesh/bullmq/releases/tag/v6.7.16"><img src="https://img.shields.io/badge/BullMQ%20Lua-v6.7.16%20unmodified-magenta.svg" alt="BullMQ v6.7.16 Lua Unmodified"></a>
</p>

<p align="center">
  <a href="https://gaurav10610.github.io/oxmq/"><b>Documentation</b></a> •
  <a href="https://gaurav10610.github.io/oxmq/guide/quickstart"><b>Quickstart</b></a> •
  <a href="https://gaurav10610.github.io/oxmq/guide/migrating-from-bullmq"><b>Migrating from BullMQ</b></a> •
  <a href="https://gaurav10610.github.io/oxmq/guide/spring-boot"><b>Spring Boot 3 Guide</b></a> •
  <a href="https://gaurav10610.github.io/oxmq/ARCHITECTURE"><b>Architecture</b></a>
</p>

---

## Why OxMQ?

**OxMQ** brings [BullMQ](https://github.com/taskforcesh/bullmq)'s proven Redis architecture to **Java 17+ and Java 21+ (Project Loom)** without requiring a Node.js worker fleet.

OxMQ executes **64 unmodified upstream BullMQ v6.7.16 command Lua scripts** (plus **72 unmodified shared includes**, verified byte-for-byte via SHA-256) directly inside Redis, keeping upstream syncs effortless via `./scripts/sync-bullmq-lua.sh --verify`. On top of that, **12 isolated Apache 2.0 extension scripts** (`lua/extensions/`) deliver the multi-tenant capabilities typically gated behind BullMQ Pro — fair round-robin **Virtual Queue Groups**, windowed per-group rate limits, **atomic batch dequeue with group affinity**, and **partial batch failures** — all free under Apache 2.0.

```mermaid
flowchart LR
    P["Java / Spring Boot Producers<br/>(or Node.js BullMQ)"] -->|enqueue| R[("Redis 6.2+ / 7.x<br/>bull:&lt;queue&gt;:*")]
    R -->|64 unmodified BullMQ v6.7.16 Lua<br/>+ 12 Apache 2.0 group/batch Lua| W["OxMQ Workers<br/>(Java 21 Loom / Java 17 Pool)"]
    R -.-> BB["Bull-Board Web UI"]
    W -.-> OT["Micrometer / Prometheus<br/>& W3C Trace Context"]
```

---

## Key Capabilities

- **Project Loom Virtual Threads**: Runs I/O-bound workers on Java 21 Virtual Threads with automatic platform thread-pool fallback on Java 17 LTS.
- **Unmodified Upstream BullMQ v6.7.16 Lua Parity**: 64 command scripts + 72 shared includes copied byte-for-byte from `bullmq@6.7.16` (MIT), verified by SHA-256 manifest in CI. Seamless polyglot interoperability (Java ↔ Node.js) and native [Bull-Board](https://github.com/felixmosh/bull-board) monitoring.
- **Virtual Queue Groups (Apache 2.0)**: O(1) fair circular round-robin scheduling, intra-group priority (`priority * 2^32 + counter`), per-group concurrency caps & overrides (`groups:concurrency`), bounded backlogs (`maxSize`), delayed group jobs (`groups:delayed`), immediate cooldowns (`setGroupRateLimit(gid, Duration)`), persistent windowed quotas (`setGroupRateLimit(gid, max, Duration)`), pause/resume/delete, and crash self-healing (`repairGroup`).
- **Atomic Batch Dequeue & Partial Failures**: `OxmqBatchWorker` pops up to *N* jobs atomically with `minBatchSize`, `maxBatchBytes` JSON byte budget, strict `groupAffinity`, `JobInterceptor` hooks, and item-level `job.setAsFailed(err)`.
- **Reactive Stream Processors**: Process jobs returning `Flow.Publisher`, Project Reactor `Flux`/`Mono`, or `Future` with cooperative progress checkpoints.
- **Race-Free Parent-Child DAGs (`FlowProducer`)**: BullMQ v6.7+ `deferParentRelease` + `releaseParentIfNoPendingDependencies-2.lua`, Redis Cluster `{tag}` slot safety, `getFlow()`, `getDependencies()`, and dynamic runtime child spawning (`job.addChild` / `job.addChildren`).
- **Cluster-Wide Job Cancellation**: Delimiter-safe Pub/Sub control channel (`queue.cancelJob(id, reason)`) interrupts active threads across worker pods, even for job IDs or reasons containing colons.
- **Watchdog Timeouts & Checkpointing**: Per-job-type execution timeouts via `worker.jobTimeout(taskName, Duration)` or `@OxmqListener(jobTimeouts = {"task:5000"})`, plus resumable `job.checkpoint(step, state)`.
- **Spring Boot 3 Starter**: `@EnableOxmq`, `@OxmqListener`, `@OxmqBatchListener`, multi-handler `@OxmqHandler`, `OxmqTemplate`, Actuator health check & `/actuator/oxmq-groups`, plus opt-in outbox SPI (`@EnableOxmqOutbox` with `InMemoryOxmqOutboxRepository`).
- **Distributed Pub/Sub Relay (`OxmqRelay`)**: Hierarchical wildcards (`*` and `>`), retained messages with TTL, heartbeat node leases, and FIFO off-Netty dispatch.
- **Plugins & Telemetry**: `GroupRateLimiterPlugin`, `RateLimitSentinelPlugin` (429/503 cooldowns), `PriorityQuotaGovernorPlugin`, `AdaptiveRateLimiterPlugin` (AIMD), `CheckpointStatePlugin`, Micrometer/Prometheus metrics, and W3C `TraceContext`.

---

## Quickstart

### 1. Add Dependency

Download release JARs directly from [GitHub Releases](https://github.com/gaurav10610/oxmq/releases/tag/v1.11.0), install from GitHub Packages (`https://maven.pkg.github.com/gaurav10610/oxmq`), or build locally:

```bash
git clone https://github.com/gaurav10610/oxmq.git
cd oxmq
mvn install -DskipTests
```

```xml
<dependency>
    <groupId>io.github.gaurav10610</groupId>
    <artifactId>oxmq-core</artifactId>
    <version>1.11.0</version>
</dependency>
```

*(For Spring Boot 3, use `oxmq-spring-boot-starter`.)*

> **Note:** Maven Central publication is planned once Sonatype Central signing secrets are configured. Today, artifacts are distributed via GitHub Releases and GitHub Packages.

### 2. Start Redis & Optional Observability Stack

```bash
docker compose up -d redis          # Redis 7 only
# or full local stack (Redis 7 + Bull-Board :3000 + Prometheus :9090 + Grafana :3001)
docker compose up -d
```

### 3. Standalone Java Example

```java
import io.oxmq.OxmqQueue;
import io.oxmq.OxmqWorker;
import io.oxmq.model.JobOptions;
import io.oxmq.model.KeepJobs;
import java.time.Duration;

OxmqQueue<OrderData> queue = OxmqQueue.<OrderData>builder()
        .name("orders")
        .redisUri("redis://localhost:6379")
        .payloadClass(OrderData.class)
        .build();

OxmqWorker<OrderData> worker = OxmqWorker.<OrderData>builder()
        .queueName("orders")
        .redisUri("redis://localhost:6379")
        .concurrency(100) // Virtual Threads on Java 21+, platform pool on Java 17
        .processor(job -> processPayment(job.getData()))
        .build();
worker.start();

queue.add("process-order", new OrderData("ord_101", 99.00), JobOptions.builder()
        .attempts(3)
        .exponentialBackoff(Duration.ofSeconds(1), Duration.ofSeconds(30))
        .removeOnComplete(KeepJobs.count(1000))
        .build());
```

### 4. Spring Boot 3 Listener

```java
@Component
public class PaymentOrderListener {

    @OxmqListener(queue = "orders", concurrency = 50, jobTimeouts = {"charge:10000"})
    public void handleOrder(Job<OrderData> job) {
        paymentGateway.charge(job.getData());
    }
}
```

---

## Comparison: OxMQ vs. BullMQ OSS vs. BullMQ Pro

| Capability | OxMQ (Apache 2.0) | BullMQ OSS (MIT) | BullMQ Pro (Commercial) |
| :--- | :---: | :---: | :---: |
| **Runtime** | Java 17+ / Java 21+ Loom | Node.js / TypeScript | Node.js / TypeScript |
| **BullMQ Core Lua Scripts** | **64 unmodified v6.7.16 + 72 includes** | Native | Native + proprietary |
| **Flows (`FlowProducer`, `getFlow`), Dedup, Cancellation** | Built-in | Built-in (MIT OSS) | Built-in |
| **Virtual Queue Groups (fair round-robin)** | **Built-in (`lua/extensions/`)** | — | Commercial license |
| **Group Priority, Concurrency & Windowed Rate Limits** | **Built-in** | — | Commercial license |
| **Batch Worker (`groupAffinity` & partial failure)** | **Built-in (`OxmqBatchWorker`)** | — | Commercial license |
| **Reactive Stream Processors** | **Built-in (`Flux`/`Mono`/`Flow.Publisher`)** | — | Commercial license |
| **Spring Boot 3 Starter & Actuator** | **Built-in (`/actuator/oxmq-groups`)** | N/A | N/A |
| **Bull-Board Web UI** | Native | Native | Native |

See the full **[OxMQ vs. BullMQ](https://gaurav10610.github.io/oxmq/COMPARISON)** and **[OxMQ vs. JobRunr vs. Quartz](https://gaurav10610.github.io/oxmq/guide/oxmq-vs-jobrunr-quartz)** comparisons.

---

## Verifying Upstream BullMQ Lua Integrity

```bash
./scripts/sync-bullmq-lua.sh --verify
```

All 136 upstream files (`oxmq-core/src/main/resources/lua/*.lua` and `includes/*.lua`) are checked against `BULLMQ_LUA_SHA256SUMS` automatically in `LuaScriptManagerTest` and GitHub Actions CI.

---

## Documentation

Visit the **[Official Documentation Site](https://gaurav10610.github.io/oxmq/)**:

- **Getting Started**: [What is OxMQ?](https://gaurav10610.github.io/oxmq/guide/what-is-oxmq) • [Quickstart](https://gaurav10610.github.io/oxmq/guide/quickstart) • [Spring Boot 3](https://gaurav10610.github.io/oxmq/guide/spring-boot) • [Configuration](https://gaurav10610.github.io/oxmq/guide/configuration)
- **Evaluations & Migrations**: [Migrating from BullMQ](https://gaurav10610.github.io/oxmq/guide/migrating-from-bullmq) • [OxMQ vs. BullMQ](https://gaurav10610.github.io/oxmq/COMPARISON) • [OxMQ vs. JobRunr vs. Quartz](https://gaurav10610.github.io/oxmq/guide/oxmq-vs-jobrunr-quartz)
- **Patterns**: [Virtual Queue Groups](https://gaurav10610.github.io/oxmq/patterns/virtual-queue-groups) • [Batch Dequeue](https://gaurav10610.github.io/oxmq/patterns/batch-dequeue) • [Distributed Cancellation](https://gaurav10610.github.io/oxmq/patterns/distributed-cancellation) • [Distributed Relay](https://gaurav10610.github.io/oxmq/patterns/distributed-relay) • [Outbox SPI](https://gaurav10610.github.io/oxmq/patterns/transactional-outbox)
- **Internals & Ops**: [Architecture](https://gaurav10610.github.io/oxmq/ARCHITECTURE) • [64 + 12 Lua Scripts Catalog](https://gaurav10610.github.io/oxmq/operations/lua-scripts-catalog) • [Redis Topology](https://gaurav10610.github.io/oxmq/operations/redis-topology) • [Bull-Board](https://gaurav10610.github.io/oxmq/interop/bull-board) • [OxDoc 365 Showcase](https://gaurav10610.github.io/oxmq/guide/oxdoc-365)

---

## License & Attribution

- OxMQ engine, Spring Boot starter, and `lua/extensions/` (12 scripts): **[Apache License 2.0](LICENSE)**.
- Upstream BullMQ v6.7.16 Lua scripts (64 commands + 72 includes): **[MIT License](oxmq-core/src/main/resources/lua/BULLMQ_ATTRIBUTION.md)** (redistributed unmodified).

Created and maintained by **[Gaurav Kumar Yadav](https://www.linkedin.com/in/gaurav-kumar-yadav-6125817a/)** ([@gaurav10610](https://github.com/gaurav10610)).

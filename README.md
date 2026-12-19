<p align="center">
  <img src="docs/assets/oxmq-icon.png" alt="OxMQ Logo" width="128" style="border-radius: 20px;">
</p>

<h1 align="center">OxMQ</h1>

<p align="center">
  <b>The Distributed Job Queue &amp; DAG Workflow Engine for Java 17+ &amp; Java 21 Loom</b><br/>
  <i>BullMQ v6.7.16 Wire Parity • Virtual Queue Groups • Batch Dequeue • Spring Boot 3 Starter • Apache 2.0</i>
</p>

<p align="center">
  <a href="https://central.sonatype.com/artifact/io.github.gaurav10610/oxmq-core"><img src="https://img.shields.io/maven-central/v/io.github.gaurav10610/oxmq-core?label=Maven%20Central&color=blue" alt="Maven Central"></a>
  <a href="https://gaurav10610.github.io/oxmq/"><img src="https://img.shields.io/badge/Docs-GitHub%20Pages-blue.svg" alt="Documentation"></a>
  <a href="https://opensource.org/licenses/Apache-2.0"><img src="https://img.shields.io/badge/License-Apache%202.0-blue.svg" alt="Apache 2.0 License"></a>
  <a href="https://openjdk.org/projects/jdk/17/"><img src="https://img.shields.io/badge/Java-17%2B%20%7C%2021%2B%20Loom-orange.svg" alt="Java 17+ and 21+"></a>
  <a href="https://spring.io/projects/spring-boot"><img src="https://img.shields.io/badge/Spring%20Boot-3.x-6DB33F.svg" alt="Spring Boot 3"></a>
  <a href="https://github.com/taskforcesh/bullmq/releases/tag/v6.7.16"><img src="https://img.shields.io/badge/BullMQ%20Lua-v6.7.16-magenta.svg" alt="BullMQ v6.7.16 Lua"></a>
</p>

<p align="center">
  <a href="https://gaurav10610.github.io/oxmq/"><b>Documentation</b></a> •
  <a href="https://gaurav10610.github.io/oxmq/guide/quickstart"><b>Quickstart</b></a> •
  <a href="https://gaurav10610.github.io/oxmq/guide/migrating-from-bullmq"><b>Migrating from BullMQ</b></a> •
  <a href="https://gaurav10610.github.io/oxmq/guide/spring-boot"><b>Spring Boot 3 Guide</b></a> •
  <a href="https://gaurav10610.github.io/oxmq/ARCHITECTURE"><b>Architecture</b></a>
</p>

---

<p align="center">
  <img src="docs/public/assets/oxmq-architecture.svg" alt="OxMQ Distributed Job &amp; Workflow Engine Architecture" width="100%">
</p>

## How It Works (in 10 Seconds)

1. **Enqueue from Java** (`OxmqQueue` or `OxmqTemplate`) → stored atomically in Redis via **64 unmodified BullMQ v6.7.16 Lua scripts** (+ 72 includes).
2. **Process on Virtual Threads** (`OxmqWorker`, `OxmqBatchWorker`, or `@OxmqListener`) → Java 21 Project Loom with automatic Java 17 fallback.
3. **Inspect & interoperate** → share the exact same Redis keys with Node.js BullMQ workers and monitor live in **Bull-Board** or **Grafana**.

**Multi-tenant features included free (Apache 2.0):** **12 isolated extension scripts** (`lua/extensions/`) add fair round-robin **Virtual Queue Groups**, per-group rate limits, **atomic batch dequeue with group affinity**, and **partial batch failures** — without touching upstream BullMQ scripts.

---

## Key Capabilities

- **Java 21 Virtual Threads** — high I/O concurrency with automatic Java 17 platform-pool fallback.
- **Unmodified BullMQ v6.7.16 Lua** — byte-for-byte SHA-256 verified (`./scripts/sync-bullmq-lua.sh --verify`).
- **Virtual Queue Groups (Apache 2.0)** — O(1) fair round-robin, intra-group priority, concurrency caps, rate limits, pause/resume, and `repairGroup`.
- **Atomic Batch Dequeue** — `OxmqBatchWorker` with `minBatchSize`, `maxBatchBytes`, strict `groupAffinity`, and item-level `job.setAsFailed(err)`.
- **Parent-Child DAGs (`FlowProducer`)** — race-free `deferParentRelease`, Redis Cluster `{tag}` routing, `getFlow()`, and runtime child spawning.
- **Request-Reply & Cancellation** — `waitUntilFinished` via Redis Streams and cluster-wide `cancelJob(id, reason)` over Pub/Sub.
- **Reactive Processors** — native support for `Flux`, `Mono`, and `Flow.Publisher` with progress checkpoints.
- **Spring Boot 3 Starter** — `@EnableOxmq`, `@OxmqListener`, `@OxmqBatchListener`, `@OxmqHandler`, Actuator `/actuator/oxmq-groups`, and opt-in `@EnableOxmqOutbox`.
- **Observability & Control Plane** — Micrometer/Prometheus metrics, W3C `TraceContext`, `OxmqRelay` wildcard Pub/Sub, and 5 built-in `JobInterceptor` plugins.

---

## Quickstart

### 1. Add Dependency

Published on **[Maven Central](https://central.sonatype.com/artifact/io.github.gaurav10610/oxmq-core)** — no custom repository or token required:

```xml
<dependency>
    <groupId>io.github.gaurav10610</groupId>
    <artifactId>oxmq-core</artifactId>
    <version>1.11.0</version>
</dependency>
```

*(For Spring Boot 3, use `oxmq-spring-boot-starter`. Gradle: `implementation("io.github.gaurav10610:oxmq-core:1.11.0")`. Also mirrored on [GitHub Releases](https://github.com/gaurav10610/oxmq/releases/tag/v1.11.0) and [GitHub Packages](https://github.com/gaurav10610/oxmq/packages).)*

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

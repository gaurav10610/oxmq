---
layout: home

hero:
  name: "OxMQ"
  text: "The Virtual Thread-Native Distributed Queue for Java 17+ & 21"
  tagline: "The modern Java alternative to BullMQ. Powered by Project Loom Virtual Threads, official BullMQ Lua scripts, native Context Isolation, and Request-Reply workflows."
  image:
    src: /assets/oxmq-logo.png
    alt: OxMQ Logo
  actions:
    - theme: brand
      text: Get Started
      link: /guide/what-is-oxmq
    - theme: alt
      text: Spring Boot Guide
      link: /guide/spring-boot
    - theme: alt
      text: View on GitHub
      link: https://github.com/gaurav10610/oxmq

features:
  - icon: 🚀
    title: Project Loom Virtual Threads
    details: Run thousands of concurrent blocking I/O jobs on Java 21 Virtual Threads (~1 KB each) with automatic Java 17 platform-pool fallback.
  - icon: ⚡
    title: Unmodified BullMQ v6.7.16 Lua
    details: 64 upstream command scripts + 72 shared includes verified byte-for-byte via SHA-256. Share Redis queues directly with Node.js BullMQ.
  - icon: ⚖️
    title: Virtual Queue Groups (Apache 2.0)
    details: Stop noisy neighbors with O(1) fair round-robin, intra-group priority, per-group concurrency caps, rate limits, and crash self-healing.
  - icon: 📦
    title: Atomic Batch Dequeue
    details: Pop up to N jobs in one Redis roundtrip with maxBatchBytes heap guards, strict groupAffinity, and item-level partial failures.
  - icon: 🌲
    title: Parent-Child DAGs (FlowProducer)
    details: Atomic workflow trees with deferParentRelease, Redis Cluster hash-tag safety, and automatic child result aggregation.
  - icon: 🔄
    title: Request-Reply & Cancellation
    details: Await job results via Redis Streams (waitUntilFinished) and interrupt active workers cluster-wide over Pub/Sub.
  - icon: 🍃
    title: Spring Boot 3 Starter
    details: Declarative @OxmqListener, @OxmqBatchListener, @OxmqHandler, Actuator endpoints, and opt-in @EnableOxmqOutbox SPI.
  - icon: 📊
    title: Bull-Board, Prometheus & Tracing
    details: Zero-config Bull-Board UI, Micrometer/Grafana dashboards, W3C TraceContext propagation, and 5 built-in JobInterceptor plugins.
---

## System Architecture

<div style="margin: 1.5rem 0 2rem 0; border-radius: 14px; overflow: hidden;">
  <img src="/assets/oxmq-architecture.svg" alt="OxMQ Distributed Job & Workflow Engine Architecture" style="width: 100%; display: block;" />
  <p style="font-size: 0.9rem; color: #94a3b8; text-align: center; margin: 0.8rem 0 0.4rem 0;">
    <em>64 unmodified BullMQ v6.7.16 Lua scripts (+ 72 includes) • 12 Apache 2.0 extensions • Java 21 Loom / Java 17 LTS</em>
  </p>
</div>

## Get Started in 60 Seconds

::: code-group

```xml [Maven]
<dependency>
    <groupId>io.github.gaurav10610</groupId>
    <artifactId>oxmq-core</artifactId>
    <version>1.11.0</version>
</dependency>
<!-- Spring Boot 3: use oxmq-spring-boot-starter -->
```

```kotlin [Gradle]
implementation("io.github.gaurav10610:oxmq-core:1.11.0")
// Spring Boot 3: oxmq-spring-boot-starter:1.11.0
```

```java [Standalone Java]
OxmqQueue<OrderPayload> queue = OxmqQueue.<OrderPayload>builder()
        .name("orders")
        .redisUri("redis://localhost:6379")
        .payloadClass(OrderPayload.class)
        .build();

OxmqWorker<OrderPayload> worker = OxmqWorker.<OrderPayload>builder()
        .queueName("orders")
        .redisUri("redis://localhost:6379")
        .concurrency(100) // Virtual Threads on Java 21+
        .processor(job -> paymentGateway.charge(job.getData()))
        .build();
worker.start();

queue.add("charge-card", new OrderPayload("ord_101", 99.00),
        JobOptions.builder()
                .attempts(3)
                .exponentialBackoff(Duration.ofSeconds(1), Duration.ofSeconds(30))
                .removeOnComplete(KeepJobs.count(1000))
                .build());
```

```java [Spring Boot 3]
@Component
public class PaymentWorker {

    @OxmqListener(queue = "orders", concurrency = 50)
    public PaymentResult handlePayment(Job<OrderPayload> job) {
        job.updateProgress(50);
        return paymentGateway.charge(job.getData());
    }
}
```

```java [Batch Worker]
OxmqBatchWorker<AuditRecord> batchWorker = OxmqBatchWorker.<AuditRecord>builder()
        .queueName("audit-stream")
        .redisUri("redis://localhost:6379")
        .batchSize(100)
        .maxBatchBytes(16 * 1024 * 1024)
        .groupAffinity(true)
        .processor(batch -> {
            clickHouseService.batchInsert(batch.stream().map(Job::getData).toList());
            return "INSERTED_" + batch.size();
        })
        .build();
batchWorker.start();
```

```java [Virtual Groups]
// Isolate tenants inside one queue with fair round-robin
queue.add("export", payload, JobOptions.builder()
        .group(GroupOptions.builder().id("tenant-alpha").priority(1).build())
        .build());

// Enforce max 50 jobs per 5 seconds for one tenant
queue.setGroupRateLimit("tenant-alpha", 50, Duration.ofSeconds(5));
```

:::

---

## Why Teams Choose OxMQ

| Common Pain Point | How OxMQ Solves It |
| :--- | :--- |
| **Heavy OS thread pools** | Java 21 Virtual Threads unmount on blocking I/O (auto fallback on Java 17). |
| **Redis roundtrip overhead** | Atomic batch dequeue (`OxmqBatchWorker`) with `maxBatchBytes` memory guard. |
| **Noisy-neighbor starvation** | Fair round-robin Virtual Queue Groups with per-tenant concurrency & rate limits. |
| **Shared-Redis key collisions** | Automatic service-level prefix isolation (`oxmq.prefix` / `spring.application.name`). |
| **Unbounded Redis memory** | Atomic `KeepJobs` retention, `maxLenEvents` stream trimming, and 8 KB stack-trace cap. |
| **Cross-slot Cluster errors** | Hash-tag routing (`{prefix:queue}` and `FlowProducer.forCluster`) for multi-key Lua. |



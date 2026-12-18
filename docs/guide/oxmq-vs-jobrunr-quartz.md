# OxMQ vs. JobRunr vs. Quartz

Choosing a background job engine on the JVM usually comes down to **what infrastructure you already operate** and **what concurrency/orchestration semantics you need**.

| Dimension | OxMQ (Apache 2.0) | JobRunr (LGPL / Commercial Pro) | Quartz (Apache 2.0) |
| :--- | :--- | :--- | :--- |
| **Backing Store** | Redis 6.2+ / 7.x | SQL (Postgres/MySQL/Oracle) or NoSQL | SQL (JDBC) or RAM |
| **Core Strength** | High-concurrency jobs, multi-tenant groups, DAG flows, BullMQ polyglot parity | Zero-Redis Java lambda scheduling | Mature cron & calendar triggers |
| **Multi-Tenant Fair Queuing** | Built-in Virtual Queue Groups (`lua/extensions/`, free) | Commercial Pro (Priority / Dynamic Queues) | Manual custom tables/locks |
| **Rate Limiting** | Built-in global + per-group windowed quotas & 429 Sentinel | Commercial Pro | Manual |
| **Batch Processing** | Built-in atomic `OxmqBatchWorker` with group affinity & partial failure | Commercial Pro Batches | Manual |
| **Parent-Child DAGs** | Built-in `FlowProducer` (atomic Redis Lua + `deferParentRelease`) | Commercial Pro Continuations/Batches | Manual |
| **Polyglot Interop** | Direct wire parity with Node.js BullMQ v6.7.16 | JVM-only | JVM-only |
| **Web Dashboard** | Compatible with Bull-Board UI | Built-in web dashboard | Third-party add-ons |
| **Java 21 Virtual Threads** | Native (`Executors.newVirtualThreadPerTaskExecutor()` with Java 17 fallback) | Supported in newer versions | Traditional thread pool |

## Pick OxMQ when…
- You already run **Redis** and want **low-latency job dispatch** without polling a relational database.
- You need **multi-tenant isolation** (fair round-robin groups, per-group concurrency, per-group rate limits) or **atomic DAG workflows** under **Apache 2.0**.
- Your stack includes both **Node.js (BullMQ)** and **Java (Spring Boot 3)**.

## Pick JobRunr when…
- You want to avoid running Redis and prefer keeping background jobs inside your existing PostgreSQL/MySQL database with zero extra infrastructure.

## Pick Quartz when…
- Your primary workload is classic enterprise **calendar/cron triggers** with JDBC clustering and you do not need high-throughput job queues, flows, or multi-tenant fair queuing.

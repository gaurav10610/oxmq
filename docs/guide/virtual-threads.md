# Virtual Threads & Concurrency (Project Loom)

One of OxMQ's core architectural advantages is its native foundation on **Java 21 Project Loom Virtual Threads**.

---

## OS Platform Threads vs. Virtual Threads

| Dimension | Platform Threads (Java 17 fallback) | Virtual Threads (Java 21+ Loom) |
| :--- | :--- | :--- |
| **Stack Memory** | ~1 MB native stack per thread | ~1 KB heap when parked |
| **Blocking I/O** | Holds OS thread idle | Unmounts from carrier thread |
| **Concurrency Scaling** | Bounded by pool size (risks exhaustion) | Easily runs thousands of I/O jobs |
| **OxMQ Behavior** | `Executors.newFixedThreadPool(concurrency)` | `Executors.newVirtualThreadPerTaskExecutor()` |

---

## Why This Matters for Job Queues

1. **High I/O Concurrency** — HTTP calls, JDBC queries, and LLM requests unmount the virtual thread so carrier threads keep executing other jobs.
2. **Tiny Memory Footprint** — 1,000 parked virtual threads use ~1 MB of heap vs. ~1 GB of native stack for 1,000 platform threads.
3. **Simple Sizing** — set `concurrency = 100` or `1000` to match your downstream capacity without tuning complex OS thread pools.

---

## ☕ Java 17 LTS Compatibility & Graceful Fallback

OxMQ is compiled with `--release 17` to support both **Java 17 LTS** and **Java 21+ LTS**.

### Transparent Runtime Dispatching (`DispatcherExecutorFactory`)
When an `OxmqWorker` or `@OxmqListener` initializes:
1. **JVM Detection**: `DispatcherExecutorFactory` checks the runtime JVM version using `Runtime.version().feature()`.
2. **On Java 21+**: Spawns an unpinned `VirtualThreadPerTaskExecutor` (`Thread.ofVirtual()`), enabling massive concurrency with ~2 KB per task.
3. **On Java 17**: Transparently falls back to a tuned platform daemon thread pool sized to the worker's configured concurrency (`Executors.newFixedThreadPool(concurrency)`).

```java
// Under the hood in DispatcherExecutorFactory:
if (isVirtualThreadSupported() && useVirtualThreads) {
    return (ExecutorService) newVirtualThreadPerTaskExecutorMethod.invoke(null);
} else {
    log.info("Falling back to platform threads for worker '{}'", threadNamePrefix);
    return Executors.newFixedThreadPool(concurrency, platformThreadFactory);
}
```

This guarantees **zero code changes** when moving an application from Java 17 to Java 21 in production!

---

## 🛡️ Best Practices with Loom & OxMQ

1. **Size Downstream Connection Pools**: While Virtual Threads can handle thousands of concurrent operations, downstream systems (such as relational databases like PostgreSQL or MySQL) typically have connection limits. Ensure your HikariCP database pool or HTTP client limits are configured appropriately.
2. **Avoid Pinning**: Ensure your business logic does not execute blocking I/O inside `synchronized` blocks. Use `java.util.concurrent.locks.ReentrantLock` instead.
3. **Keep Redis Connections Adequate**: OxMQ workers acquire Redis connections to poll, extend locks, and report completion. Ensure connection pool limits are sized proportionally to active queues and workers.

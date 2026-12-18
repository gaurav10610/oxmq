# OxMQ v1.11.0 Release Notes

**Theme:** Upstream BullMQ v6.7.16 Exact Parity, Hardened Virtual Queue Groups & Batch Workers, Docker-Verified Stability, and Documentation Overhaul.

## Highlights

### 1. Byte-for-Byte BullMQ v6.7.16 Lua Parity (Unmodified Upstream)
- Upgraded upstream Lua scripts from 49 flattened v6.3.15 files to **64 unmodified upstream BullMQ v6.7.16 command scripts + 72 shared `includes/*.lua` modules (136 files total)** verified by SHA-256 manifest (`BULLMQ_LUA_SHA256SUMS`).
- Added automated sync & integrity verification script: [`scripts/sync-bullmq-lua.sh`](scripts/sync-bullmq-lua.sh) (supports `--verify`).
- Rewrote `LuaScriptManager` to recursively expand `--- @include "..."` directives with per-script deduplication and path-traversal protection.
- Added `releaseParentIfNoPendingDependencies-2.lua` (`deferParentRelease=true`) for race-free parent-child DAG insertion in `FlowProducer`.
- Kept all **12 Apache 2.0 OxMQ extension scripts** cleanly isolated under `oxmq-core/src/main/resources/lua/extensions/` with exact `-N.lua` key-count naming.

### 2. Core Engine & Virtual Queue Group Bug Fixes
- **`setGroupRateLimit` semantics fixed**: 2-arg `setGroupRateLimit(groupId, Duration)` applies an immediate cooldown (`groups:limited`); 3-arg `setGroupRateLimit(groupId, maxJobs, Duration)` registers a persistent windowed quota (`maxJobs:durationMs`) enforced atomically in `moveToActiveGroup-8.lua` and `moveToActiveBatchGroup-8.lua`.
- **Delayed group jobs (`groups:delayed`)**: Routed across `add()`, `addAsync()`, and `addBulk()`, recognized by `getState()`, `getJobState()`, `count(JobState.DELAYED)`, and protected by `removeOrphanedJobs`.
- **Intra-group priority counts fixed**: `getCountsPerPriorityForGroup()` now queries BullMQ's canonical `priority * 2^32 + counter` score range.
- **Paused + maxed group deadlock fixed**: `decrementGroupActive-5.lua` clears `groups:maxed` even when a group is paused so resuming drains remaining jobs.
- **Strict `groupAffinity` & interceptors in `OxmqBatchWorker`**: Never mixes non-group or cross-group jobs; runs `JobInterceptor` hooks (`beforeProcess`, `afterProcess`, `onError`); validates `moveToFinishedAsync` return codes; measures serialized JSON payload bytes for `maxBatchBytes`.
- **Atomic `RateLimiter`**: Fixed read-only Lua bug by replacing it with atomic fixed-window `INCR` + `PEXPIRE` script with SHA caching and `NOSCRIPT` fallback.
- **Ordered off-loop `OxmqRelay` dispatch**: Delivers Pub/Sub messages off Lettuce's Netty I/O loop on a dedicated single-thread executor preserving strict FIFO ordering; ref-counted shared channel subscriptions prevent sibling unsubscription.
- **Safer cancellation & lifecycle**: Delimiter-safe `CANCEL_LEN:<len>:<id>:<reason>` codec handles job IDs/reasons containing colons; `OxmqClient.forService().close()` no longer closes parent `RedisConnectionManager`; `WatchdogScheduler` separates blocking Redis I/O from timeout timers.
- **Additional correctness fixes**: `KeepJobs.age()` sets `count: -1` (never `0`) and rounds sub-second positive durations to `1s`; `BackoffStrategy.Exponential` overflow guard; `CronEvaluator` Vixie OR semantics & step validation; `TraceContext.isSampled()` & strict W3C validation; `retryJobs` accepts `waiting-children`.

### 3. Spring Boot 3 Starter, Benchmarks & Examples
- **`OxmqOutboxAutoConfiguration` is now strictly opt-in** via `@EnableOxmqOutbox` (removed from `AutoConfiguration.imports`).
- **`OxmqListenerAnnotationBeanPostProcessor`**: Deferred `JobInterceptor` discovery until `start()`, wired interceptors into `@OxmqBatchListener`, defaulted `@OxmqListener.concurrency()` to `0` (inherit `oxmq.default-concurrency`), validated `@Header(required = true)` and `@OxmqBatchListener` parameter types, closed locally created `RedisConnectionManager` on `stop()`.
- **`OxmqTemplate`**: Prefix-scoped `obliterate()`, non-mutating `sendGroup()`, true async `ServiceQueueOperations.sendAsync()`, `DisposableBean` cleanup.
- **`OxmqProperties`**: Added `Outbox` properties and expanded `Redis` (`username`, `database`, `ssl`, `timeout`).
- **`oxmq-benchmarks`**: Added `maven-shade-plugin` for runnable `target/benchmarks.jar` and guarded `FLUSHDB` behind `-Doxmq.benchmark.allowFlushDb=true`.
- **Examples & Docker**: Fixed `oxdoc-365` / `java17-example` configs & Kubernetes manifests; updated `oxmq-grafana-dashboard.json` to portable `${DS_PROMETHEUS}` datasource variable; removed obsolete `version:` from `docker-compose.yml`.

### 4. Documentation, Assets & CI Improvements
- Rebuilt Lua catalog to accurately document **64 unmodified BullMQ v6.7.16 + 72 includes + 12 Apache 2.0 extensions**.
- Corrected BullMQ OSS vs BullMQ Pro comparison matrix, broken doc snippets (`waitUntilFinishedAsync`, flat `remove-on-complete-*` YAML, missing `KeepJobs` imports, wrong Micrometer names, fictional annotations), and replaced 33 hardcoded `file://` links with GitHub URLs.
- Added [Migrating from BullMQ](docs/guide/migrating-from-bullmq.md) and [OxMQ vs. JobRunr vs. Quartz](docs/guide/oxmq-vs-jobrunr-quartz.md).
- Removed 7 unreferenced assets (~10.8 MB).
- Added `.github/workflows/ci.yml` (Java 17 + 21 + Redis 7 + VitePress build + Lua SHA-256 verification), hardened `publish-builds.yml`, and upgraded issue templates to structured YAML forms.

## Verification Summary
- **Lua integrity**: `./scripts/sync-bullmq-lua.sh --verify` (136/136 files match SHA-256).
- **Java 21 + Docker Desktop Redis 7**: 261/261 tests passing (`oxmq-core`: 200, `oxmq-spring-boot-starter`: 16, `oxmq-spring-boot-java17-example`: 7, `oxdoc-365`: 38) plus `oxmq-benchmarks` & `mock-office365-server` clean builds.
- **Docker Compose stack**: Redis 7 (healthy), Bull-Board (`:3000` HTTP 200), Prometheus (`:9090` HTTP 200), Grafana (`:3001` HTTP 200).
- **Java 17 LTS**: Verified via CI & local OpenJDK 17 test run.

## Distribution Note
Release JARs (`oxmq-core-1.11.0.jar`, `oxmq-spring-boot-starter-1.11.0.jar`) are attached to this GitHub Release and published to GitHub Packages when workflow credentials permit. Maven Central publication is planned separately once Sonatype Central signing secrets are configured.

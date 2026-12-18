# Lua Scripts Catalog (64 BullMQ v6.7.16 + 12 OxMQ Extensions)

OxMQ executes **64 unmodified upstream BullMQ v6.7.16 command scripts** (plus **72 unmodified shared `includes/*.lua` modules**, 136 upstream files total) alongside **12 Apache 2.0 OxMQ extension scripts** isolated under `lua/extensions/`.

This gives OxMQ single-roundtrip ACID atomicity in Redis while keeping upstream BullMQ parity syncs effortless via [`scripts/sync-bullmq-lua.sh`](https://github.com/gaurav10610/oxmq/blob/main/scripts/sync-bullmq-lua.sh) and SHA-256 integrity checks (`BULLMQ_LUA_SHA256SUMS`).

---

## Why Lua Scripts in Redis?

1. **Strict Atomicity**: Redis executes each Lua script as a single atomic unit with zero interleaving commands, preventing races during job claiming, lock extension, deduplication, and DAG dependency transitions.
2. **Minimal Network Overhead**: Complex state checks happen directly inside Redis memory rather than bouncing across multiple Java ↔ Redis roundtrips.
3. **`EVALSHA` Caching & Automatic `--- @include` Resolution**: `LuaScriptManager` recursively expands BullMQ `--- @include "..."` directives at load time (with per-script deduplication and path-traversal protection), caches SHA-1 digests, and falls back gracefully on `NOSCRIPT`.

---

## 1. Upstream BullMQ v6.7.16 Command Scripts (Unmodified, MIT)

All 64 files in `oxmq-core/src/main/resources/lua/` are copied **byte-for-byte unmodified** from `bullmq@6.7.16` (`package/dist/cjs/commands`). The exact filename suffix (`-N.lua`) matches the number of `KEYS[]` arguments expected by Redis.

### Job Creation & Enqueueing
| Script | Purpose |
| :--- | :--- |
| `addStandardJob-9.lua` | Atomically enqueues a standard FIFO/LIFO job, supports deduplication / `keepLastIfActive`, and emits events. |
| `addDelayedJob-6.lua` | Inserts a delayed job into the `delayed` ZSET scored by execution timestamp. |
| `addPrioritizedJob-9.lua` | Inserts a prioritized job using BullMQ's `getPriorityScore` (`priority * 2^32 + counter`). |
| `addParentJob-6.lua` | Inserts a parent job in `waiting-children` with optional `deferParentRelease`. |

### Worker Lifecycle, Retries & Finished Transitions
| Script | Purpose |
| :--- | :--- |
| `moveToActive-11.lua` | Claims the next eligible job (promoting delayed jobs & honoring rate limit / concurrency), acquires lock, sets `ats`/`pb`/`pro`. |
| `moveToFinished-14.lua` | Completes or fails an active job, applies `KeepJobs` retention, triggers parent DAG progression, handles `keepLastIfActive`, and optionally fetches the next job. |
| `moveToDelayed-11.lua` | Moves an active/waiting job to `delayed` (supports `skipAttempt: true` for rate-limit/backpressure yielding). |
| `moveToWaitingChildren-7.lua` | Moves an active job to `waiting-children` when waiting on dynamic or static child tasks. |
| `moveJobFromActiveToWait-9.lua` | Returns an active job back to `wait` (e.g. graceful shutdown or yield). |
| `releaseParentIfNoPendingDependencies-2.lua` | BullMQ v6.7+ race-free parent release check after inserting child trees with `deferParentRelease=true`. |
| `saveStacktrace-1.lua` | Persists failure stacktrace / `failedReason` on the job hash. |
| `retryJob-11.lua` | Re-enqueues an active job for retry or moves it back to wait/prioritized. |
| `reprocessJob-9.lua` | Moves a failed or completed job back to `wait` / `prioritized` with configurable `attemptsMade`/`attemptsStarted` resets. |
| `moveJobsToWait-8.lua` | Bulk-moves jobs from ZSET states (`failed`, `completed`, `delayed`, `waiting-children`) back to `wait`, re-attaching child dependencies. |

### Lock Watchdog & Stalled Recovery
| Script | Purpose |
| :--- | :--- |
| `extendLock-2.lua` | Extends lock TTL for one active job owned by the worker token. |
| `extendLocks-1.lua` | Batch-extends locks for multiple active jobs in one roundtrip. |
| `moveStalledJobsToWait-9.lua` | Detects expired active locks and recovers stalled jobs back to `wait` (or fails after `maxStalledCount`). |
| `releaseLock-1.lua` | Releases a worker lock token if still owned. |

### Job Inspection, Mutation & DAG Dependencies
| Script | Purpose |
| :--- | :--- |
| `promote-9.lua` | Promotes a delayed job immediately into `wait` / `prioritized`. |
| `changeDelay-4.lua` | Reschedules a delayed job's target timestamp. |
| `changePriority-7.lua` | Updates a job's priority score and repositions it atomically. |
| `removeJob-2.lua` | Removes a job hash and associated sets (optionally cascading to children). |
| `updateData-1.lua` | Updates the JSON payload of an existing job. |
| `updateProgress-3.lua` | Updates job progress and publishes a `progress` event to the queue stream. |
| `addLog-2.lua` | Appends a log row to the job's bounded log list. |
| `getDependencyCounts-4.lua` | Counts `processed`, `unprocessed`, `failed`, and `ignored` dependencies. |
| `removeChildDependency-1.lua` | Detaches a child dependency from its parent. |
| `removeUnprocessedChildren-2.lua` | Deletes unprocessed child dependencies of a parent job. |

### Queue Administration, Counts & Telemetry
| Script | Purpose |
| :--- | :--- |
| `pause-7.lua` | Pauses or resumes a queue cluster-wide. |
| `drain-5.lua` | Drains waiting (and optionally delayed) jobs. |
| `cleanJobsInSet-3.lua` | Deletes expired jobs older than a grace period in a state set. |
| `obliterate-2.lua` | Removes all Redis keys belonging to a paused queue in bounded batches. |
| `getState-8.lua` / `getStateV2-8.lua` | Determines the current Redis state of a job across standard BullMQ keys. |
| `isFinished-3.lua` | Checks whether a job is completed (`1`), failed (`2`), or unfinished (`0`), optionally returning its value/reason. |
| `getCounts-1.lua` | Returns counts across requested BullMQ states. |
| `getCountsPerPriority-2.lua` | Counts jobs per priority bucket in `prioritized` / `wait`. |
| `getRanges-1.lua` | Fetches ranges of job IDs across multiple state collections in one call. |
| `getJobs-1.lua` | Fetches job IDs and hash fields across state collections with pagination. |
| `getMetrics-2.lua` | Reads BullMQ historical completed/failed metric buckets. |
| `getRateLimitTtl-2.lua` | Reads remaining TTL on the queue's `:limiter` key. |
| `isJobInList-1.lua` | Checks membership of a job ID in a Redis list. |
| `paginate-1.lua` | Cursor/range pagination over sorted sets and lists. |
| `removeOrphanedJobs-1.lua` | Removes candidate job hashes absent from all active/queued state sets. |
| `isMaxed-2.lua` | Checks whether the queue reached its configured global concurrency. |

### Job Schedulers & Deduplication
| Script | Purpose |
| :--- | :--- |
| `addJobScheduler-11.lua` | Creates or updates a recurring interval/cron job scheduler. |
| `updateJobScheduler-12.lua` | Advances a scheduler and enqueues its next occurrence. |
| `getJobScheduler-1.lua` | Returns scheduler hash fields and next timestamp. |
| `removeJobScheduler-3.lua` | Removes a scheduler and its pending next delayed job. |
| `removeDeduplicationKey-1.lua` | Releases a deduplication lock key if owned by the specified job ID. |

### BullMQ Upstream Relay Scripts (14 scripts, synced verbatim for parity)
`relayAckInbox-1.lua`, `relayDeleteRetained-1.lua`, `relayGet-1.lua`, `relayGetNamespaces-1.lua`, `relayHeartbeat-1.lua`, `relayPublish-1.lua`, `relayReadInbox-1.lua`, `relayRegisterNode-1.lua`, `relayRemoveEndpoint-1.lua`, `relaySubscribe-1.lua`, `relaySweep-1.lua`, `relayTouchNamespace-1.lua`, `relayTrimInbox-1.lua`, `relayUnregisterNode-1.lua`.

### Shared Upstream Includes (`lua/includes/`)
**72** unmodified helper scripts (e.g. `addBaseMarkerIfNeeded`, `getPriorityScore`, `getOrSetMaxEvents`, `removeJobKeys`, `updateParentDepsIfNeeded`) expanded recursively by `LuaScriptManager`.

---

## 2. OxMQ Extension Scripts (`lua/extensions/`, Apache 2.0)

All custom OxMQ capabilities live strictly in `oxmq-core/src/main/resources/lua/extensions/` — never mixed into upstream files. Every script suffix (`-N.lua`) matches its exact `KEYS[]` count, enforced automatically by `LuaScriptManagerTest`.

| Script | Purpose |
| :--- | :--- |
| `addGroupJob-9.lua` | Atomically enqueues a virtual group job with `maxSize`, atomic `SET NX PX` deduplication TTL, BullMQ FIFO priority scores, `groups:delayed` support, canonical hash fields, and `MAXLEN ~` event trimming. |
| `moveToActiveGroup-8.lua` | O(1) fair circular round-robin dequeue across groups; promotes `groups:delayed` and expired `groups:limited`, enforces `meta.paused`/`meta.concurrency`, per-group concurrency, and persistent windowed `maxJobs:durationMs` quotas. |
| `moveToActiveBatch-8.lua` | Atomic multi-job dequeue from standard `wait`/`prioritized` queues enforcing `meta.paused`, `meta.concurrency`, and global rate limits. |
| `moveToActiveBatchGroup-8.lua` | Atomic homogeneous tenant batch dequeue (strict group affinity) with delayed promotion, windowed quotas, and `active` events. |
| `decrementGroupActive-5.lua` | Decrements a group's active counter and clears `groups:maxed` (even when paused to prevent deadlock on resume). |
| `pauseGroup-3.lua` | Pauses a single virtual group cluster-wide. |
| `resumeGroup-6.lua` | Resumes a paused group (respecting active `groups:limited` cooldowns) and refreshes the queue marker. |
| `deleteGroup-6.lua` | Removes queued/prioritized/delayed jobs and metadata for a group while preserving active counters if in-flight jobs remain. |
| `setGroupRateLimit-4.lua` | `maxJobs <= 0`: immediate cooldown in `groups:limited`; `maxJobs >= 1`: persistent windowed quota (`maxJobs:durationMs`). |
| `getGroupsByStatus-1.lua` | Paginates groups by status (`waiting`, `limited`, `maxed`, `paused`), filtering expired cooldowns. |
| `getGroupJobs-2.lua` | Returns paginated job IDs for a virtual group in FIFO execution order. |
| `repairGroup-6.lua` | Self-healing reconciliation of desynchronized `groups:maxed` / `groups:limited` / `groups:waiting` state after ungraceful worker crashes. |

---

## Verifying Upstream Integrity

Run the verification script at any time to confirm all 136 upstream BullMQ v6.7.16 files match their recorded SHA-256 checksums byte-for-byte:

```bash
./scripts/sync-bullmq-lua.sh --verify
```

To upgrade to a newer BullMQ release:

```bash
./scripts/sync-bullmq-lua.sh <bullmq-version>
mvn test -pl oxmq-core
```

---

## Attribution

- The 64 command scripts and 72 include modules in `oxmq-core/src/main/resources/lua/` and `lua/includes/` are redistributed unmodified from **[BullMQ](https://github.com/taskforcesh/bullmq)** (`v6.7.16`) under the **[MIT License](https://github.com/gaurav10610/oxmq/blob/main/oxmq-core/src/main/resources/lua/BULLMQ_ATTRIBUTION.md)**.
- The 12 extension scripts in `oxmq-core/src/main/resources/lua/extensions/` are original OxMQ works licensed under the **[Apache License 2.0](https://github.com/gaurav10610/oxmq/blob/main/LICENSE)**.

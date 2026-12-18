# OxMQ Custom Extension Lua Scripts (Apache 2.0)

> **Architectural Separation**: All 12 scripts in this directory (`src/main/resources/lua/extensions/`) are open-source **Apache 2.0** scripts written for OxMQ's BullMQ Pro-equivalent features (virtual queue groups, intra-group priority, group concurrency, windowed group rate limits, delayed group jobs, and batch dequeue with group affinity).
> They are intentionally kept separate from the 64 unmodified upstream open-source BullMQ scripts in `src/main/resources/lua/` (and 72 includes in `src/main/resources/lua/includes/`), guaranteeing zero-conflict upstream parity syncs via `./scripts/sync-bullmq-lua.sh`.

Every script filename suffix `-N.lua` matches its exact Redis `KEYS[]` count.

## Script Catalog

| Script | Keys | Purpose |
| :--- | :---: | :--- |
| `addGroupJob-9.lua` | 9 | Enqueues a job into a virtual group with optional `maxSize`, deduplication + TTL, delayed scheduling (`groups:delayed`), FIFO priority scoring, canonical BullMQ fields, and `MAXLEN ~` event trimming. |
| `moveToActiveGroup-8.lua` | 8 | Fair circular round-robin dequeue across virtual groups respecting queue pause/concurrency, delayed group promotion, expired limits, windowed `maxJobs` rules, and group concurrency overrides. |
| `moveToActiveBatch-8.lua` | 8 | Atomically pops a batch of standard/prioritized jobs respecting queue pause (`meta.paused`), global concurrency, global rate limits, and ghost-hash safety. |
| `moveToActiveBatchGroup-8.lua` | 8 | Atomically pops a homogeneous batch of jobs with strict Group Affinity (all jobs from the exact same group), emitting `active` events and wait hints. |
| `decrementGroupActive-5.lua` | 5 | Decrements group active count on finish/failure, clearing `groups:maxed` even when paused (no resume deadlock) and respecting active `groups:limited` cooldowns. |
| `pauseGroup-3.lua` | 3 | Atomically pauses a virtual group without affecting running jobs or other groups. |
| `resumeGroup-6.lua` | 6 | Atomically resumes a virtual group, respecting `groups:maxed` and `groups:limited`, and wakes sleeping workers via `markerKey`. |
| `deleteGroup-6.lua` | 6 | Deletes all waiting, prioritized, and delayed jobs in a virtual group plus subkeys/dedup keys/rate-limit rules without corrupting active counts for running jobs. |
| `setGroupRateLimit-4.lua` | 4 | Applies either an immediate cooldown (`maxJobs <= 0`) or a persistent windowed rate-limit rule (`maxJobs >= 1` per `durationMs`) to a virtual group. |
| `getGroupsByStatus-1.lua` | 1 | Deterministically paginates virtual groups by status (`waiting`, `limited`, `maxed`, `paused`), filtering expired `limited` entries. |
| `getGroupJobs-2.lua` | 2 | Returns paginated job IDs for a virtual group in execution order (prioritized first, then FIFO oldest-first). |
| `repairGroup-6.lua` | 6 | Self-heals desynchronized group active counts, clears expired rate limits, and restores stranded groups to `groups:waiting` in O(G + W) time. |

# Redis Key Topology & Data Structures

OxMQ strictly adheres to **BullMQ v6.7.16's** Redis key topology (plus strictly isolated `groups:*` keys for Apache 2.0 Virtual Queue Groups). Understanding these keys helps during cluster operations, capacity planning, and debugging with tools like `redis-cli` or Bull-Board.

---

## 🗄️ Redis Key Architecture

Assuming the default prefix `bull` and queue name `orders`:

| Redis Key | Type | Description |
| :--- | :--- | :--- |
| `bull:orders:id` | String | Atomic integer counter generating unique sequential job IDs. |
| `bull:orders:meta` | Hash | Queue metadata (e.g. paused state, version, concurrency). |
| `bull:orders:wait` | List | FIFO list holding IDs of jobs waiting to be claimed by workers. |
| `bull:orders:paused` | List | Jobs waiting while the queue is paused. |
| `bull:orders:prioritized` | Sorted Set | Prioritized jobs scored by priority rank and FIFO sequence. |
| `bull:orders:pc` | String | Monotonic priority counter for FIFO ordering within identical priorities. |
| `bull:orders:active` | List | List holding IDs of jobs currently locked and executing on workers. |
| `bull:orders:delayed` | Sorted Set | Scheduled/delayed jobs scored by millisecond execution timestamp. |
| `bull:orders:waiting-children` | Sorted Set | Parent DAG jobs scored by remaining pending children count. |
| `bull:orders:completed` | Sorted Set | IDs of successfully finished jobs scored by completion timestamp. |
| `bull:orders:failed` | Sorted Set | IDs of failed jobs scored by failure timestamp. |
| `bull:orders:stalled` | Set | IDs of jobs suspected stalled on the previous recovery sweep. |
| `bull:orders:marker` | Sorted Set | Wake-up marker used by blocking workers (`BZPOPMIN`). |
| `bull:orders:<jobId>` | Hash | Primary job record (`name`, `data`, `opts`, `pro`, `pb`, `ats`, `atm`, `rjk`, `deid`, `gid`/`groupKey`, `parentKey`, etc.). |
| `bull:orders:<jobId>:lock` | String | Worker ownership token with TTL (`lockDuration`). |
| `bull:orders:<jobId>:logs` | List | Append-only list of chronological string logs recorded for the job. |
| `bull:orders:<jobId>:processed` | Hash | In DAG workflows, stores return values from completed child jobs. |
| `bull:orders:<jobId>:failed` | Hash | Stores failed child references when `ignoreDependencyOnFailure` is enabled. |
| `bull:orders:<jobId>:dependencies` | Set | Pending child keys for a parent DAG job. |
| `bull:orders:events` | Stream | Redis stream emitting real-time events (`active`, `completed`, etc.). |
| `bull:orders:limiter` | String | Fixed-window rate limiter counter (`INCR` + `PEXPIRE`). |
| `bull:orders:repeat` | Sorted Set | Registered recurring/cron job schedulers (metadata at `repeat:<key>`). |
| `bull:orders:de:<dedupId>` | String | Deduplication lock/reference key with optional TTL. |
| `bull:orders:dn:<dedupId>` | Hash | Debounce/dedup state tracking when `extend`/`replace` modes are used. |
| `bull:orders:groups:*` | Mixed | Apache 2.0 extension keys for Virtual Queue Groups (`waiting`, `delayed`, `active:count`, `concurrency`, `maxed`, `limited`, `paused`, `<gid>`, `<gid>:prioritized`, `<gid>:limit`, `<gid>:limit:count`). |

---

## 🔍 Inspecting Keys with `redis-cli`

### 1. View Waiting Jobs Count
```bash
redis-cli LLEN bull:orders:wait
```

### 2. Inspect an Individual Job Hash
```bash
redis-cli HGETALL bull:orders:101
```

Sample output (BullMQ v6.7.16 compact canonical hash fields):
```text
1) "name"
2) "process-payment"
3) "data"
4) "{\"orderId\":\"ord_101\",\"amount\":99.0}"
5) "opts"
6) "{\"attempts\":3,\"delay\":0}"
7) "timestamp"
8) "1773321600000"
9) "pro"
10) "1773321600050"
11) "ats"
12) "1"
13) "atm"
14) "1"
15) "pb"
16) "worker-pod-1"
```

### 3. Check Delayed Jobs
```bash
# Get the next 5 delayed jobs ordered by due timestamp
redis-cli ZRANGE bull:orders:delayed 0 4 WITHSCORES
```

### 4. Read Live Stream Events
```bash
# Read the last 5 events emitted by the queue
redis-cli XREVRANGE bull:orders:events + - COUNT 5
```

---

## 🌐 Redis Cluster & Hash-Tag Routing

In **Redis Cluster**, keys are partitioned across 16,384 hash slots. Multi-key operations and atomic Lua scripts require that all keys referenced in the script hash to the **exact same slot**.

### 1. Single Queue Cluster Tagging
By default or when enabling `oxmq.cluster-hash-tags=true` (or `OXMQ_CLUSTER_HASH_TAGS=true`), OxMQ wraps `{prefix:queueName}` in curly braces so all keys for that queue (`wait`, `active`, `meta`, etc.) hash to the identical slot:
```
{bull:orders}:wait
{bull:orders}:active
{bull:orders}:101
```

### 2. Multi-Queue DAG Workflows (`FlowProducer.forCluster`)
When running parent-child workflows where parent and children reside on **different queues** (e.g. `order-queue` and `inventory-queue`), child completion atomically updates the parent job in the same Lua script.

To guarantee zero `CROSSSLOT` exceptions in Redis Cluster, use `FlowProducer.forCluster(...)` with a shared cluster workflow tag:

```java
// Guarantees all queues in this workflow hash to CRC16("order-pipeline")
FlowProducer flowProducer = FlowProducer.forCluster("order-pipeline", connectionManager);

FlowJob<String> child = FlowJob.of("inventory-queue", "reserve", itemSku);
FlowJob<String> parent = FlowJob.of("order-queue", "charge", orderId);
parent.addChild(child);

// Enqueued with keys:
// {order-pipeline}:bull:order-queue:...
// {order-pipeline}:bull:inventory-queue:...
flowProducer.add(parent);
```

Or configure custom `QueueKeys` directly:
```java
QueueKeys keys = QueueKeys.forClusterFlow("order-pipeline", "bull", "inventory-queue");
```

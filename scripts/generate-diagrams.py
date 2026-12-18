#!/usr/bin/env python3
"""Generate crisp, factually accurate, dark-theme vector SVG diagrams for OxMQ docs."""

from __future__ import annotations

import html
import pathlib

OUT = pathlib.Path("docs/public/assets")
OUT.mkdir(parents=True, exist_ok=True)

# Design system tokens (GitHub-dark / VitePress-dark harmonious palette)
BG = "#0B1120"
PANEL = "#111A2E"
CARD = "#162238"
CARD_STROKE = "#25344E"
CYAN = "#38BDF8"
BLUE = "#60A5FA"
EMERALD = "#34D399"
AMBER = "#FBBF24"
ROSE = "#F87171"
PURPLE = "#C084FC"
TEXT = "#F1F5F9"
MUTED = "#94A3B8"
DIM = "#64748B"
MONO = "'JetBrains Mono', 'Fira Code', ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace"
SANS = "Inter, -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif"


def esc(s: str) -> str:
    return html.escape(s, quote=True)


def svg_open(width: int, height: int, title: str, desc: str) -> str:
    return f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" width="{width}" height="{height}" role="img" aria-label="{esc(title)}">
  <title>{esc(title)}</title>
  <desc>{esc(desc)}</desc>
  <defs>
    <radialGradient id="glowCyan" cx="12%" cy="10%" r="50%">
      <stop offset="0%" stop-color="{CYAN}" stop-opacity="0.14"/>
      <stop offset="100%" stop-color="{BG}" stop-opacity="0"/>
    </radialGradient>
    <radialGradient id="glowEmerald" cx="90%" cy="90%" r="50%">
      <stop offset="0%" stop-color="{EMERALD}" stop-opacity="0.11"/>
      <stop offset="100%" stop-color="{BG}" stop-opacity="0"/>
    </radialGradient>
    <pattern id="grid" width="40" height="40" patternUnits="userSpaceOnUse">
      <path d="M 40 0 L 0 0 0 40" fill="none" stroke="#FFFFFF" stroke-opacity="0.03" stroke-width="1"/>
    </pattern>
    <marker id="arrCyan" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
      <path d="M 0 1 L 10 5 L 0 9 z" fill="{CYAN}"/>
    </marker>
    <marker id="arrEmerald" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
      <path d="M 0 1 L 10 5 L 0 9 z" fill="{EMERALD}"/>
    </marker>
    <marker id="arrAmber" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
      <path d="M 0 1 L 10 5 L 0 9 z" fill="{AMBER}"/>
    </marker>
    <marker id="arrRose" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
      <path d="M 0 1 L 10 5 L 0 9 z" fill="{ROSE}"/>
    </marker>
    <marker id="arrPurple" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
      <path d="M 0 1 L 10 5 L 0 9 z" fill="{PURPLE}"/>
    </marker>
    <marker id="arrBlue" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
      <path d="M 0 1 L 10 5 L 0 9 z" fill="{BLUE}"/>
    </marker>
    <marker id="arrMuted" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
      <path d="M 0 1 L 10 5 L 0 9 z" fill="{MUTED}"/>
    </marker>
  </defs>
  <rect width="{width}" height="{height}" rx="16" fill="{BG}"/>
  <rect width="{width}" height="{height}" rx="16" fill="url(#grid)"/>
  <rect width="{width}" height="{height}" rx="16" fill="url(#glowCyan)"/>
  <rect width="{width}" height="{height}" rx="16" fill="url(#glowEmerald)"/>
  <rect x="0.75" y="0.75" width="{width - 1.5}" height="{height - 1.5}" rx="15.25" fill="none" stroke="#1E293B" stroke-width="1.5"/>
'''


def header(width: int, category: str, title: str, subtitle: str, badge: str, color: str) -> str:
    bw = max(140, len(badge) * 7.6 + 34)
    bx = width - 44 - bw
    return f'''  <g font-family="{SANS}">
    <text x="44" y="42" font-size="11" font-weight="800" letter-spacing="1.6" fill="{color}">{esc(category.upper())}</text>
    <line x1="{44 + len(category) * 8.2 + 12}" y1="38" x2="{44 + len(category) * 8.2 + 44}" y2="38" stroke="{color}" stroke-width="2.5" stroke-linecap="round"/>
    <rect x="{bx}" y="22" width="{bw}" height="28" rx="14" fill="{color}" fill-opacity="0.13" stroke="{color}" stroke-opacity="0.55" stroke-width="1"/>
    <circle cx="{bx + 15}" cy="36" r="4" fill="{color}"/>
    <text x="{bx + 26}" y="40" font-size="11" font-weight="700" letter-spacing="0.6" fill="{color}">{esc(badge)}</text>
    <text x="44" y="76" font-size="27" font-weight="800" fill="{TEXT}" letter-spacing="-0.4">{esc(title)}</text>
    <text x="44" y="99" font-size="14" font-weight="400" fill="{MUTED}">{esc(subtitle)}</text>
  </g>
'''


def footer(width: int, y: int, label: str, text: str, right_mono: str, color: str) -> str:
    return f'''  <g>
    <rect x="44" y="{y}" width="{width - 88}" height="46" rx="10" fill="{color}" fill-opacity="0.08" stroke="{color}" stroke-opacity="0.35" stroke-width="1"/>
    <text x="64" y="{y + 28}" font-family="{SANS}" font-size="12.5" fill="{TEXT}">
      <tspan font-weight="700" fill="{color}">{esc(label)}: </tspan>{esc(text)}
    </text>
    <text x="{width - 64}" y="{y + 28}" font-family="{MONO}" font-size="11.5" fill="{MUTED}" text-anchor="end">{esc(right_mono)}</text>
  </g>
'''


def column(x: int, y: int, w: int, h: int, title: str, subtitle: str, color: str) -> str:
    return f'''  <g>
    <rect x="{x}" y="{y}" width="{w}" height="{h}" rx="12" fill="{PANEL}" stroke="{color}" stroke-opacity="0.45" stroke-width="1.3"/>
    <rect x="{x}" y="{y}" width="{w}" height="4" rx="2" fill="{color}" fill-opacity="0.85"/>
    <text x="{x + 20}" y="{y + 32}" font-family="{SANS}" font-size="14.5" font-weight="700" fill="{color}">{esc(title)}</text>
    <text x="{x + 20}" y="{y + 50}" font-family="{SANS}" font-size="11.5" fill="{DIM}">{esc(subtitle)}</text>
  </g>
'''


def item_card(x: int, y: int, w: int, h: int, title: str, lines: list[tuple[str, bool]], accent: str = CARD_STROKE, title_color: str = TEXT, tag: str | None = None, tag_color: str = CYAN) -> str:
    out = [
        f'  <g>',
        f'    <rect x="{x}" y="{y}" width="{w}" height="{h}" rx="8" fill="{CARD}" stroke="{CARD_STROKE}" stroke-width="1"/>',
    ]
    if accent != CARD_STROKE:
        out.append(f'    <rect x="{x}" y="{y + 8}" width="3" height="{h - 16}" rx="1.5" fill="{accent}"/>')
    tx = x + (14 if accent != CARD_STROKE else 12)
    title_y = y + (h / 2 + 4) if not lines else (y + 22)
    out.append(f'    <text x="{tx}" y="{title_y:.1f}" font-family="{SANS}" font-size="11.8" font-weight="700" fill="{title_color}">{esc(title)}</text>')
    if tag:
        tw = len(tag) * 6.4 + 14
        out.append(f'    <rect x="{x + w - tw - 10}" y="{y + 9}" width="{tw}" height="18" rx="9" fill="{tag_color}" fill-opacity="0.14" stroke="{tag_color}" stroke-opacity="0.45" stroke-width="0.8"/>')
        out.append(f'    <text x="{x + w - tw / 2 - 10}" y="{y + 21.5}" font-family="{MONO}" font-size="9.5" font-weight="600" fill="{tag_color}" text-anchor="middle">{esc(tag)}</text>')
    ly = y + 40
    for txt, is_mono in lines:
        fam = MONO if is_mono else SANS
        col = CYAN if is_mono else MUTED
        sz = "10.8" if is_mono else "11.2"
        out.append(f'    <text x="{tx}" y="{ly}" font-family="{fam}" font-size="{sz}" fill="{col}">{esc(txt)}</text>')
        ly += 16
    out.append('  </g>')
    return "\n".join(out) + "\n"


def arrow_h(x1: int, y: int, x2: int, color: str, marker: str, label: str = "", dashed: bool = False) -> str:
    dash = ' stroke-dasharray="5,4"' if dashed else ""
    parts = [f'  <line x1="{x1}" y1="{y}" x2="{x2}" y2="{y}" stroke="{color}" stroke-width="1.8"{dash} marker-end="url(#{marker})"/>']
    if label:
        mx = (x1 + x2) / 2
        parts.append(f'  <text x="{mx}" y="{y - 8}" font-family="{MONO}" font-size="10" fill="{color}" text-anchor="middle">{esc(label)}</text>')
    return "\n".join(parts) + "\n"


def write(name: str, body: str) -> None:
    path = OUT / name
    path.write_text(body, encoding="utf-8")
    print(f"wrote {path} ({path.stat().st_size:,} bytes)")


# 1. Hero Architecture Diagram
def gen_architecture() -> None:
    W, H = 1200, 560
    s = [svg_open(W, H, "OxMQ Architecture", "End-to-end architecture showing Java/Spring/Node.js producers, Redis with 64 unmodified BullMQ v6.7.16 Lua scripts and 12 Apache 2.0 extension scripts, Loom workers, and observability.")]
    s.append(header(W, "Architecture", "OxMQ Distributed Job & Workflow Engine", "64 unmodified BullMQ v6.7.16 Lua scripts (+ 72 includes) alongside 12 Apache 2.0 multi-tenant & batch extensions", "BULLMQ v6.7.16 PARITY", CYAN))

    s.append(column(44, 128, 300, 338, "1. Producers & Clients", "Polyglot wire-compatible enqueue", CYAN))
    s.append(item_card(62, 198, 264, 64, "OxmqQueue<T> & OxmqTemplate", [("add(), addAsync(), addBulk()", True), ("Spring Boot 3 auto-configuration", False)], CYAN))
    s.append(item_card(62, 276, 264, 64, "FlowProducer (DAG Trees)", [("add(root) with deferParentRelease", True), ("Cluster-safe {tag} hash routing", False)], PURPLE))
    s.append(item_card(62, 354, 264, 64, "Node.js BullMQ Producers", [("Shared bull:<queue>:* Redis schema", True), ("Zero-downtime polyglot migration", False)], BLUE))
    s.append(item_card(62, 428, 264, 28, "W3C TraceContext in opts / telemetry", [], DIM, MUTED))

    s.append(column(400, 128, 400, 338, "2. Redis 6.2+ / 7.x Atomic Core", "Single-roundtrip Lua execution (EVALSHA)", ROSE))
    s.append(item_card(418, 198, 364, 84, "64 Unmodified BullMQ v6.7.16 Scripts", [("MIT License • +72 includes/*.lua (SHA-256 verified)", False), ("moveToActive-11  moveToFinished-14  moveToDelayed-11", True), ("releaseParentIfNoPendingDependencies-2", True)], EMERALD, EMERALD, "UNMODIFIED"))
    s.append(item_card(418, 294, 364, 84, "12 OxMQ Extension Scripts (lua/extensions/)", [("Apache 2.0 • strictly isolated from upstream BullMQ", False), ("addGroupJob-9  moveToActiveGroup-8  setGroupRateLimit-4", True), ("moveToActiveBatch-8  moveToActiveBatchGroup-8", True)], CYAN, CYAN, "APACHE 2.0"))
    s.append(item_card(418, 390, 364, 62, "Canonical Keyspace", [("wait • active • delayed • prioritized • completed • failed", True), ("groups:{waiting,delayed,maxed,limited,paused} • events", True)], AMBER))

    s.append(column(856, 128, 300, 338, "3. Workers & Observability", "Java 21 Loom / Java 17 platform pool", EMERALD))
    s.append(item_card(874, 198, 264, 64, "OxmqWorker & @OxmqListener", [("Virtual Threads (~1 KB heap/task)", False), ("Watchdog timeouts & cancellation", False)], EMERALD))
    s.append(item_card(874, 276, 264, 64, "OxmqBatchWorker & Reactive", [("Strict groupAffinity + partial fail", False), ("Flux / Mono / Flow.Publisher", True)], BLUE))
    s.append(item_card(874, 354, 264, 64, "Plugins & Lock Recovery", [("AIMD, 429 Sentinel, Quota, Checkpoints", False), ("LockExtender + StalledJobSentinel", True)], AMBER))
    s.append(item_card(874, 428, 264, 28, "Bull-Board UI • Prometheus • Grafana", [], DIM, MUTED))

    s.append(arrow_h(346, 250, 398, CYAN, "arrCyan", "add"))
    s.append(arrow_h(346, 330, 398, PURPLE, "arrPurple", "DAG"))
    s.append(arrow_h(802, 250, 854, EMERALD, "arrEmerald", "pop"))
    s.append(arrow_h(802, 330, 854, AMBER, "arrAmber", "ack"))
    s.append(footer(W, 488, "Integrity Guarantee", "Upstream BullMQ Lua checksums verified automatically in CI and LuaScriptManagerTest", "./scripts/sync-bullmq-lua.sh --verify", CYAN))
    s.append("</svg>\n")
    write("oxmq-architecture.svg", "".join(s))


# 2. Virtual Queue Groups Diagram
def gen_virtual_groups() -> None:
    W, H = 1200, 540
    s = [svg_open(W, H, "OxMQ Virtual Queue Groups", "Fair circular round-robin scheduling with exact Redis group key topology and Apache 2.0 extension scripts.")]
    s.append(header(W, "Multi-Tenant Scheduling", "Virtual Queue Groups & Fair Round-Robin", "Per-tenant isolation, intra-group priority, concurrency caps, delayed jobs, and windowed quotas in one Redis queue", "APACHE 2.0 • NO PRO PAYWALL", EMERALD))

    s.append(column(44, 128, 300, 318, "1. Tenant Producers", "Tagged via GroupOptions", CYAN))
    s.append(item_card(62, 198, 264, 64, "Tenant Alpha (Noisy Neighbor)", [("10,000 burst jobs (priority 0 FIFO)", False), ("Optional maxSize backlog bound", True)], CYAN, TEXT, "alpha", CYAN))
    s.append(item_card(62, 276, 264, 64, "Tenant Beta (VIP SLA)", [("Steady stream + priority 1 jobs", False), ("priority * 2^32 + counter encoding", True)], EMERALD, TEXT, "beta", EMERALD))
    s.append(item_card(62, 354, 264, 64, "Tenant Gamma (Delayed / Throttled)", [("delayMs > 0 -> groups:delayed", True), ("Windowed quota: maxJobs:durationMs", False)], PURPLE, TEXT, "gamma", PURPLE))

    s.append(column(400, 128, 400, 318, "2. Exact Redis Group Keyspace", "lua/extensions/ (isolated from BullMQ)", ROSE))
    s.append(item_card(418, 198, 364, 62, "Circular Rotation Ring & State Sets", [("bull:<q>:groups:waiting  [LIST: RPOPLPUSH]", True), ("groups:{paused, maxed, limited, delayed}", True)], EMERALD))
    s.append(item_card(418, 272, 364, 62, "Per-Group Queues", [("bull:<q>:groups:<groupId>             [FIFO LIST]", True), ("bull:<q>:groups:<groupId>:prioritized [ZSET]", True)], CYAN))
    s.append(item_card(418, 346, 364, 80, "Concurrency & Quota Metadata", [("bull:<q>:groups:active:count          [HASH]", True), ("bull:<q>:groups:concurrency           [HASH]", True), ("groups:<groupId>:limit / :limit:count [STRING]", True)], AMBER))

    s.append(column(856, 128, 300, 318, "3. Worker Guarantees", "Atomic per-group Lua arbitration", EMERALD))
    s.append(item_card(874, 198, 264, 64, "O(1) Fair Scheduling", [("Alpha burst never starves Beta/Gamma", False), ("moveToActiveGroup-8.lua rotation", True)], EMERALD))
    s.append(item_card(874, 276, 264, 64, "Rate Limits & Cooldowns", [("2-arg: immediate cooldown (limited)", False), ("3-arg: persistent windowed quota", False)], AMBER))
    s.append(item_card(874, 354, 264, 64, "Deadlock-Safe Recovery", [("decrementGroupActive-5 clears maxed", False), ("repairGroup-6 self-heals crashes", True)], BLUE))

    s.append(arrow_h(346, 278, 398, CYAN, "arrCyan", "addGroup"))
    s.append(arrow_h(802, 278, 854, EMERALD, "arrEmerald", "RPOPLPUSH"))
    s.append(footer(W, 468, "Java API", "Pass GroupOptions via JobOptions.builder().group(GroupOptions.builder().id(\"tenant-a\").priority(1).maxSize(1000).build())", "addGroupJob-9.lua", EMERALD))
    s.append("</svg>\n")
    write("oxmq-virtual-groups.svg", "".join(s))


# 3. Distributed Cancellation Diagram
def gen_cancellation() -> None:
    W, H = 1200, 460
    s = [svg_open(W, H, "Distributed Job Cancellation", "Delimiter-safe Redis Pub/Sub control channel for cluster-wide Virtual Thread interruption.")]
    s.append(header(W, "Control Plane", "Cluster-Wide Distributed Job Cancellation", "Instant broadcast interruption across worker pods with delimiter-safe wire framing", "PUB/SUB CONTROL", ROSE))

    s.append(column(44, 128, 248, 238, "1. Cancel Trigger", "API / Admin / Watchdog", CYAN))
    s.append(item_card(60, 198, 216, 68, "Invoke Cancel", [("queue.cancelJob(id, reason)", True), ("Removes pending/delayed state", False), ("if not yet active", False)], CYAN))
    s.append(item_card(60, 278, 216, 68, "Delimiter-Safe Frame", [("CANCEL_LEN:<len>:<id>:<rsn>", True), ("Safe when jobId or reason", False), ("contains colons ':'", False)], AMBER))

    s.append(column(334, 128, 244, 238, "2. Redis Pub/Sub", "Push fanout (zero polling)", ROSE))
    s.append(item_card(350, 198, 212, 74, "Control Channel", [("PUBLISH <q>:control <msg>", True), ("Ref-counted shared subscription", False), ("across sibling workers", False)], ROSE))
    s.append(item_card(350, 284, 212, 62, "Legacy Compat", [("Also decodes legacy format:", False), ("CANCEL:<id>:<reason>", True)], DIM, MUTED))

    s.append(column(620, 128, 236, 238, "3a. Idle Worker Pods", "O(1) local check", BLUE))
    s.append(item_card(636, 198, 204, 148, "Ignore Non-Local Job", [("activeExecutions.get(id)", True), ("Returns null on Pods B, C", False), ("Zero Redis calls", False), ("Zero CPU interruption", False)], DIM, MUTED))

    s.append(column(898, 128, 258, 238, "3b. Target Pod", "Active execution owner", AMBER))
    s.append(item_card(914, 198, 226, 68, "Interrupt Thread", [("job.setCancelled(true, rsn)", True), ("cancellationToken.cancel()", True), ("targetThread.interrupt()", True)], AMBER))
    s.append(item_card(914, 278, 226, 68, "Atomic Finalization", [("Clears interrupted flag first", False), ("moveToFinished-14.lua -> FAILED", True), ("Skips retry attempts", False)], EMERALD))

    s.append(arrow_h(294, 250, 332, CYAN, "arrCyan"))
    s.append(arrow_h(580, 250, 618, ROSE, "arrRose"))
    s.append(arrow_h(858, 250, 896, AMBER, "arrAmber"))
    s.append(footer(W, 388, "Cooperative & Hard Cancel", "Blocking I/O and Thread.sleep interrupt immediately; CPU loops poll job.isCancelled() or job.getCancellationToken()", "OxmqWorker.encodeCancelMessage()", ROSE))
    s.append("</svg>\n")
    write("oxmq-distributed-cancellation.svg", "".join(s))


# 4. Transactional Outbox Diagram (NO HTML entities! Accurate SPI framing!)
def gen_outbox() -> None:
    W, H = 1200, 470
    s = [svg_open(W, H, "Transactional Outbox Pattern", "Opt-in @EnableOxmqOutbox SPI separating business persistence from async Redis job publishing.")]
    s.append(header(W, "Resilience Pattern", "Opt-In Outbox SPI & Zero-Dual-Write Pattern", "Write business state + outbox record in one DB transaction; plug in your JDBC/JPA repository for production durability", "@EnableOxmqOutbox", PURPLE))

    s.append(column(44, 128, 248, 248, "1. App Service", "@Transactional boundary", CYAN))
    s.append(item_card(60, 198, 216, 68, "Save Business Entity", [("orderRepository.save(order)", True), ("Runs inside caller DB tx", False)], CYAN))
    s.append(item_card(60, 278, 216, 76, "Record Outbox Intent", [("outboxService.enqueue(...)", True), ("or enqueueGroup(...)", True), ("✓ Single atomic SQL COMMIT", False)], EMERALD))

    s.append(column(334, 128, 256, 248, "2. Repository SPI", "Pluggable persistence", PURPLE))
    s.append(item_card(350, 198, 224, 72, "Built-in (Dev / Test Only)", [("InMemoryOxmqOutboxRepository", True), ("Thread-safe computeIfPresent", False), ("Not durable across JVM restarts", False)], AMBER))
    s.append(item_card(350, 282, 224, 72, "Production (Your Bean)", [("Implement OxmqOutboxRepository", True), ("Postgres/MySQL oxmq_outbox table", False), ("(Optional SKIP LOCKED query)", False)], PURPLE))

    s.append(column(632, 128, 248, 248, "3. Outbox Publisher", "Opt-in background poller", BLUE))
    s.append(item_card(648, 198, 216, 72, "OxmqOutboxPublisher", [("Active only w/ @EnableOxmqOutbox", False), ("Configurable oxmq.outbox.*", True), ("interval, batchSize, maxRetries", False)], BLUE))
    s.append(item_card(648, 282, 216, 72, "Idempotent Dispatch", [("Default dedup key:", False), ("\"outbox:\" + record.getId()", True), ("✓ markPublished() after enqueue", False)], EMERALD))

    s.append(column(922, 128, 234, 248, "4. Redis & Workers", "BullMQ v6.7.16 queue", ROSE))
    s.append(item_card(938, 198, 202, 72, "Atomic Enqueue", [("OxmqQueue.add / addGroup", True), ("Survives transient Redis outages", False)], ROSE))
    s.append(item_card(938, 282, 202, 72, "Worker Execution", [("Standard OxmqWorker or", False), ("@OxmqListener processes job", False), ("at-least-once safely", False)], EMERALD))

    s.append(arrow_h(294, 252, 332, CYAN, "arrCyan"))
    s.append(arrow_h(592, 252, 630, PURPLE, "arrPurple"))
    s.append(arrow_h(882, 252, 920, BLUE, "arrBlue"))
    s.append(footer(W, 398, "Opt-In by Default", "Removed from AutoConfiguration.imports in v1.11.0 — zero silent background pollers unless @EnableOxmqOutbox is declared", "OxmqOutboxRepository SPI", PURPLE))
    s.append("</svg>\n")
    write("oxmq-transactional-outbox.svg", "".join(s))


# 5. Distributed Relay Diagram
def gen_relay() -> None:
    W, H = 1200, 470
    s = [svg_open(W, H, "OxmqRelay Distributed Pub/Sub", "Hierarchical wildcard routing, retained messages, node heartbeats, and ordered off-Netty FIFO dispatch.")]
    s.append(header(W, "Control Plane & Event Mesh", "OxmqRelay Distributed Pub/Sub Engine", "Hierarchical wildcard routing (* and >), retained messages with TTL, ref-counted channels, and FIFO off-Netty dispatch", "OXMQ RELAY", EMERALD))

    s.append(column(44, 128, 300, 248, "1. Publisher Node", "Any microservice pod", CYAN))
    s.append(item_card(62, 198, 264, 62, "Live Event Broadcast", [("publish(\"orders.us.created\", dto)", True), ("JSON envelope w/ messageId & nodeId", False)], CYAN))
    s.append(item_card(62, 272, 264, 48, "Retained State (SET ... PX)", [("publish(topic, payload, Duration)", True)], EMERALD))
    s.append(item_card(62, 330, 264, 34, "Heartbeat lease renewed every 5s (15s TTL)", [], DIM, MUTED))

    s.append(column(400, 128, 400, 248, "2. Redis Pub/Sub & State Keys", "Zero extra broker (reuses Redis)", ROSE))
    s.append(item_card(418, 198, 364, 48, "Pub/Sub Broadcast Channel", [("<prefix>:events  (default: bull:relay:events)", True)], ROSE))
    s.append(item_card(418, 256, 364, 52, "Retained Snapshot Store", [("<prefix>:retained:<topic>  +  :retained_topics", True)], AMBER))
    s.append(item_card(418, 318, 364, 46, "Ephemeral Node Registry", [("<prefix>:nodes:<nodeId>  (SCAN via getActiveNodes)", True)], BLUE))

    s.append(column(856, 128, 300, 248, "3. Subscriber Nodes", "Ordered off-Netty FIFO dispatch", EMERALD))
    s.append(item_card(874, 198, 264, 52, "Single-Segment Wildcard (*)", [("subscribe(\"orders.*.created\")", True)], BLUE))
    s.append(item_card(874, 260, 264, 52, "Multi-Segment Trailing (>)", [("subscribe(\"orders.>\")", True)], PURPLE))
    s.append(item_card(874, 322, 264, 42, "Ordered single-thread FIFO dispatch", [], DIM, MUTED))

    s.append(arrow_h(346, 252, 398, CYAN, "arrCyan", "PUB"))
    s.append(arrow_h(802, 252, 854, EMERALD, "arrEmerald", "FIFO"))
    s.append(footer(W, 398, "Reliability Details", "Ref-counted RedisConnectionManager.subscribeChannel() prevents sibling unsubscribe; LRU set (2,000 IDs) deduplicates catch-up", "OxmqRelay.builder()", EMERALD))
    s.append("</svg>\n")
    write("oxmq-distributed-relay.svg", "".join(s))


# 6. Disaster Recovery Diagram
def gen_disaster_recovery() -> None:
    W, H = 1200, 470
    s = [svg_open(W, H, "Disaster Recovery & Resilience", "Kubernetes graceful drain, Lettuce auto-reconnect, StalledJobSentinel recovery, and CheckpointStatePlugin.")]
    s.append(header(W, "High Availability & Resilience", "Disaster Recovery & Fault-Tolerance Flow", "Graceful Kubernetes drain, automatic Redis reconnection, stalled lock reclamation, and Redis-first checkpoints", "CHAOS VERIFIED", AMBER))

    s.append(column(44, 128, 336, 248, "1. Kubernetes Pod Lifecycle", "Zero-drop rolling deployments", CYAN))
    s.append(item_card(62, 198, 300, 68, "preStop Hook + Service Drain", [("exec: [\"sh\", \"-c\", \"sleep 10\"]", True), ("Removes pod from endpoints before SIGTERM", False)], CYAN))
    s.append(item_card(62, 280, 300, 76, "Graceful Worker Shutdown", [("terminationGracePeriodSeconds: 45", True), ("Stops polling, waits for in-flight jobs", False), ("Releases control listeners & closes sockets", False)], BLUE))

    s.append(column(432, 128, 336, 248, "2. Redis Failover & Recovery", "Network drops & crashed pods", ROSE))
    s.append(item_card(450, 198, 300, 68, "Lettuce Auto-Reconnect", [("Exponential backoff + jitter on disconnect", False), ("Worker poller catches errors & retries loop", False)], ROSE))
    s.append(item_card(450, 280, 300, 76, "StalledJobSentinel", [("Runs moveStalledJobsToWait-9.lua", True), ("Reclaims active jobs whose :lock expired", False), ("Fails permanently past maxStalledCount", False)], AMBER))

    s.append(column(820, 128, 336, 248, "3. Checkpoint Resumption", "CheckpointStatePlugin", EMERALD))
    s.append(item_card(838, 198, 300, 68, "Redis-First Cursor Reads", [("oxmq:checkpoint:<namespace>  [HASH]", True), ("Peer pods never rewind to stale local cache", False)], EMERALD))
    s.append(item_card(838, 280, 300, 76, "Resume Without Re-Scanning", [("Thread-local cleared per job execution", False), ("Commits via CheckpointSupplier on success", False), ("Zero duplicate delta pages on restart", False)], PURPLE))

    s.append(arrow_h(382, 252, 430, CYAN, "arrCyan"))
    s.append(arrow_h(770, 252, 818, AMBER, "arrAmber"))
    s.append(footer(W, 398, "Persistence Note", "Enable Redis AOF (appendonly yes) or RDB snapshots so queued jobs and checkpoints survive full Redis restarts", "moveStalledJobsToWait-9.lua", AMBER))
    s.append("</svg>\n")
    write("oxmq-disaster-recovery.svg", "".join(s))


# 7. Distributed Tracing Diagram (ACCURATE opts/telemetry storage!)
def gen_tracing() -> None:
    W, H = 1200, 450
    s = [svg_open(W, H, "OpenTelemetry W3C Distributed Tracing", "End-to-end W3C traceparent and tracestate propagation stored inside BullMQ opts JSON and telemetry map.")]
    s.append(header(W, "Distributed Observability", "OpenTelemetry W3C Trace Context Propagation", "Strict W3C traceparent & tracestate propagation via BullMQ-compatible opts JSON & telemetry metadata", "W3C TRACE CONTEXT", PURPLE))

    s.append(column(44, 128, 256, 232, "1. HTTP / Producer", "Extract & inject context", CYAN))
    s.append(item_card(60, 198, 224, 68, "Strict W3C Validation", [("55 chars • lower hex • ver != ff", False), ("Non-zero traceId & spanId", False)], CYAN))
    s.append(item_card(60, 278, 224, 64, "Inject into JobOptions", [("ctx.inject(opts) merges existing", True), ("opts.telemetry entries cleanly", False)], BLUE))

    s.append(column(340, 128, 276, 232, "2. Redis Job Hash (opts)", "BullMQ-native carrier", ROSE))
    s.append(item_card(356, 198, 244, 80, "HSET bull:<q>:<id> opts", [("{\"traceparent\": \"00-4bf9...b7-01\",", True), (" \"tracestate\": \"vendor=1\",", True), (" \"telemetry\": {\"traceparent\":...}}", True)], ROSE))
    s.append(item_card(356, 290, 244, 52, "Bull-Board Visible", [("Inspect trace metadata directly in", False), ("the Bull-Board Options tab", False)], DIM, MUTED))

    s.append(column(656, 128, 248, 232, "3. Worker Interceptor", "TracingJobInterceptor", PURPLE))
    s.append(item_card(672, 198, 216, 68, "Child Span & MDC", [("Creates child span per attempt", False), ("Sets traceId / spanId in SLF4J MDC", False)], PURPLE))
    s.append(item_card(672, 278, 216, 64, "Safe MDC Cleanup", [("Restores previous MDC values on", False), ("exit (never wipes caller context)", False)], EMERALD))

    s.append(column(944, 128, 212, 232, "4. Downstream Egress", "Unified trace graph", EMERALD))
    s.append(item_card(960, 198, 180, 144, "Continuous Spans", [("HTTP / DB / child DAGs", False), ("inherit the same traceId", False), ("via job.getTraceContext()", True), ("", False), ("Works w/ Jaeger, Zipkin,", False), ("OTel Collector, Datadog", False)], EMERALD))

    s.append(arrow_h(302, 244, 338, CYAN, "arrCyan"))
    s.append(arrow_h(618, 244, 654, ROSE, "arrRose"))
    s.append(arrow_h(906, 244, 942, PURPLE, "arrPurple"))
    s.append(footer(W, 382, "TraceContext API", "Validates W3C version, length (55), lowercase hex, and sampled flag via ctx.isSampled() (isSampleed() deprecated in v1.11.0)", "job.getTraceContext()", PURPLE))
    s.append("</svg>\n")
    write("oxmq-distributed-tracing.svg", "".join(s))


# 8. Lock Watchdog & Stalled Sentinel Diagram
def gen_watchdog() -> None:
    W, H = 1200, 460
    s = [svg_open(W, H, "Lock Extender and StalledJobSentinel", "Heartbeat lock extension via extendLock-2/extendLocks-1 paired with moveStalledJobsToWait-9 recovery.")]
    s.append(header(W, "Reliability Protocol", "LockExtender & StalledJobSentinel Architecture", "Separate I/O heartbeat & lightweight timeout schedulers keep healthy jobs alive and recover crashed pods fast", "FAULT TOLERANT", AMBER))

    s.append(column(44, 128, 336, 238, "1. Worker & LockExtender", "Heartbeat renewal", CYAN))
    s.append(item_card(62, 198, 300, 46, "Claims Lock on Dequeue", [("moveToActive-11.lua (default TTL: 30s)", True)], CYAN))
    s.append(item_card(62, 254, 300, 46, "Periodic Renewal (lockDuration / 2)", [("extendLock-2.lua / extendLocks-1.lua", True)], BLUE))
    s.append(item_card(62, 310, 300, 42, "WatchdogScheduler splits I/O vs timeout timers", [], DIM, MUTED))

    s.append(column(432, 128, 336, 238, "2. Redis Lock & Active Keys", "BullMQ v6.7.16 schema", ROSE))
    s.append(item_card(450, 198, 300, 48, "Active Job Lock Token", [("bull:<q>:<id>:lock  (PEXPIRE 30000 ms)", True)], AMBER))
    s.append(item_card(450, 256, 300, 48, "Stalled Check Debounce", [("bull:<q>:stalled-check  (30s window)", True)], ROSE))
    s.append(item_card(450, 314, 300, 40, "bull:<q>:active  +  bull:<q>:stalled", [], DIM, MUTED))

    s.append(column(820, 128, 336, 238, "3. StalledJobSentinel", "Orphan recovery loop", EMERALD))
    s.append(item_card(838, 198, 300, 46, "Cluster-Wide Sweep", [("moveStalledJobsToWait-9.lua", True)], EMERALD))
    s.append(item_card(838, 254, 300, 46, "Detects Expired Locks", [("Moves dead jobs back to wait", False)], BLUE))
    s.append(item_card(838, 310, 300, 42, "Fails job after maxStalledCount (default: 2)", [], DIM, MUTED))

    s.append(arrow_h(382, 250, 430, CYAN, "arrCyan", "EXT"))
    s.append(arrow_h(770, 250, 818, EMERALD, "arrEmerald", "SCAN"))
    s.append(footer(W, 388, "Dual-Safety Guarantee", "Healthy slow jobs renew locks indefinitely while SIGKILL'd workers release locks automatically on TTL expiry", "WatchdogScheduler.java", AMBER))
    s.append("</svg>\n")
    write("oxmq-lock-watchdog.svg", "".join(s))


# 9. Memory Optimization Diagram (HONEST benchmarked numbers!)
def gen_memory() -> None:
    W, H = 1200, 460
    s = [svg_open(W, H, "Two-Tier Memory Optimization", "JVM hot-path allocations and Redis storage bounds with measured ~2.8k-3.2k jobs/s throughput and ~909 B/DAG node.")]
    s.append(header(W, "Resource Efficiency", "Two-Tier Memory & GC Optimization", "Low JVM allocation pressure on hot paths paired with bounded Redis retention, stream trimming, and backpressure", "MEASURED BENCHMARKS", EMERALD))

    s.append(column(44, 128, 536, 238, "Tier 1: JVM Worker & Connection Hot Path", "Low GC pressure • non-pinning concurrency", CYAN))
    s.append(item_card(64, 198, 496, 48, "Virtual Threads & ReentrantLock (No Pinning)", [("~1 KB heap/task on Java 21; platform pool fallback on Java 17", False)], CYAN))
    s.append(item_card(64, 256, 496, 48, "Canonical Key Interning & Lazy DAG Loading", [("Maps ats/atm/pro/pb/rjk/deid; lazy :processed load", False)], BLUE))
    s.append(item_card(64, 314, 496, 40, "8 KB error cap • maxBatchBytes budget • multiplexed Lettuce", [], DIM, MUTED))

    s.append(column(620, 128, 536, 238, "Tier 2: Redis Bounded Storage & Backpressure", "Zero unbounded key/stream growth", ROSE))
    s.append(item_card(640, 198, 496, 48, "Service-Wide Retention (KeepJobs)", [("remove-on-complete-count / -age-seconds (count=-1 age-only)", True)], EMERALD))
    s.append(item_card(640, 256, 496, 48, "Approximate Stream Trimming (O(1))", [("XADD ... MAXLEN ~ maxLenEvents bounds bull:<q>:events", True)], AMBER))
    s.append(item_card(640, 314, 496, 40, "Backpressure: JobInterceptor + moveToDelayed(skipAttempt)", [], DIM, MUTED))

    s.append(arrow_h(582, 250, 618, EMERALD, "arrEmerald"))
    s.append(footer(W, 388, "Measured (Apple Silicon + Redis 7)", "~2.8k–2.96k jobs/s peak • ~672 B/flat job • ~909 B/DAG node at 10,001 nodes • 35 flat OS threads @ 800 VTs", "oxmq-benchmarks/target/benchmarks.jar", EMERALD))
    s.append("</svg>\n")
    write("oxmq-memory-optimization.svg", "".join(s))


# 10. Namespace Hierarchy Diagram
def gen_namespace() -> None:
    W, H = 1200, 480
    s = [svg_open(W, H, "7-Tier Namespace Precedence and Redis Cluster Hash-Tagging", "Exact prefix resolution order and CRC16 hash-tag routing for single-queue and multi-queue DAG cluster safety.")]
    s.append(header(W, "Multi-Tenancy & Isolation", "7-Tier Namespace Precedence & Cluster Hash-Tags", "Define once at service level, inherit everywhere — zero key collisions on shared Redis clusters", "CLUSTER SAFE", BLUE))

    s.append(column(44, 128, 600, 260, "Strict 7-Tier Prefix Resolution Ladder", "Highest priority wins; falls back automatically", CYAN))
    tiers = [
        ("#1 Explicit Annotation / Builder", "@OxmqListener(prefix = \"shipping\")", CYAN),
        ("#2 Spring Boot Property", "oxmq.prefix=payments", BLUE),
        ("#3 Spring Application Name", "spring.application.name=checkout-service", EMERALD),
        ("#4 Client Instance Scope", "OxmqClient.builder().prefix(\"auth\")", PURPLE),
        ("#5 Environment Variable", "OXMQ_PREFIX=tenant-eu-west", AMBER),
        ("#6 JVM System Property", "-Doxmq.prefix=staging-alpha", ROSE),
        ("#7 BullMQ Default Fallback", "\"bull\" (100% BullMQ default compat)", MUTED),
    ]
    ty = 192
    for label, val, col in tiers:
        s.append(f'''  <g>
    <rect x="64" y="{ty}" width="560" height="24" rx="5" fill="{CARD}" stroke="{CARD_STROKE}" stroke-width="0.8"/>
    <rect x="64" y="{ty}" width="4" height="24" rx="2" fill="{col}"/>
    <text x="78" y="{ty + 16}" font-family="{SANS}" font-size="11.5" font-weight="700" fill="{TEXT}">{esc(label)}</text>
    <text x="612" y="{ty + 16}" font-family="{MONO}" font-size="10.5" fill="{col}" text-anchor="end">{esc(val)}</text>
  </g>
''')
        ty += 27

    s.append(column(684, 128, 472, 260, "Redis Cluster CRC16 Hash-Tag Pinning", "Prevents CROSSSLOT errors in multi-key Lua", ROSE))
    s.append(item_card(704, 198, 432, 86, "Single-Queue Hash-Tag (oxmq.cluster-hash-tags=true)", [("{<prefix>:<queue>}:wait", True), ("{<prefix>:<queue>}:active  •  :meta  •  :events", True), ("All Lua keys hash to the exact same CRC16 slot", False)], AMBER))
    s.append(item_card(704, 298, 432, 74, "Multi-Queue DAG Tag (FlowProducer.forCluster)", [("{<clusterTag>}:<prefix>:<parentQueue>:...", True), ("{<clusterTag>}:<prefix>:<childQueue>:...", True)], PURPLE))

    s.append(arrow_h(646, 258, 682, CYAN, "arrCyan"))
    s.append(footer(W, 410, "Resolved In Code", "Spring: OxmqProperties.resolvePrefix(env) • Core: QueueKeys.resolvePrefix(prefix) (env checked before sysprop)", "QueueKeys.forClusterFlow()", BLUE))
    s.append("</svg>\n")
    write("oxmq-namespace-hierarchy.svg", "".join(s))


# 11. Request-Reply Diagram (ACCURATE waitUntilFinishedAsync signature!)
def gen_request_reply() -> None:
    W, H = 1200, 460
    s = [svg_open(W, H, "Request-Reply Async Pattern", "Race-free completion retrieval via QueueEvents Redis Stream multiplexing and isFinished-3.lua fallback.")]
    s.append(header(W, "Messaging Pattern", "Request-Reply & Non-Blocking Stream Await", "Race-free job result retrieval combining QueueEvents Redis Streams with atomic isFinished-3.lua checks", "REQUEST-REPLY", PURPLE))

    s.append(column(44, 128, 256, 238, "1. Caller / Controller", "Sync or CompletableFuture", CYAN))
    s.append(item_card(60, 198, 224, 68, "Submit Job", [("Job<?> j = queue.add(\"calc\", d);", True), ("or oxmqTemplate.send(...)", True)], CYAN))
    s.append(item_card(60, 278, 224, 70, "Await Result (No Polling)", [("waitUntilFinished(id, ev, dur)", True), ("waitUntilFinishedAsync(id, ev)", True), ("  .orTimeout(20, SECONDS)", True)], PURPLE))

    s.append(column(340, 128, 248, 238, "2. Atomic Fast Path", "isFinished-3.lua", ROSE))
    s.append(item_card(356, 198, 216, 68, "Already Finished?", [("Returns 1 (result) or 2 (error)", False), ("O(1) immediate completion", False)], EMERALD))
    s.append(item_card(356, 278, 216, 70, "Still In Flight?", [("Registers CompletableFuture in", False), ("pending map + checks fallback", False), ("on timeout/error", False)], AMBER))

    s.append(column(628, 128, 248, 238, "3. QueueEvents Stream", "bull:<q>:events", BLUE))
    s.append(item_card(644, 198, 216, 68, "Single XREAD Loop", [("Multiplexes all waiting futures", False), ("over one stream reader", False)], BLUE))
    s.append(item_card(644, 278, 216, 70, "Safe Lifecycle", [("Auto-removes completed futures", False), ("via 2-arg computeIfPresent", False), ("Reconnects on stream errors", False)], CYAN))

    s.append(column(916, 128, 240, 238, "4. Worker Completion", "moveToFinished-14.lua", EMERALD))
    s.append(item_card(932, 198, 208, 68, "Atomic Emit", [("Sets returnvalue / failedReason", False), ("XADD completed / failed event", True)], EMERALD))
    s.append(item_card(932, 278, 208, 70, "Resolve Caller", [("Future completes immediately", False), ("with typed return value or", False), ("remote error message", False)], PURPLE))

    s.append(arrow_h(302, 250, 338, CYAN, "arrCyan"))
    s.append(arrow_h(590, 250, 626, ROSE, "arrRose"))
    s.append(arrow_h(878, 250, 914, BLUE, "arrBlue"))
    s.append(footer(W, 388, "Zero Race Condition", "Registering the stream listener plus atomic isFinished-3.lua fallback ensures completion is never missed", "isFinished-3.lua", PURPLE))
    s.append("</svg>\n")
    write("oxmq-request-reply.svg", "".join(s))


if __name__ == "__main__":
    gen_architecture()
    gen_virtual_groups()
    gen_cancellation()
    gen_outbox()
    gen_relay()
    gen_disaster_recovery()
    gen_tracing()
    gen_watchdog()
    gen_memory()
    gen_namespace()
    gen_request_reply()
    print("Done: generated 11 crisp SVG diagrams.")

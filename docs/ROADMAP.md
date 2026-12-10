# Wagtail Roadmap (Phase 2: Personal Agent Evolution)

Wagtail **v1.0.0** established the foundational control plane, concurrent multi-machine workers, SQLite WAL + FTS5 state & memory kernel, Remote MCP OAuth 2.1 gateway, Telegram Bot, and nightly memory consolidation.

Phase 2 (**M2.0–M2.3**) evolves Wagtail from a reactive multi-machine tool runner into a **context-aware Personal Agent** grounded in real-world schedule, active terminal work, and multi-channel life signals.

---

## M2.0 — Time Anchor, Terminal Awareness & Session Continuity

1. **Personal Calendar (CalDAV First)** — **Done**
   - Self-hosted Radicale holds the personal calendar (`个人日历`) and automatically synced NJU timetable (`南大课表`).
   - Full CRUD + RFC 5545 `VALARM` reminders (`calendar_today`, `calendar_upcoming`, `calendar_free_slots`, `calendar_create_event`, `calendar_update_event`, `calendar_delete_event`) live and verified end-to-end with Xiaomi Calendar via DAVx5.
   - Deferred until needed: multi-alarm lists, single-instance `RRULE` overrides, SQLite incremental cache.
2. **`tmux` Active Session Perception**
   - Extend worker Tier-1 read-only tools with safe `tmux` inspection (`list-sessions`, `list-windows`, bounded `capture-pane`) to see live builds, long-running training/tests, or stalled terminal panes without invasive hooks.
3. **Logical Session Sync & Auto-Matching**
   - Automatically associate active git branches, working directories, and `tmux` panes with existing `logical_sessions` in `wagtail_core.db`.
   - Reduce manual `session_checkpoint` friction by generating structured draft checkpoints on context switch.

---

## M2.1 — Multi-Source Personal Perception (Work + Life Signals)

1. **Work Watchers & Pluggable Perception (Passive & Low-Noise)**
   - **Done**: 0-LLM Unified Watcher (`aihot_items`, `aihot_resets`, `cluster_workers` with `confirm_failures` debounce, `github_issues`, `github_prs`, `rss`, `webpage`), outbox reliable delivery, quiet hours, 3-slot briefs (`09:00` / `12:30` / `18:30`), resident LLM polish + dual-model read-only ops triage, and External Worker Bus v2 (QBot Webhook + Dot Resend HTTPS + native PR review + `👀` ACK).
   - **Planned (Pluggable Collectors — "Collectors Outsourced, Single Brain")**:
     - Built-in structured sources: `lore_list` (`lore.kernel.org` Atom + author/thread dedup), `gitlab_mrs` / `gitlab_issues`, `github_prs` comment/review tracking, `github_releases`, `calendar_alerts`, and `worker_dispatch` Brain tool.
     - Active pull bridge (`script` / `webchanges` CLI on `dmit-hk`, zero resident RAM) for CSS/XPath selection, line diffs, and isolated `0600` Cookie sources with `auth_expired` alerts.
     - Passive push webhook (`POST /internal/watcher/ingest`) so heavy JS/multi-step login collectors (e.g. `changedetection.io` on `nju-beast`/`aliyun` or a dedicated CAS data-plane proxy like `nova-mcp` for 3+ NJU CAS systems) can feed straight into Wagtail's unified dedup/quiet-hours/brief pipeline without touching core code.
2. **Communication & Life Context Bridges (Opt-In, Local-First)**
   - Plug-in ingestion adapters for personal communication summaries (e.g., local WeChat digest bridge) and activity/fitness feeds (e.g., Strava / cycling logs) stored strictly in topic-isolated `pull_only` memory partitions.
3. **Strict Privacy Partitioning**
   - Enforce per-topic isolation and PII scrubbing rules before any external LLM call or cross-device sync.

---

## M2.2 — Proactive Agent Loop & Smart Briefings

1. **Morning Brief & Evening Wrap-Up**
   - Scheduled Telegram cards combining CalDAV schedule, active `logical_sessions`, pending PRs/jobs, and open blockers.
2. **Event-Driven Nudges (Anti-Nagging)**
   - Trigger notifications only on high-signal state transitions (e.g., a 2-hour build finishes/fails, an upcoming calendar block collides with an active task, or a PR review arrives), respecting quiet hours and cooldowns.
   - Start with routine classes visible in the calendar and alerts for time-sensitive events such as exams, appointments, departures, or near-term schedule changes. Record a deadline separately from any time reserved to work on it. Use one reminder channel per event and adjust the defaults after the trial.
3. **Interactive Telegram Approvals & Quick Actions**
   - Inline confirmation buttons for Tier-2 actions, session checkpoint approval, and quick `/snooze` or `/defer` controls.
4. **Autonomous Task Engine: Scheduled, Polling & Triggered Tasks (Decoupled from Personal Calendar)**
   - Keep system/agent follow-ups out of personal CalDAV calendars by giving `WagtailBrain` native SQLite-backed task primitives:
     - **Scheduled tasks (one-shot / cron)**: run a bounded Brain turn or send a direct nudge at a specific timestamp or cron expression (e.g., model-promo expiry checks, nightly verification probes).
     - **Polling tasks (stateful condition checks)**: periodically evaluate a condition (job completion, PR review arrival, metric threshold, discount/quota probe) with backoff, max-attempts, and auto-cancel once satisfied.
     - **Trigger-driven tasks (event → action)**: react to inbound webhooks, watcher state transitions, worker online/offline events, or incoming channel files by waking `WagtailBrain` with a bounded goal instead of only emitting passive notifications.
   - **Tiered Autonomy Policy (L0 / L1 / L2)**:
     - **L0 (Auto & silent/logged)**: nudges, read-only diagnostics/tests, `pull_only` memory/session updates, draft generation.
     - **L1 (Auto + reversible notice)**: low-risk reversible adjustments (e.g., model-schedule env switch, draft PR on an isolated branch for Dot/QBot blind review) with immediate notification and rollback info.
     - **L2 (HITL required)**: merging PRs, production service mutations, destructive deletions, external messages, or spending/high-risk commands.

---

## M2.3 — Memory Kernel v2 (Hybrid Retrieval & Lifecycle)

1. **Hybrid Retrieval (FTS5 + Local/API Embeddings)**
   - Augment SQLite FTS5 lexical search with optional vector similarity for better recall of paraphrased preferences and past debugging lessons.
2. **Memory Lifecycle & Confidence Decay**
   - Track evidence timestamps, verification count, and automatic staleness warnings during nightly consolidation so outdated facts are pruned rather than accumulated.
3. **Bi-Directional Markdown Sync**
   - Allow editing curated Markdown views (`markdown-view/`) and syncing reviewed changes back into `wagtail_core.db` cleanly.

---

## Prioritized Execution Order (Agreed 2026-12-07)

0. **Operational Hygiene & Baseline (`v1.1.0`)**
   - Unify docs & worker scripts into `winddd666/wagtail` as single source of truth; replace ad-hoc `scp` with git-archive deployment (`scripts/deploy_dmit.sh`) and tag `v1.1.0` rollback point.
   - Verify unexercised live paths (`jarvis-consolidate` audit, 12:30/18:30 real brief delivery, offline-debounce drill).
1. **Expose External Workers to Brain (HITL-Gated)**
   - Wire `worker_dispatch` (gated behind HITL approval) and read-only `worker_check_ack` into `WagtailBrain`, zero `gh` CLI dependency on `dmit-hk`, and move to a dedicated least-privilege Wagtail GitHub App for private-repo Issue operations.
2. **Demand-Driven Pluggable Watchers**
   - Ship concrete high-value sources first (`github_prs` comment/review tracking, `lore_list` for `lore.kernel.org`, `gitlab_mrs`/`gitlab_issues`, concrete course/webpage diff), plus the dual pluggable hooks (`script`/`webchanges` active pull + `POST /internal/watcher/ingest` passive webhook).
3. **Terminal Awareness → Session Continuity (`tmux` first, then `/bind` & `session_match`)**
   - Add Tier-1 read-only `tmux` inspection first, then build automatic `logical_sessions` matching on top of git + `tmux` signals.
4. **Multi-Channel Multimodal Ingestion (Telegram first, then WeChat Claw + Memos)**
   - Start with Telegram image (VLM/OCR) + voice (ASR, optionally on `nju-beast` 16GB GPU), then share the pipeline with WeChat Claw, `mdview-pdf`, and Memos.
5. **Autonomous Task Engine (`schedule` / `poll` / `trigger` + Tiered Autonomy L0/L1/L2)**
   - Give `WagtailBrain` native one-shot/cron schedules, stateful condition polling, and event-triggered wakeups so agent follow-ups stay out of personal calendars and progress multi-step goals safely within explicit autonomy boundaries.
6. **Memory Kernel v2** (hybrid retrieval, confidence decay, bidirectional Markdown sync, nightly `codex`/`agy` digestion).
7. **Polish & UX** (brief card typography, quick `/snooze`/`/defer` buttons — iterate gradually from real daily usage).

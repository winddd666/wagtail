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
     - Built-in structured sources: `lore_list` (`lore.kernel.org` Atom + author/thread dedup), `gitlab_mrs` / `gitlab_issues`, `github_prs` comment/review tracking, `github_releases`, and `worker_dispatch` Brain tool. *(Note: `calendar_alerts` was intentionally dropped in Phase 2 closure since native CalDAV `VALARM` via DAVx5 already handles mobile reminders.)*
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
4. **Phase 2 Closure (`v2.0.0`) — Done (2026-12-10)**
   - Completed full-repo feature & bug audit (QBot + Dot dual blind review), merged PR #12 (WeChat transport), PR #13 (audit regression fixes & systemd alignment), PR #14 (Group A reliability: Hub approvals persistence, poll requeue, Rust/Python Hub-A failback & SQL optimistic lock), PR #15 (Group C: CalDAV ETag/SEQUENCE, `scripts/sync_nju_calendar.py`, Watcher 304/pagination guards & legacy memory cleanup), plus `session_manage(action="fork")` and `wagtail-session-pick`.
5. **Polish & UX (Issue #8)** (ongoing long-term iteration from daily usage: brief card typography, message tone/copy, quick `/snooze`/`/defer` buttons).

---

## Phase 3 — Architecture Modernization, Web Agent Suite & Autonomous Task Engine

> **Versioning & Deployment Policy**: `X.0.0` = architectural / breaking migration; `3.Y.0` = single-theme milestone (2–4 PRs merged to `main`, tagged and deployed across all 5 machines); `3.Y.Z` = hotfix / light operational tweak; untagged intermediate commits on `main` are not deployed.

### `v3.0.0` — Architecture Decoupling, Repo Modernization & Progressive Tools (Done)

1. **Repository Modernization, CI & Full Rename (`PR #16`)**:
   - Added `pyproject.toml`, dependency groups (CalDAV / sync / dev), and GitHub Actions CI (Python 3.11/3.12 unittest, Ruff lint, Rust `cargo test` & musl static build).
   - Unified code, Rust crate/binary, systemd units, state directory (`/opt/nano-jarvis` → `/opt/wagtail`), and SQLite filenames (`jarvis_core.db` → `wagtail_core.db`) with idempotent migration & rollback (`scripts/migrate_to_wagtail.sh`).
2. **Decouple `wagtail-tg-bot` God Process & Split Monolithic Modules (`PR #17`)**:
   - Split monolithic `brain/`, `watchers/`, and `worker/` packages, and extracted standalone `wagtail-core` (Brain + State + Watcher + Autonomous/EventBus + Channel Bridge) and thin channel adapters (`wagtail-tg-adapter` / remote `wagtail-weixin`). *(Note: On the 1 GB RAM `dmit-hk` control plane, `wagtail-tg-bot.service` serves as the single-process resident host with embedded `:18782` HTTPS Channel Bridge for remote WeChat edge daemons to save ~25 MB Python RSS while preserving full native Telegram HITL/media/tmux UX.)*
3. **Progressive Tool & Skill Exposure (`PR #18`)**:
   - Replaced flat tool schemas in Brain prompts with progressive `CORE_TOOL_NAMES` + `TOOL_PACKS` + `skill_load` auto-mounting (zero-orphan invariant tested).
4. **LLM Schedule Alignment**:
   - Switched `QODER_OFFPEAK_PRESET` daytime slots from `MiniMax-M4` (`qoder-team/mmodel_latest`) to `DeepSeek-Flash` (`qoder-team/dfmodel`).

### `v3.1.0` — Web Agent Execution, File Transfer & Session Safety Net (Done)

Enable web MCP clients (e.g., Gemini Custom Connected Apps / Task mode) to directly code, run long builds, and transfer files on local SSDs across enrolled machines, fully replacing `local-shell-mcp` and legacy `sshfs` mounts:

1. **Native File Write / Patch, Paged Read, Tree & Secret Scan (`PR #27`)**: Added `remote_write_file`, `remote_edit_file` (exact search/replace, multi-edit, optimistic `expected_sha256` lock, unified diff preview), `remote_tree`, `remote_secret_scan` (redacted preview only), and `start_line`/`end_line` pagination for `remote_read_file` under `allowed_roots` + strict security walls.
2. **Resilient Execution (`PR #28`)**: Extended `remote_shell` / `shell_exec` with `persist_on_timeout=true` (promote long commands into tracked background jobs returning `job_id`, reusing `remote_job_status`/`remote_job_logs`/`cancel_remote_job`) and bounded LRU+TTL `idempotency_key` deduplication.
3. **Cross-Machine File Transfer & Revocable Download Links (`PR #29`)**: Added chunked streaming `file_chunk_read`/`file_chunk_write` (256 KiB chunks, 50 MiB cap, streaming SHA-256 verification), `remote_transfer`, and `link_create`/`link_revoke` + `GET /dl/<token>` revocable HTTPS download links.
4. **Web MCP Session Auto-Binding & Activity Safety Net (`PR #30`)**: Auto-binds `mcp_session_id -> logical_session_id`, logs secret-free summaries of mutating tools into `session_activities`, surfaces `recent_unfolded_activities` on `session_manage(resume)`, and folds them automatically on `plan_manage` checkpoints.

### `v3.2.0` — Autonomous Task Engine (Done)

Approved Autonomous Engine specification: [docs/AUTONOMOUS-TASK-ENGINE.md](./AUTONOMOUS-TASK-ENGINE.md).

1. **Hot Runtime Config + Schedule & 0-LLM Poll Kernel (`PR #31`)**: SQLite `runtime_config` (`config_manage` with instant reload & 1-step rollback), `autonomous_tasks` / `autonomous_task_runs` with atomic leases & crash recovery, `schedule` (`once` / `cron` / `misfire` policies) + `poll` (built-in probes + `remote_cmd_probe`), creation-time Preflight `recipe_json`, code-enforced `granted_scopes`, `task_manage` tool, and Telegram `/tasks` control panel.
2. **Unified `EventBus` & Trigger Engine (`PR #32`)**: Route `watcher.*`, `channel.*.attachment`, `worker.*`, and `webhook.*` events through 0-LLM filters, `dedup_key` idempotency, `cooldown_s`, and hourly circuit breakers.
3. **`worker_agent` Headless CLI Delegation (`PR #33`)**: Let `WagtailBrain` delegate heavy multi-file engineering/research tasks to isolated `codexp` / `agyp` runs on primary dev hosts and auto-poll until completion.

### `v3.3.0` — Memory Kernel v2, Mobile Multimodal & Web Tools (Done)

1. **Memory Kernel v2, Ad-Hoc Binding Fixes & Cold Archival (`PR #34`)**: Hybrid retrieval (FTS5 + optional OpenAI-compat embeddings / zero-dependency CJK n-gram fallback via RRF), time-decayed `effective_confidence` + `verify_memory()`, strong/weak project evidence separation + `session_manage(action="rebind")`, automatic project cooling (`dormant`) & archive candidates, bidirectional anchored Markdown sync, and Issue #10 `.jsonl.gz` + `rclone copy` cold episode archival.
2. **WeChat Multimodal Vision, Expanded Commands & Dual-Channel Relay (`PR #35`)**: Inbound/outbound `ITEM_IMAGE` encryption & Qoder native `image_url` multimodal pipeline (zero local VLM, compact text-only history), `/sessions`/`/tasks`/`/brief` commands, and cross-process file-backed `WeixinOutboxRelay` (`POST /api/v1/channel/outbox/pull`).
3. **TG/WeChat Bidirectional Media, Voice ASR & SSRF-Safe Web Tools (`PR #36`)**: Telegram `getFile`/`download_file`/`sendPhoto`/`sendDocument` + inbound photo/document/voice handling, WeChat `ITEM_VOICE` ASR & outbound `image_path`/`file_path` outbox delivery, plus pure-stdlib `web_fetch` (per-hop IP-pinned anti-DNS-rebinding SSRF guard) & `web_search` (`web` tool pack).
4. **Watcher Noise & Context Continuity Fixes (`PR #38`)**: 0-LLM `job_status` terminal probe silences cancelled & short interactive shell jobs (investigating failures only), and proactive watcher/brief notifications are atomically persisted into chat `recent_turns` via `SessionStore.mutate()`.

---

## Phase 4 — Security, Auth & Privacy Architecture (`v4.0.0`)

1. **Security & Auth Hardening (Deferred from Issue #5 Group B)**: OAuth 2.1 fine-grained scopes, DCR `/oauth/register` abuse protection & client caps, strict `redirect_uri`/PKCE checks, constant-time `ingest.token` & `channel_bridge.token` enforcement, cluster-wide SSRF egress guardrails, `script` watcher env sandboxing, and Hub metadata/response caps.
2. **Private Memory Protection**: Pre-write secret/PII scrubbing, sensitivity partitioning, and encrypted cold archival (`rclone crypt` / client-side encryption).
3. **Polish & UX (Issue #8)** and optional browser conversation sync / MCP Client expansion.

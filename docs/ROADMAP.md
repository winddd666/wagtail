# Wagtail Roadmap (Phase 2: Personal Agent Evolution)

Wagtail **v1.0.0** established the foundational control plane, concurrent multi-machine workers, SQLite WAL + FTS5 state & memory kernel, Remote MCP OAuth 2.1 gateway, Telegram Bot, and nightly memory consolidation.

Phase 2 (**M2.0–M2.3**) evolves Wagtail from a reactive multi-machine tool runner into a **context-aware Personal Agent** grounded in real-world schedule, active terminal work, and multi-channel life signals.

---

## M2.0 — Time Anchor, Terminal Awareness & Session Continuity

1. **Personal Calendar (CalDAV First)**
   - **Available now.** Self-hosted Radicale holds the personal calendar and the automatically synced NJU timetable. Wagtail reads both on demand through `calendar_today`, `calendar_upcoming`, and `calendar_free_slots`.
   - **First week of real use.** Use Xiaomi Calendar for the day view and quick manual edits. Create a real event on the phone, confirm Wagtail sees it, then change the event through CalDAV and check that the phone reflects the change. Track missed or delayed syncs, friction when entering an event, and whether reminders arrive as intended. Revisit the phone client after that trial.
   - **Planned write access.** Let Wagtail propose creating or rescheduling events in the personal calendar. Show the interpreted date and time, and show both the old and new times for a reschedule. Write after confirmation and keep the automatically synced NJU timetable outside this write scope.
   - **Later.** Reassess additional CalDAV providers and incremental sync into SQLite after the first week of actual use.
2. **`tmux` Active Session Perception**
   - Extend worker Tier-1 read-only tools with safe `tmux` inspection (`list-sessions`, `list-windows`, bounded `capture-pane`) to see live builds, long-running training/tests, or stalled terminal panes without invasive hooks.
3. **Logical Session Sync & Auto-Matching**
   - Automatically associate active git branches, working directories, and `tmux` panes with existing `logical_sessions` in `wagtail_core.db`.
   - Reduce manual `session_checkpoint` friction by generating structured draft checkpoints on context switch.

---

## M2.1 — Multi-Source Personal Perception (Work + Life Signals)

1. **Work Watchers (Passive & Low-Noise)**
   - Lightweight watchers for git commit/branch activity, CI/PR status, and long-running worker jobs.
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

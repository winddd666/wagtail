# Wagtail

**Wagtail** is a lightweight, zero-dependency (Python stdlib + optional Rust edge worker) **Personal Multi-Machine Agent & State Kernel**.

It connects your personal machines (laptops, workstations, servers) behind a single control plane, exposes a unified **Remote MCP OAuth 2.1 Gateway** and **Telegram Bot**, and maintains an **anti-nagging SQLite WAL + FTS5 State & Memory Kernel** that preserves project context, logical sessions, and long-term rules across tools and devices.

## Highlights

- **Zero Third-Party Python Dependencies**: Pure Python 3.11+ standard library across the control plane, state kernel, MCP gateway, LLM client, and Telegram Bot. Minimal core agent/tool primitives (`tool_registry.py`, `scheduler.py`, `context.py`, `jobs.py`, etc.) are vendored directly from [`nano-agent`](https://github.com/winddd666/nano-agent).
- **Multi-Machine Control Plane & Workers**:
  - **Hub (`wagtail/control_plane.py`)**: Central HTTP control plane with per-machine tokens, task dispatch, job log streaming, and health heartbeats.
  - **Python Worker (`wagtail/worker_py.py`)**: Concurrent 4-thread worker supporting Tier-1 read-only inspection (`rg` with hard timeout, directory listing, git status/diff, file read with sensitive-file blocklist) and Tier-2 named/long-running job management.
  - **Rust Edge Worker (`edge_worker/`)**: Low-footprint Tier-0 native worker for heartbeat, command inspection, and resource-constrained hosts.
- **SQLite WAL + FTS5 State & Memory Kernel (`wagtail/core_state.py`, `wagtail/core_tools.py`)**:
  - Unified tables for `rules`, `projects`, `logical_sessions`, `memories`, and `checkpoints`.
  - **Anti-Nagging Memory Policy**: Only tiny `always`-inject rules enter the default prompt; topic-isolated `pull_only` memories are retrieved on demand via FTS5.
  - **Nightly Consolidator (`wagtail/consolidate.py`)**: Extracts durable memories from completed sessions, deduplicates/prunes stale items, and exports a human-readable Markdown mirror (`markdown-view/`).
- **Remote MCP OAuth 2.1 Gateway (`wagtail/mcp_server.py`)**:
  - Exposes 16 MCP tools (multi-machine inspection/dispatch + state/memory kernel) over Streamable HTTP with PKCE OAuth 2.1 and dynamic client registration for web/mobile/desktop MCP clients.
- **Telegram Bot (`wagtail/telegram_bot.py`) & Dual-Tier LLM Client (`wagtail/llm.py`)**:
  - Owner-allowlisted Telegram interface with HTML card rendering, in-place progress updates, `/think` smart-tier escalation, Doom-Loop guard, and forced text-only synthesis on final tool step.

## Repository Layout

```text
wagtail/
├── wagtail/                     # Wagtail control plane, state kernel, MCP, Telegram bot & tests
│   ├── control_plane.py        # Multi-machine Hub server
│   ├── worker_py.py            # Concurrent Python edge worker (Tier 1 & Tier 2)
│   ├── core_state.py           # SQLite WAL + FTS5 state & memory kernel
│   ├── core_tools.py           # State & memory tools for Brain & MCP
│   ├── consolidate.py          # Nightly memory consolidation & Markdown export
│   ├── mcp_server.py           # Remote MCP OAuth 2.1 + Streamable HTTP gateway
│   ├── brain.py                # Agent orchestration loop with Doom-Loop guard
│   ├── llm.py                  # OpenAI-compatible dual-tier LLM client
│   ├── telegram_bot.py         # Telegram Bot front-end
│   ├── hub_tools.py            # Hub client & multi-machine tool wrappers
│   ├── protocol.py             # Auth tokens, URL validation, protocol constants
│   ├── skills/                 # Built-in operational skill definitions
│   └── test_*.py               # Full unit & integration test suite
├── edge_worker/                # Optional Rust Tier-0 edge worker (Cargo)
├── docs/
│   ├── multi-machine-protocol.md
│   └── ROADMAP.md              # Phase 2 (M2.0–M2.3) Personal Agent roadmap
├── systemd/                    # Sanitized systemd unit templates
└── *.py                        # Minimal stdlib primitives vendored from nano-agent
```

## Quick Start

### 1. Run the Full Test Suite

```bash
PYTHONPATH=. python3 -m unittest discover -s wagtail -p 'test_*.py' -v
```

### 2. Start the Hub + Local Python Worker

```bash
# Start Hub on localhost:18780
python3 -m wagtail.control_plane \
  --host 127.0.0.1 \
  --port 18780 \
  --state-dir ./cluster

# Start a Python Worker pointing to the Hub
python3 -m wagtail.worker_py \
  --hub-url http://127.0.0.1:18780 \
  --machine-id my-laptop \
  --token-file ./cluster/worker-my-laptop.token \
  --roots "$HOME/projects"
```

### 3. Start the Remote MCP Gateway

```bash
python3 -m wagtail.mcp_server \
  --host 127.0.0.1 \
  --port 18781 \
  --public-url https://mcp.example.com \
  --hub-url http://127.0.0.1:18780 \
  --admin-token-file ./cluster/admin.token \
  --state-db ./state/wagtail_core.db
```

### 4. Start the Telegram Bot

```bash
python3 -m wagtail.telegram_bot \
  --bot-token-file ./state/telegram.token \
  --allow-users 123456789 \
  --hub-url http://127.0.0.1:18780 \
  --admin-token-file ./cluster/admin.token \
  --state-db ./state/wagtail_core.db
```

See [`systemd/`](systemd/) for production deployment templates (Hub, MCP, Telegram Bot, Worker, and nightly Consolidation timer).

### 5. Read a CalDAV account

Set `WAGTAIL_CALDAV_HOME` to the account's calendar home URL, such as
`http://127.0.0.1:5232/username/`. Configure a read-only account and provide its
netrc file as the systemd credential `caldav.netrc`, or set
`WAGTAIL_CALDAV_NETRC` to a mode-0600 file. Set `WAGTAIL_CALDAV_TZ` to the
owner's IANA timezone (default `Asia/Shanghai`).

Install `icalendar` and `recurring-ical-events` in the service's Python
environment when enabling CalDAV. The Brain and OAuth-protected MCP gateway then
offer `calendar_today`, `calendar_upcoming`, and `calendar_free_slots`.
The owner-approved Telegram bot offers these tools in private chats.

### 6. Host tmux sessions from Telegram

Python Workers running with `policy_mode: sandbox_exec` expose `tmux` tools
(Tier-0 nodes are rejected by the Hub capability gate). Typical owner flow:

| Command | Effect |
| --- | --- |
| `/tmux` | List panes on all tmux-capable workers (agent label, cwd, git branch) plus the bound pane's latest screen |
| `/bind <worker_id>:<target>` | Bind this chat to a pane, e.g. `/bind <worker_id>:work:0.0` |
| `/send <text>` | Type one line into the bound pane and press Enter |
| `/key <key>` | Send `Enter`, `Escape`, `Up`, `Down`, `Tab`, `BTab`, `Space`, `C-c`, `C-d` or `C-z` |
| `/unbind` | Clear the binding |

CLI agent presets are limited to `agyp` and `codexp` (`agy` / `codex` are
aliases). The Brain may only *propose* `tmux_new` / `tmux_send` /
`tmux_interrupt` / `tmux_kill`; each proposal runs after the owner approves it
(inline button, `ok`, or `批准`). Proposals expire after 30 minutes, and an
expired approval is renewed automatically when tapped.

Known trade-offs (hardening tracked in issue #7):
- `tmux_new` accepts any existing directory except `.ssh` / `.gnupg`; it is
  not limited to `allowed_roots`.
- When starting an agent preset, the worker answers the update prompt with
  `Escape` and the trust prompt for the approved directory with `Enter`.
- `/send` and `/key` act immediately for allowlisted owners, without a
  per-action approval card.

### 7. Logical Session LCM Sync (Three-Layer Zoom)

`sandbox_exec` Python Workers also expose read-only `transcript_scan`, allowing
`wagtail/session_sync.py` to incrementally digest local `agyp` and `codexp`
transcripts by byte offset without modifying agent hooks or configs:

1. **Layer 1 — Standing Consensus (`standing_context_md` + `decisions`)**:
   Durable roadmap sequence, chosen/rejected alternatives with reasons, and
   project workflow preferences that persist across sub-milestones.
2. **Layer 2 — High-Res Recent Context (`summary_md` + `current_phase` + `next_actions`)**:
   Nuanced recap of active discussions, touched paths/branches, and next steps.
3. **Layer 3 — Collapsible Historical Chapters (`session_episodes` + FTS5)**:
   Completed chapters collapse into a 1-line TOC in `session_manage(action="resume")`
   while retaining denoised verbatim dialogue in SQLite for on-demand lossless
   recall via `session_manage(action="expand", episode_id=...)`.

Passive background sync runs every 15 minutes (with a 20-minute transcript idle
threshold and 7-day quiet auto-pause); `/sync` in Telegram or
`session_manage(action="sync")` over MCP triggers an immediate `min_idle_s=0`
catch-up.

Known trade-offs (cold archiving tracked in issue #10):
- Hot SQLite storage caps each episode's denoised dialogue (`16,000` chars) and
  strips bulky tool outputs/base64 blobs; full raw `.jsonl.gz` cloud archiving
  via `rclone copy` is tracked in issue #10.
- Background digest attribution relies on LLM JSON synthesis guided by git
  remote/path signals; cursors advance only after successful synthesis.

## Roadmap

See [`docs/ROADMAP.md`](docs/ROADMAP.md) for the Phase 2 (`M2.0`–`M2.3`) Personal Agent roadmap covering:
- **M2.0**: Calendar (CalDAV) & Personal Time Anchor + `tmux` Active Session Perception + Logical Session Auto-Linking
- **M2.1**: Multi-Source Life & Work Perception (Calendar + Git/Session + WeChat / Activity Watchers)
- **M2.2**: Proactive Agent Loop & Scheduled Briefings (Morning Brief, Idle/Blocker Nudges, Evening Wrap-up)
- **M2.3**: Memory & Knowledge Graph Evolution (Hybrid FTS5 + Embeddings, Confidence Decay, Cross-Machine Context Sync)

## Related Projects & Inspirations

- **[`winddd666/nano-agent`](https://github.com/winddd666/nano-agent)**: Wagtail is built directly on top of `nano-agent`, reusing its zero-dependency Python stdlib primitives (`tool_registry.py`, `scheduler.py`, `context.py`, `jobs.py`, `events.py`, `control.py`) and contributing general harness hardening improvements back upstream (e.g., [PR #3](https://github.com/winddd666/nano-agent/pull/3)).
- **[`fwerkor/local-shell-mcp`](https://github.com/fwerkor/local-shell-mcp)**: Inspired Wagtail's remote MCP control-plane architecture, OAuth-authenticated external client integration, and scoped multi-machine execution model.

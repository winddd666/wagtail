# Wagtail External Worker Bus Protocol (v3)

> Applies to the **Wagtail primary agent** and external Personal Bot workers (e.g. QBot, Dot, or other agentic platforms).

## 1. Architecture & Repository Boundaries (GitHub-Native)

- **Single primary brain**: Wagtail (`wagtail_core.db` + MCP gateway) remains the sole source of truth and scheduler.
- **External Personal Bots = controlled cloud workers**: External workers never write directly to `wagtail_core.db`, do not run duplicate 24/7 watchers, do not receive production SSH/Tailscale keys, and never act under the owner's personal GitHub account.
- **Repository split**:
  1. **Target code repositories** (`<owner>/<repo>`): Native in-place PR Reviews (line-level comments + `COMMENT` / `REQUEST_CHANGES` / `APPROVE` + `Outdated` collapse) and repo-scoped coding Issues. Protect `main` with a Branch Ruleset so bots can only open PRs.
  2. **Private forum repository** (`<owner>/wagtail-forum`): Cross-repo coordination, ops investigations, research reports, and private drafts (`tasks/<issue_number>/`, `reports/`, `drafts/`).
- **Zero-polling event triggers**:
  - **Inbound HTTP Webhook** (e.g. QBot inbound webhook → `HTTP 202 Accepted`);
  - **Send-only HTTPS Doorbell Email (Resend)** or SMTP fallback: matches `[wagtail:dot]` subject prefix with round-specific task ID (e.g. `[wagtail:dot] PR #<N> (<owner>/<repo>) [t:<task_id>]` or `[wagtail:dot] Issue #<N> [t:<task_id>]`); receiver extracts only target repo, number, and `task_id` and never executes email body text;
  - **SEP-3415 `MCP Events`** (`wagtail.task.created` via Standard Webhooks HMAC-SHA256) on `/mcp` for future native MCP 2.0 event subscribers.

## 2. ACK + Retry + Idempotency Protocol

1. **Immediate ACK (within 5–15 seconds, before heavy reading)**:
   - **PR tasks**: Add an `eyes` (`👀`) reaction directly on the target PR and post a round-specific comment `ACK <!-- wagtail-task:<task_id> -->` (so re-reviews on the same PR are unambiguously distinguished from prior rounds).
   - **Issue tasks**: Switch label `status:todo` → `status:running`, add an `eyes` (`👀`) reaction, and post `ACK <!-- wagtail-task:<task_id> -->`.
2. **ACK probing & retry**:
   - Probe via `python3 scripts/dispatch_worker.py --worker <w> --dispatch-repo <owner/repo> --pr <N> --check-ack` (or pass `--repo <target_owner/target_repo>` for cross-repo PRs; exit `0` = ACKed, `2` = not ACKed).
   - In `WagtailBrain`, use read-only `worker_check_ack` with `task_id` (and optionally `since_iso` / `target_repo`).
   - If unacknowledged after 3–5 minutes, re-ring once with `--no-issue-update` and the same `--task-id`.
3. **Idempotency & Inline Comments**: Prefix formal reviews/comments with `<!-- wagtail-task:<task_id> -->`. Attach concrete code-level findings as GitHub native line-level inline PR review comments.

## 3. Standard Issue Labels

| Group | Labels | Meaning |
|---|---|---|
| Assignee | `worker:wagtail` / `worker:qbot` / `worker:dot` | Current responsible worker |
| Status | `status:todo` → `status:running` → `status:review` / `status:blocked` → `status:done` | Task lifecycle state machine |
| Type | `type:coding` / `type:review` / `type:research` / `type:ops` | Task category |

## 4. Isolated GitHub App Identity

Create a dedicated Private GitHub App per external worker scoped only to selected repositories with `Contents: write`, `Issues: write`, `Pull requests: write`, and `Metadata: read`. Workers mint 1-hour installation tokens on demand via `scripts/github_app_token.py`.

## 5. Local Credentials Layout (never commit)

Store all secrets under `~/.config/wagtail-workers/` (`0700` directory, `0600` files):
- `qbot-webhook.json`: `{"name": "...", "url": "https://...", "token": "..."}`
- `dot-mail.json` (recommended send-only Resend HTTPS API):
  ```json
  {
    "provider": "resend",
    "api_key": "re_...",
    "from": "Wagtail <wagtail@bot.example.com>",
    "to": "doorbell-inbox@example.com"
  }
  ```
- `*.private-key.pem`: GitHub App private keys.

## 6. Usage Examples

```bash
export WAGTAIL_DISPATCH_REPO="<owner>/wagtail-forum"

# Native in-place PR review + ACK check
python3 scripts/dispatch_worker.py \
  --worker qbot \
  --dispatch-repo "<owner>/<repo>" \
  --pr 3 \
  --message "Blind-review PR #3 locally, add eyes ACK first, then submit native PR Review"

python3 scripts/dispatch_worker.py \
  --worker dot \
  --dispatch-repo "<owner>/<repo>" \
  --pr 3 \
  --check-ack

# Cross-repo / research Issue in private forum
python3 scripts/dispatch_worker.py \
  --worker dot \
  --create-issue \
  --type research \
  --message "Research topic X and post findings on this Issue"

# Mint/verify a GitHub App installation token (read-only check)
python3 scripts/github_app_token.py \
  --issuer "<CLIENT_ID_OR_APP_ID>" \
  --key ~/.config/wagtail-workers/<app>.private-key.pem \
  --check --verify-repo "<owner>/<repo>"
```

## 7. Watcher-Driven `auto_dispatch` & `/review` Commands

A `github_prs` watch rule can optionally include an `auto_dispatch` block in its `config`:

```json
{
  "repo": "<owner>/<repo>",
  "auto_dispatch": {
    "workers": ["qbot", "dot"],
    "on_events": ["pr_open", "pr_ready", "pr_review_cmd"],
    "mode": "auto",
    "max_daily": 4,
    "command_authors": ["<owner>"]
  }
}
```

- **Trigger granularity**:
  - `pr_open` (non-draft new PR) and `pr_ready` (Draft → Ready) trigger Round 1 automatically.
  - Draft opens (`pr_open_draft`) and ordinary commits (`pr_update`) never auto-dispatch.
  - Subsequent re-reviews are triggered explicitly by an allowlisted author commenting `/review`, `/review qbot`, or `/review dot` on the PR (`pr_review_cmd`).
- **Safety & modes**:
  - `mode: "auto"` dispatches immediately and posts a Telegram receipt; `mode: "confirm"` stages a multi-worker HITL approval card in Telegram before sending.
  - Hard loop guard ignores `pr_review`, `pr_comment`, `pr_open_draft`, and bot-authored PRs. Persistent SQLite `watch_meta` deduplication and `max_daily` prevent bursts.

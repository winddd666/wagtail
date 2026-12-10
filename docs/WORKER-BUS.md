# Wagtail External Worker Bus Protocol (v4)

> Applies to the **Wagtail primary agent** and external Personal Bot workers (e.g. QBot, Dot, or other agentic platforms).

## 1. Architecture & Repository Boundaries (GitHub-Native)

- **Single primary brain**: Wagtail (`wagtail_core.db` + MCP gateway) remains the sole source of truth and scheduler.
- **External Personal Bots = controlled cloud workers**: External workers never write directly to `wagtail_core.db`, do not run duplicate 24/7 watchers, do not receive production SSH/Tailscale keys, and never act under the owner's personal GitHub account.
- **Repository split**:
  1. **Target code repositories** (`<owner>/<repo>`): Native in-place PR Reviews (line-level P0/P1 comments + non-blocking `COMMENT` review event + `Outdated` collapse) and repo-scoped coding Issues. Protect `main` with a Branch Ruleset so bots can only open PRs.
  2. **Private forum repository** (`<owner>/wagtail-forum`): Cross-repo coordination, ops investigations, research reports, and private drafts (`tasks/<issue_number>/`, `reports/`, `drafts/`).
- **Zero-polling event triggers**:
  - **Inbound HTTP Webhook** (e.g. QBot inbound webhook → `HTTP 202 Accepted`);
  - **Send-only HTTPS Doorbell Email (Resend)** or SMTP fallback: matches `[wagtail:dot]` subject prefix with round-specific task ID (e.g. `[wagtail:dot] PR #<N> (<owner>/<repo>) [t:<task_id>]` or `[wagtail:dot] Issue #<N> (<owner>/<repo>) [t:<task_id>]`, also tolerating legacy Issue subjects without `(<owner>/<repo>)`); receiver extracts only target repo, number, and `task_id` and never executes email body text;
  - **SEP-3415 `MCP Events`** (`wagtail.task.created` via Standard Webhooks HMAC-SHA256) on `/mcp` for future native MCP 2.0 event subscribers.

## 2. Silent `👀` ACK + Retry + Idempotency Protocol (Zero Timeline Spam)

1. **Immediate silent ACK (within 5–15 seconds, before heavy reading — NO `ACK` comments on PRs)**:
   - **PR tasks (Round 1)**: Add an `eyes` (`👀`) reaction directly on the target PR (`POST /repos/{owner}/{repo}/issues/{pr}/reactions`). **Never** post top-level `ACK <!-- ... -->` comments on PRs.
   - **PR tasks (Re-review `/review`)**: Either add an `eyes` (`👀`) reaction directly on the triggering `/review` comment (`POST /repos/{owner}/{repo}/issues/comments/{comment_id}/reactions`), **or** `DELETE` your prior `👀` reaction on the PR and `POST` a fresh `👀` reaction so its `created_at` timestamp refreshes after your previous review.
   - **Issue tasks**: Switch label `status:todo` → `status:running` and add an `eyes` (`👀`) reaction on the Issue (no separate `ACK` comment needed unless reporting a blocker).
2. **ACK probing & retry**:
   - Probe via `python3 scripts/dispatch_worker.py --worker <w> --dispatch-repo <owner/repo> --pr <N> --check-ack` (or pass `--repo <target_owner/target_repo>` / `--since <ISO>` / `--task-id <id>`; exit `0` = ACKed, `2` = not ACKed).
   - In `WagtailBrain`, use read-only `worker_check_ack` with `task_id` and `since_iso` (recognizes fresh PR `👀` created after prior reviews, `👀` on the `/review` trigger comment, or completed `<!-- wagtail-task:<task_id> -->` review).
   - If unacknowledged after 3–5 minutes, re-ring once with `--no-issue-update` and the same `--task-id`.
3. **High-Signal PR Review Contract ("Wide In, Narrow Out")**:
   - **Always use `event: "COMMENT"`** when submitting GitHub PR reviews (never `REQUEST_CHANGES` or `APPROVE` — merge authority belongs solely to the human owner). Put `<!-- wagtail-task:<task_id> -->` and the verdict on line 1 (`🟢 Verdict: Ready (0 P0/P1)` or `🔴 Verdict: Action Needed (<N> P0/P1)`).
   - **Internal rigor**: Run all runnable unit/integration tests and write `unittest.mock` / in-memory reproducer probes across all 5 dimensions (state/retry/races, auth/isolation boundaries, cross-file callers, config/compat, tests). Every P0/P1 must cite a local reproducer probe or concrete single-owner trigger trace.
   - **External signal cap**: Attach **only verified P0/P1 defects** as native line-level inline review comments (`<= 4` inline comments per review). **Never** post inline comments for P2 / Nit items (fold at most 3 single-line P2 notes into `<details>` in the `<= 12`-line top-level review summary, or omit). Never inflate P2s into P1s when a review finds 0 blockers.
   - **Incremental re-review lock & `Known trade-offs`**: On `/review` re-reviews, verify prior P0/P1 fixes and audit **only** incremental commits pushed since your last review; never re-flag or escalate items explicitly listed under `Known trade-offs` in the PR description or deferred to linked Issues.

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

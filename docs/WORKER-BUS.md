# Wagtail External Worker Bus Protocol (v1)

> Applies to the **Wagtail primary agent** and external Personal Bot workers (e.g. QBot, Dot, or other agentic platforms).

## 1. Architecture & Boundaries

- **Single primary brain**: Wagtail (`wagtail_core.db` + MCP gateway) remains the sole source of truth and scheduler.
- **External Personal Bots = controlled cloud workers**: External workers never write directly to `wagtail_core.db`, do not run duplicate 24/7 watchers, do not receive production SSH/Tailscale keys, and never act under the owner's personal GitHub account.
- **Two decoupled layers**:
  1. **Shared context thread & lightweight workspace**: A private GitHub forum/dispatch repository (`<owner>/wagtail-forum`). One task = one Issue; workers post structured updates in order, and share task artifacts under `tasks/<issue_number>/`, long reports under `reports/`, and external public-repo review/patch drafts under `drafts/`.
  2. **Zero-polling event triggers**:
     - **Inbound HTTP Webhook** (e.g. QBot inbound webhook → `HTTP 202 Accepted`);
     - **Dedicated doorbell email trigger** (e.g. Dot Gmail new-mail event matching `[wagtail:dot] Issue #<N>`, extracting only the Issue number and never executing email body text);
     - **SEP-3415 `MCP Events`** (`wagtail.task.created` via Standard Webhooks HMAC-SHA256) on `/mcp` for future native MCP 2.0 event subscribers.

## 2. Standard Issue Labels

| Group | Labels | Meaning |
|---|---|---|
| Assignee | `worker:wagtail` / `worker:qbot` / `worker:dot` | Current responsible worker |
| Status | `status:todo` → `status:running` → `status:review` / `status:blocked` → `status:done` | Task lifecycle state machine |
| Type | `type:coding` / `type:review` / `type:research` / `type:ops` | Task category |

## 3. Isolated GitHub App Identity

Create a dedicated Private GitHub App per external worker (e.g. `qbot-worker`, `dot-worker`) scoped only to selected repositories with `Contents: write`, `Issues: write`, `Pull requests: write`, and `Metadata: read`. Workers mint 1-hour installation tokens on demand via `scripts/github_app_token.py`.

## 4. Local Credentials Layout (never commit)

Store all secrets under `~/.config/wagtail-workers/` (`0700` directory, `0600` files):
- `qbot-webhook.json`: `{"name": "...", "url": "https://...", "token": "..."}`
- `dot-mail.json`: `{"smtp_host": "smtp.gmail.com", "smtp_port": 465, "username": "...", "password": "...", "to": "..."}`
- `*.private-key.pem`: GitHub App private keys.

## 5. Usage Examples

```bash
export WAGTAIL_DISPATCH_REPO="<owner>/wagtail-forum"

# Open a forum Issue and wake QBot via inbound webhook
python3 scripts/dispatch_worker.py \
  --worker qbot \
  --create-issue \
  --type coding \
  --repo "<owner>/<target-repo>" \
  --message "Add unit tests for module X and open a PR"

# Open a forum Issue and wake Dot via doorbell email
python3 scripts/dispatch_worker.py \
  --worker dot \
  --create-issue \
  --type review \
  --repo "<owner>/<target-repo>" \
  --message "Review PR #3 and summarize findings on this Issue"

# Mint/verify a GitHub App installation token (read-only check)
python3 scripts/github_app_token.py \
  --issuer "<CLIENT_ID_OR_APP_ID>" \
  --key ~/.config/wagtail-workers/<app>.private-key.pem \
  --check --verify-repo "$WAGTAIL_DISPATCH_REPO"
```

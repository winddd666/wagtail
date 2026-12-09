# Wagtail Repository Agent Guidelines

> Applies to coding agents and automated reviewers working in this repository.

## 1. Core Engineering Rules

- **Zero third-party Python dependencies**: Core modules under `wagtail/` and `scripts/` must stay pure Python 3.11+ standard library.
- **Branch & PR workflow**: Never push directly to `main` (protected by Branch Ruleset). Always work on a feature/fix branch and open a Pull Request.
- **Public-repo hygiene**: Never hardcode or commit personal emails, private domains, server hostnames/IPs, API keys, webhook tokens, `.pem` files, or local SQLite state files.
- **Verification before push**: Run relevant unit/integration tests before pushing:
  ```bash
  python3 -m unittest wagtail.test_watcher wagtail.test_worker_tools wagtail.test_telegram_bot wagtail.test_mcp_events wagtail.test_brain -v
  ```

## 2. External Worker PR Blind-Review Protocol (`auto_dispatch` & `/review`)

When the Wagtail Watcher `github_prs` rule has `auto_dispatch` enabled for this repository, external blind-review workers (`qbot`, `dot`) are triggered automatically by the Watcher service rather than manual scripts:

1. **Round 1 (automatic)**:
   - Opening a **non-draft PR** (`pr_open`) or marking a Draft PR **Ready for review** (`pr_ready`) automatically dispatches both `qbot` and `dot`.
   - Do **not** manually invoke `scripts/dispatch_worker.py` in parallel when `auto_dispatch` is active.
2. **Intermediate pushes (silent)**:
   - Draft PRs (`pr_open_draft`) and ordinary `git push` updates (`pr_update`) do **not** trigger reviews. Push incremental fixes freely.
3. **Subsequent re-reviews (explicit `/review` command)**:
   - After addressing a review round or completing a new milestone feature on an existing PR **and passing local tests**, explicitly request a re-review by posting a PR comment whose first line starts with:
     - `/review` — dispatch all configured workers (`qbot` + `dot`)
     - `/review qbot` — dispatch QBot only
     - `/review dot` — dispatch Dot only
   - Example via GitHub CLI:
     ```bash
     gh pr comment <PR_NUMBER> --body "/review"
     ```
   - **Authorization & budget**: Only comments authored by `command_authors` (defaults to the repository owner) trigger dispatch. Auto-dispatch enforces persistent deduplication and a daily cap (`max_daily`, default `4`), so batch fixes and avoid calling `/review` for trivial typo edits.
   - **Loop protection**: Review submissions (`pr_review`) and ordinary comments (`pr_comment`) never trigger `auto_dispatch`.

## 3. High-Signal PR Review Contract (Worker Bus v4 — applies to `qbot`, `dot` & all AI reviewers)

1. **Zero `ACK` comment spam**:
   - **Never** post top-level `ACK <!-- ... -->` comments on Pull Requests.
   - Within 5–15 seconds of waking up, send a silent `👀` (`eyes`) reaction ACK:
     - **First-round review**: add `👀` on the PR (`POST /repos/{owner}/{repo}/issues/{pr}/reactions`).
     - **Re-review (`/review`)**: either add `👀` directly on the triggering `/review` comment (`POST /repos/{owner}/{repo}/issues/comments/{comment_id}/reactions`), **or** `DELETE` your prior `👀` reaction on the PR and `POST` a fresh `👀` reaction so `created_at` updates.
2. **Always submit PR reviews with `event: "COMMENT"` (never `REQUEST_CHANGES` or `APPROVE`)**:
   - Do **not** lock the GitHub merge button with `REQUEST_CHANGES`. Put the structured verdict on line 1 of the review body alongside `<!-- wagtail-task:<task_id> -->`:
     - `🟢 Verdict: Ready (0 P0/P1)` — when no blocking defects exist;
     - `🔴 Verdict: Action Needed (<N> P0/P1)` — when verified P0/P1 defects exist.
3. **Exhaustive internal verification, strict external filtering ("Wide In, Narrow Out")**:
   - **Internal phase (full rigor preserved)**: Clone/fetch PR HEAD, run all runnable tests (`python3 -m unittest ...`), and when local sockets/binaries are restricted in your sandbox, write `unittest.mock` / in-memory reproducer probes across all 5 dimensions (state/retry/races, security/auth/env boundaries, cross-file callers, config/backwards-compat, tests/docs). **Never report a P0/P1 without a local reproducer probe or concrete single-owner trigger trace.**
   - **External output phase (anti-noise)**:
     - **Inline review comments (`comments[]`) are strictly reserved for verified P0/P1 defects**, capped at **at most 4 inline comments per review**.
     - **Never post inline comments for P2 / Nit / style suggestions.** At most 3 worthwhile P2 notes may appear as single-line bullets inside a collapsed `<details><summary>Non-blocking notes (P2)</summary>...</details>` block in the review body (`<= 12` lines total); drop minor nitpicks entirely.
     - When 0 P0/P1 issues are found, post a short 3–5 line `COMMENT` review reporting verified/skipped test counts and `🟢 Verdict: Ready (0 P0/P1)` — **never inflate P2 edge cases into P1 to avoid an empty review**.
4. **Re-Review Scope Lock & Respecting `Known trade-offs`**:
   - **Round 1 (`pr_open` / `pr_ready`, no prior review by you on this PR)**: Audit the full PR diff against `base`.
   - **Re-reviews (`/review`, prior review by you exists on this PR)**: **Incremental mode ONLY** — (a) verify with tests/probes whether your prior P0/P1 findings are fixed, and (b) check **only** the new commits pushed since your last review for regressions. Do **not** re-audit untouched code or escalate prior P2s into P1s.
   - **Explicit trade-offs**: Anything documented under `Known trade-offs` in the PR description or explicitly deferred to a linked GitHub Issue (e.g. `#5`, `#7`, `#8`) is out of scope for blocking findings — do not re-flag or escalate it.

## 4. Related Documentation

- [docs/WORKER-BUS.md](docs/WORKER-BUS.md): External worker protocol (v4), silent `👀` ACK rules, high-signal review contract, and `auto_dispatch` config schema.
- [docs/ROADMAP.md](docs/ROADMAP.md): Phase 2 feature roadmap.
- [docs/multi-machine-protocol.md](docs/multi-machine-protocol.md): Hub ↔ Worker control-plane protocol.

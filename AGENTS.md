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

## 3. Related Documentation

- [docs/WORKER-BUS.md](docs/WORKER-BUS.md): External worker protocol (v3), ACK/idempotency rules, and `auto_dispatch` config schema.
- [docs/ROADMAP.md](docs/ROADMAP.md): Phase 2 feature roadmap.
- [docs/multi-machine-protocol.md](docs/multi-machine-protocol.md): Hub ↔ Worker control-plane protocol.

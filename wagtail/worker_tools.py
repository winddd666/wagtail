"""External Personal-Bot Worker tools for WagtailBrain (QBot Webhook + Dot Resend/SMTP).

Design invariants:
- Pure stdlib (no `gh` CLI dependency on servers).
- Dispatching a worker (`propose_worker_dispatch`) ALWAYS goes through the Brain's
  HITL approval gate (`✅ 批准 / ❌ 拒绝`) so a resident model cannot unilaterally
  spend external worker credits or trigger writes.
- Read-only inspection (`worker_list`, `worker_check_ack`) uses GitHub REST API
  directly (works anonymously for public repos; uses optional token file or
  GitHub App credentials for private repos).
- Never prints or returns API keys, SMTP passwords, or webhook tokens.
"""

from __future__ import annotations

import datetime as dt
from email.message import EmailMessage
import json
import os
from pathlib import Path
import re
import smtplib
import ssl
from typing import Any
import urllib.error
import urllib.request
import uuid

from tool_registry import Parameter, Tool

VALID_WORKERS = ("qbot", "dot")

DEFAULT_CONSTRAINTS = [
    "Only operate on the repositories explicitly specified in data.dispatch_repo and data.target_repo.",
    "Never push directly to main/master; create a qbot/<task_id> (or worker/<task_id>) branch and open a PR for code changes.",
    "Never print or commit private keys (.pem) or full GitHub/Webhook tokens.",
    "Silent ACK protocol (v4 — ZERO ACK comments on PRs): within 5-15s of waking up, never post top-level 'ACK' comments on PRs. Instead, add an 'eyes' reaction on the PR (for re-reviews: add 'eyes' on the triggering /review comment data.trigger_comment_id, OR DELETE your old 'eyes' on the PR and POST a fresh 'eyes' so created_at refreshes; for Issues: set status:running + 'eyes' reaction).",
    "Internal verification rigor ('Wide In'): clone/fetch PR HEAD locally, run all runnable tests (use unittest.mock / in-memory handlers when local sockets/binaries are restricted), and audit all 5 dimensions internally (state/retry/races, security/auth/env boundaries, cross-file callers, config/backwards-compat, tests). Every P0/P1 claim MUST be backed by a local reproducer probe or concrete single-owner execution trace.",
    "High-signal output & non-blocking review ('Narrow Out', v4): ALWAYS submit GitHub PR reviews with event='COMMENT' (NEVER use REQUEST_CHANGES or APPROVE). Line 1 of the review body must state '🟢 Verdict: Ready (0 P0/P1)' or '🔴 Verdict: Action Needed (<N> P0/P1)' plus <!-- wagtail-task:<task_id> --> (keep top-level body <=12 lines). Attach ONLY verified P0/P1 defects as inline comments (max 4 inline comments per review); NEVER post inline comments for P2/Nit items (at most 3 single-line P2 bullets inside a collapsed <details> block, or omit; never inflate P2s into P1s).",
    "Incremental re-review lock & Known trade-offs (v4): when data.review_round=='incremental' or you already reviewed this PR earlier, ONLY verify whether your prior P0/P1s are fixed and check the new commits since your last review for regressions (do not re-audit untouched code). Respect 'Known trade-offs' in the PR description and items tracked in linked Issues — never re-flag or escalate them as P0/P1.",
    "For Issue tasks (data.issue_number is set): read all existing comments first, set status:running, post structured results back to the Issue, then set status:review (or status:blocked).",
    "Minimize token usage: prefer shell/python filtering over reading large files raw, and avoid opening a browser unless strictly required.",
    "If blocked or uncertain, report the blocker on the Issue/PR and stop instead of retrying blindly.",
]

BOT_LOGINS = {
    "qbot": {"qbot-worker", "qbot-worker[bot]"},
    "dot": {"dot-workerr", "dot-workerr[bot]"},
}

_TASK_ID_TS_RE = re.compile(r"^(\d{4})(\d{2})(\d{2})-(\d{2})(\d{2})(\d{2})(?:[-_]|$)")


def _infer_since_from_task_id(task_id: str | None) -> str | None:
    """Derive a UTC ISO-8601 floor from standard 'YYYYMMDD-HHMMSS-<hex>' task IDs."""
    if not task_id:
        return None
    m = _TASK_ID_TS_RE.match(task_id.strip())
    if not m:
        return None
    y, mo, d, hh, mm, ss = m.groups()
    return f"{y}-{mo}-{d}T{hh}:{mm}:{ss}Z"


class ExternalWorkerTools:
    """Provides safe external worker discovery, ACK probing, and HITL-gated dispatch."""

    def __init__(
        self,
        state_dir: str | Path,
        *,
        config_dirs: list[Path] | None = None,
        github_token_file: str | Path | None = None,
        http_request=None,
    ):
        self.state_dir = Path(state_dir)
        self.config_dirs = config_dirs or [
            self.state_dir / "workers",
            Path("~/.config/wagtail-workers").expanduser(),
            Path("~/.config/jarvis-workers").expanduser(),
        ]
        self.github_token_file = (
            Path(github_token_file)
            if github_token_file
            else (
                Path(os.environ["WAGTAIL_GITHUB_TOKEN_FILE"])
                if os.environ.get("WAGTAIL_GITHUB_TOKEN_FILE")
                else (self.state_dir / "workers" / "github.token")
            )
        )
        self._http_request = http_request
        self.pending_approvals: list[dict[str, Any]] = []

    def _find_config_file(self, worker: str) -> Path | None:
        names = ["dot-mail.json", "dot-webhook.json"] if worker == "dot" else [f"{worker}-webhook.json"]
        for d in self.config_dirs:
            for nm in names:
                p = d / nm
                if p.is_file():
                    return p
        return None

    def _load_worker_cfg(self, worker: str) -> dict[str, str] | None:
        p = self._find_config_file(worker)
        if p is None:
            return None
        cfg = json.loads(p.read_text(encoding="utf-8"))
        out = {str(k): str(v) for k, v in cfg.items()}
        if worker == "qbot":
            if not out.get("url") or not out.get("token"):
                return None
            out["mode"] = "webhook"
        elif worker == "dot":
            provider = out.get("provider", "").lower()
            has_resend = bool(out.get("api_key", "").strip() and out.get("from", "").strip() and out.get("to", "").strip())
            has_smtp = bool(
                out.get("smtp_host", "").strip()
                and out.get("username", "").strip()
                and out.get("password", "").strip()
                and out.get("to", "").strip()
            )
            if provider == "resend":
                if not has_resend:
                    return None
                out["mode"] = "resend"
            elif has_resend and not out.get("smtp_host"):
                out["mode"] = "resend"
            elif has_smtp:
                out["mode"] = "smtp"
            else:
                return None
        return out

    def _load_github_token(self) -> str | None:
        env_tok = (os.environ.get("WAGTAIL_GITHUB_TOKEN") or os.environ.get("GITHUB_TOKEN") or "").strip()
        if env_tok:
            return env_tok
        if self.github_token_file and self.github_token_file.is_file():
            tok = self.github_token_file.read_text(encoding="utf-8").strip()
            return tok or None
        return None

    def _github_get_json(self, path: str, timeout: int = 15) -> Any:
        url = f"https://api.github.com{path}"
        headers = {
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "wagtail-worker-tools/1.0",
        }
        tok = self._load_github_token()
        if tok:
            headers["Authorization"] = f"Bearer {tok}"
        if self._http_request is not None:
            status, body = self._http_request("GET", url, headers, None, timeout)
            if not (200 <= status < 300):
                raise RuntimeError(f"GitHub API {path} HTTP {status}: {body[:200]}")
            return json.loads(body)
        req = urllib.request.Request(url, headers=headers, method="GET")
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8", errors="replace"))
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace")[:200]
            raise RuntimeError(f"GitHub API {path} HTTP {exc.code}: {detail}") from None

    def _http_post_json(self, url: str, headers: dict[str, str], payload: dict[str, Any], timeout: int = 20) -> dict[str, Any]:
        body_bytes = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        if self._http_request is not None:
            status, body = self._http_request("POST", url, headers, body_bytes, timeout)
            return {"ok": 200 <= status < 300, "status": status, "body": body}
        req = urllib.request.Request(url, data=body_bytes, headers=headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return {
                    "ok": 200 <= resp.status < 300,
                    "status": int(resp.status),
                    "body": resp.read().decode("utf-8", errors="replace"),
                }
        except urllib.error.HTTPError as exc:
            return {
                "ok": False,
                "status": int(exc.code),
                "body": exc.read().decode("utf-8", errors="replace"),
            }
        except Exception as exc:
            return {"ok": False, "status": 0, "body": str(exc)}

    def list_workers_status(self) -> str:
        items = []
        for w in VALID_WORKERS:
            cfg = self._load_worker_cfg(w)
            items.append({
                "worker": w,
                "configured": cfg is not None,
                "transport": cfg.get("mode") if cfg else None,
            })
        return json.dumps({
            "ok": True,
            "workers": items,
            "github_token_configured": self._load_github_token() is not None,
        }, ensure_ascii=False)

    def check_ack(
        self,
        worker: str,
        dispatch_repo: str,
        pr_number: int | None = None,
        issue_number: int | None = None,
        task_id: str | None = None,
        since_iso: str | None = None,
        target_repo: str | None = None,
        trigger_comment_id: int | None = None,
    ) -> str:
        w = (worker or "").strip().lower()
        if w not in VALID_WORKERS:
            return f"错误：不支持的 worker {worker!r}（仅支持 qbot / dot）。"
        repo = (dispatch_repo or "").strip()
        if "/" not in repo:
            return "错误：dispatch_repo 格式必须为 owner/repo。"
        query_repo = (target_repo or "").strip() or repo
        if pr_number is not None and "/" not in query_repo:
            return "错误：target_repo 格式必须为 owner/repo。"
        if pr_number is None:
            query_repo = repo
        num = pr_number if pr_number is not None else issue_number
        if num is None or int(num) <= 0:
            return "错误：必须提供 pr_number 或 issue_number。"
        num = int(num)
        tid = (task_id or "").strip() or None
        explicit_since = (since_iso or "").strip() or None
        eff_since = explicit_since or _infer_since_from_task_id(tid)
        logins = BOT_LOGINS.get(w, {w})
        signals: list[str] = []
        hints: list[str] = []
        try:
            reactions = self._github_get_json(f"/repos/{query_repo}/issues/{num}/reactions?per_page=100")
            bot_eyes = [
                item for item in (reactions if isinstance(reactions, list) else [])
                if ((item.get("user") or {}).get("login") or "") in logins and item.get("content") == "eyes"
            ]

            has_prior_bot_review = False
            latest_bot_review_ts = ""
            candidate_cmd_ids: list[int] = []
            if trigger_comment_id is not None and int(trigger_comment_id) > 0:
                candidate_cmd_ids.append(int(trigger_comment_id))
            if pr_number is not None:
                reviews = self._github_get_json(f"/repos/{query_repo}/pulls/{num}/reviews?per_page=100")
                for rev in reviews if isinstance(reviews, list) else []:
                    login = ((rev.get("user") or {}).get("login") or "")
                    if login in logins:
                        has_prior_bot_review = True
                        submitted = str(rev.get("submitted_at") or "")
                        if submitted > latest_bot_review_ts:
                            latest_bot_review_ts = submitted
                        body = str(rev.get("body") or "")
                        if tid and tid not in body:
                            continue
                        if eff_since and submitted and submitted < eff_since:
                            continue
                        signals.append(f"pr_review:{rev.get('state', 'COMMENTED')}({login})")
                comments = self._github_get_json(f"/repos/{query_repo}/issues/{num}/comments?per_page=100")
                for c in comments if isinstance(comments, list) else []:
                    login = ((c.get("user") or {}).get("login") or "")
                    created = str(c.get("created_at") or "")
                    body = str(c.get("body") or "")
                    first_line = body.strip().splitlines()[0].strip().lower() if body.strip() else ""
                    if first_line == "/review" or first_line.startswith("/review "):
                        req_tokens = [tok.strip().lower() for tok in first_line.split()[1:] if tok.strip()]
                        targets_worker = (not req_tokens) or (w in req_tokens)
                        if targets_worker:
                            if (not eff_since or not created or created >= eff_since) and (
                                not latest_bot_review_ts or not created or created > latest_bot_review_ts
                            ):
                                cid_val = c.get("id")
                                if isinstance(cid_val, int) and cid_val not in candidate_cmd_ids:
                                    candidate_cmd_ids.append(cid_val)
                    if login in logins:
                        if tid and tid not in body:
                            continue
                        if eff_since and created and created < eff_since:
                            continue
                        signals.append(f"pr_comment({login})")
            else:
                issue = self._github_get_json(f"/repos/{query_repo}/issues/{num}")
                labels = {lb.get("name", "") for lb in (issue.get("labels") or []) if isinstance(lb, dict)}
                if not tid and not eff_since:
                    for st in ("status:running", "status:review", "status:done", "status:blocked"):
                        if st in labels:
                            signals.append(f"label:{st}")
                comments = self._github_get_json(f"/repos/{query_repo}/issues/{num}/comments?per_page=100")
                for c in comments if isinstance(comments, list) else []:
                    login = ((c.get("user") or {}).get("login") or "")
                    if login in logins:
                        created = str(c.get("created_at") or "")
                        body = str(c.get("body") or "")
                        if tid and tid not in body:
                            continue
                        if eff_since and created and created < eff_since:
                            continue
                        signals.append(f"issue_comment({login})")

            for item in bot_eyes:
                login = ((item.get("user") or {}).get("login") or "")
                created = str(item.get("created_at") or "")
                if eff_since:
                    if created >= eff_since:
                        signals.append(f"reaction:eyes({login}@{created})")
                    else:
                        hints.append(f"prior_reaction:eyes({login}@{created})")
                elif tid is not None:
                    # Without a verifiable round timestamp floor, only first-round (no prior review) can accept untimestamped PR eyes
                    if not has_prior_bot_review:
                        signals.append(f"reaction:eyes({login}@{created})")
                    else:
                        hints.append(f"prior_reaction:eyes({login}@{created})")
                else:
                    signals.append(f"reaction:eyes({login})")

            # v4 silent re-review ACK: check eyes reaction on matching /review trigger comment(s), newest first
            if pr_number is not None and not signals and candidate_cmd_ids:
                for cmd_id in reversed(candidate_cmd_ids[-3:]):
                    cmd_reactions = self._github_get_json(
                        f"/repos/{query_repo}/issues/comments/{cmd_id}/reactions?per_page=50"
                    )
                    for item in cmd_reactions if isinstance(cmd_reactions, list) else []:
                        login = ((item.get("user") or {}).get("login") or "")
                        if login in logins and item.get("content") == "eyes":
                            created = str(item.get("created_at") or "")
                            if eff_since and created and created < eff_since:
                                hints.append(f"prior_comment_reaction:eyes({login}#c{cmd_id}@{created})")
                                continue
                            signals.append(f"comment_reaction:eyes({login}#c{cmd_id})")
                    if signals:
                        break
        except Exception as exc:
            return f"错误：检查 ACK 失败：{exc}"

        return json.dumps({
            "ok": True,
            "acked": bool(signals),
            "worker": w,
            "repo": repo,
            "target": f"PR #{num}" if pr_number is not None else f"Issue #{num}",
            "task_id": tid,
            "since_iso": eff_since,
            "signals": signals,
            "hints": hints,
        }, ensure_ascii=False)

    def propose_dispatch(
        self,
        worker: str,
        dispatch_repo: str,
        message: str,
        reason: str,
        pr_number: int | None = None,
        issue_number: int | None = None,
        target_repo: str | None = None,
        task_type: str = "review",
    ) -> str:
        w = (worker or "").strip().lower()
        if w not in VALID_WORKERS:
            return f"错误：不支持的 worker {worker!r}（仅支持 qbot / dot）。"
        cfg = self._load_worker_cfg(w)
        if cfg is None:
            return f"错误：当前机器尚未配置 {w} 的派单凭据（{self.state_dir / 'workers'}）。"
        repo = (dispatch_repo or "").strip()
        if "/" not in repo:
            return "错误：dispatch_repo 格式必须为 owner/repo。"
        trepo = (target_repo or "").strip() or repo
        if "/" not in trepo:
            return "错误：target_repo 格式必须为 owner/repo。"
        if pr_number is None and issue_number is None:
            return "错误：必须指定 pr_number（原地 PR Review）或 issue_number（已有 Issue 编号）。"
        if pr_number is not None and issue_number is not None:
            return "错误：pr_number 与 issue_number 只能二选一。"
        msg = (message or "").strip()
        if not msg:
            return "错误：message 不能为空。"

        task_id = f"{dt.datetime.now(dt.timezone.utc).strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:6]}"
        aid = f"wdisp-{uuid.uuid4().hex[:12]}"
        target_label = f"{trepo} PR #{int(pr_number)}" if pr_number is not None else f"{repo} Issue #{int(issue_number)}"
        params: dict[str, Any] = {
            "worker": w,
            "dispatch_repo": repo,
            "target_repo": trepo,
            "pr_number": int(pr_number) if pr_number is not None else None,
            "issue_number": int(issue_number) if issue_number is not None else None,
            "task_type": (task_type or "review").strip(),
            "task_id": task_id,
            "dispatched_at_iso": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "message": msg,
        }
        approval = {
            "approval_id": aid,
            "kind": "worker_dispatch",
            "worker_id": f"external:{w}",
            "action": "worker_dispatch",
            "params": params,
            "reason": (reason or "").strip() or f"派单给 {w} 处理 {target_label}",
        }
        self.pending_approvals.append(approval)
        return (
            f"已创建待确认外部派单申请（approval_id={aid}，尚未唤醒 {w}）：\n"
            f"- 目标 Worker: {w}（通道：{cfg['mode']}）\n"
            f"- 目标对象: {target_label}\n"
            f"- Task ID: {task_id}\n"
            f"- 理由: {approval['reason']}\n"
            "请立即停止继续调用变更类工具，并向用户清晰列出上述派单信息，等待用户点击批准或回复 ok。"
        )

    def execute_dispatch(self, params: dict[str, Any]) -> dict[str, Any]:
        w = str(params["worker"]).lower()
        cfg = self._load_worker_cfg(w)
        if cfg is None:
            return {"ok": False, "status": 0, "error": f"{w} credentials not configured"}

        repo = str(params["dispatch_repo"])
        trepo = str(params.get("target_repo") or repo)
        pr_num = params.get("pr_number")
        issue_num = params.get("issue_number")
        task_id = str(params.get("task_id") or f"{dt.datetime.now(dt.timezone.utc).strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:6]}")
        msg = str(params.get("message") or "")
        task_type = str(params.get("task_type") or "review")

        data: dict[str, Any] = {
            "source": "wagtail-brain",
            "worker": w,
            "task_id": task_id,
            "dispatched_at": dt.datetime.now(dt.timezone.utc).isoformat().replace("+00:00", "Z"),
            "dispatch_repo": repo,
            "target_repo": trepo,
            "repo": trepo,
            "task_type": task_type,
            "action": "review_pr" if pr_num is not None else "issue_handoff",
            "constraints": DEFAULT_CONSTRAINTS,
        }
        if pr_num is not None:
            data["pr_number"] = int(pr_num)
            data["pr_url"] = f"https://github.com/{trepo}/pull/{int(pr_num)}"
            data["review_mode"] = "native_pr"
            if params.get("review_round"):
                data["review_round"] = str(params["review_round"])
            if params.get("head_sha"):
                data["head_sha"] = str(params["head_sha"])
            if params.get("trigger_comment_id") is not None:
                data["trigger_comment_id"] = params["trigger_comment_id"]
        if issue_num is not None:
            data["issue_number"] = int(issue_num)
            data["issue_url"] = f"https://github.com/{repo}/issues/{int(issue_num)}"

        if w == "qbot":
            res = self._http_post_json(
                cfg["url"],
                {
                    "Authorization": f"Bearer {cfg['token']}",
                    "Content-Type": "application/json",
                    "User-Agent": "wagtail-worker-tools/1.0",
                },
                {"event": "wagtail.task", "message": msg, "data": data},
            )
            return {"worker": w, "task_id": task_id, "transport": "webhook", **res}

        # Dot doorbell: include [t:<task_id>] in subject so Dot distinguishes re-reviews without reading email body
        if pr_num is not None:
            subject = f"[wagtail:dot] PR #{int(pr_num)} ({trepo}) [t:{task_id}]"
            body_text = f"dispatch_repo: {repo}\ntarget_repo: {trepo}\npr_number: {int(pr_num)}\ntask_id: {task_id}\n"
        else:
            subject = f"[wagtail:dot] Issue #{int(issue_num)} ({repo}) [t:{task_id}]"
            body_text = f"dispatch_repo: {repo}\ntarget_repo: {trepo}\nissue_number: {int(issue_num)}\ntask_id: {task_id}\n"

        if cfg["mode"] == "resend":
            to_list = [addr.strip() for addr in cfg["to"].split(",") if addr.strip()]
            res = self._http_post_json(
                cfg.get("api_url", "https://api.resend.com/emails"),
                {
                    "Authorization": f"Bearer {cfg['api_key'].strip()}",
                    "Content-Type": "application/json",
                    "User-Agent": "wagtail-worker-tools/1.0",
                },
                {"from": cfg["from"], "to": to_list, "subject": subject, "text": body_text},
            )
            return {"worker": w, "task_id": task_id, "transport": "resend", "subject": subject, **res}

        # SMTP fallback
        email_msg = EmailMessage()
        email_msg["From"] = cfg["username"]
        email_msg["To"] = cfg["to"]
        email_msg["Subject"] = subject
        email_msg.set_content(body_text)
        port = int(cfg.get("smtp_port", "465"))
        pw = cfg["password"].replace(" ", "")
        try:
            if port == 465:
                with smtplib.SMTP_SSL(cfg["smtp_host"], port, timeout=20, context=ssl.create_default_context()) as srv:
                    srv.login(cfg["username"], pw)
                    srv.send_message(email_msg)
            else:
                with smtplib.SMTP(cfg["smtp_host"], port, timeout=20) as srv:
                    srv.starttls(context=ssl.create_default_context())
                    srv.login(cfg["username"], pw)
                    srv.send_message(email_msg)
            return {"worker": w, "task_id": task_id, "transport": "smtp", "subject": subject, "ok": True, "status": 250, "body": "250 OK"}
        except Exception as exc:
            return {"worker": w, "task_id": task_id, "transport": "smtp", "subject": subject, "ok": False, "status": 0, "body": str(exc)}

    def tools(self) -> list[Tool]:
        return [
            Tool(
                "worker_list",
                "List configured external cloud workers (qbot, dot) and their transport readiness (read-only).",
                {},
                self.list_workers_status,
                concurrency="shared",
            ),
            Tool(
                "worker_check_ack",
                "Check whether an external worker (qbot / dot) has ACKed or reviewed a GitHub PR or Issue (eyes reaction, review, comment, or status label).",
                {
                    "worker": Parameter("Target external worker: 'qbot' or 'dot'."),
                    "dispatch_repo": Parameter("GitHub repository in 'owner/repo' format, e.g. 'winddd666/wagtail'."),
                    "pr_number": Parameter("Pull Request number (for native PR review tasks).", kind="integer", required=False),
                    "issue_number": Parameter("Issue number (for Issue tasks).", kind="integer", required=False),
                    "task_id": Parameter("Optional task_id to verify round-specific ACK/review instead of stale prior signals.", required=False),
                    "since_iso": Parameter("Optional UTC ISO timestamp floor (e.g. '2026-12-07T04:00:00Z') to ignore older reactions/reviews.", required=False),
                    "target_repo": Parameter("Optional target code repo ('owner/repo') for cross-repo PR ACK checks.", required=False),
                    "trigger_comment_id": Parameter("Optional GitHub comment ID of the triggering /review comment to check silent eyes ACK directly.", kind="integer", required=False),
                },
                self.check_ack,
                concurrency="shared",
            ),
            Tool(
                "propose_worker_dispatch",
                "Propose waking an external worker (qbot / dot) to review a PR or work on an existing Issue. Requires explicit owner approval before actually sending the trigger.",
                {
                    "worker": Parameter("Target external worker: 'qbot' or 'dot'."),
                    "dispatch_repo": Parameter("GitHub repository holding the dispatch Issue or PR in 'owner/repo' format."),
                    "message": Parameter("Clear task instruction for the worker."),
                    "reason": Parameter("Short Chinese reason shown to the owner on the approval card."),
                    "pr_number": Parameter("Pull Request number for native in-place PR review.", kind="integer", required=False),
                    "issue_number": Parameter("Existing Issue number for Issue handoff.", kind="integer", required=False),
                    "target_repo": Parameter("Optional target code repo ('owner/repo') when different from dispatch_repo (e.g. forum Issue tracking code repo PR).", required=False),
                    "task_type": Parameter("Task type: review, coding, research, or ops (default review).", required=False),
                },
                self.propose_dispatch,
                concurrency="exclusive",
            ),
        ]

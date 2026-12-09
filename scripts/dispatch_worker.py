#!/usr/bin/env python3
"""Wagtail external personal-bot worker dispatcher (QBot inbound webhook, extensible to Dot).

Supports two complementary layers:
1. Shared context thread: GitHub private dispatch repo Issues (with standard worker/status/type labels).
2. Event trigger: Worker inbound webhook (zero-polling wakeup).

Webhook credentials are loaded from:
  ~/.config/wagtail-workers/<worker>-webhook.json
with fallback to:
  ~/.config/jarvis-workers/<worker>-webhook.json
"""

from __future__ import annotations

import argparse
import datetime as dt
from email.message import EmailMessage
import json
import os
import re
import smtplib
import ssl
import subprocess
import sys
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from typing import Any

CONFIG_DIRS = [
    Path("~/.config/wagtail-workers").expanduser(),
    Path("~/.config/jarvis-workers").expanduser(),
]

DEFAULT_DISPATCH_REPO = os.environ.get("WAGTAIL_DISPATCH_REPO", "").strip()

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

STATUS_LABELS = ["status:todo", "status:running", "status:blocked", "status:review", "status:done"]
WORKER_LABELS = ["worker:wagtail", "worker:qbot", "worker:dot"]


def load_worker_config(worker: str, config_path: Path | None = None) -> dict[str, str]:
    if config_path is not None:
        candidates = [config_path]
    elif worker == "dot":
        candidates = [
            *(d / "dot-mail.json" for d in CONFIG_DIRS),
            *(d / "dot-webhook.json" for d in CONFIG_DIRS),
        ]
    else:
        candidates = [d / f"{worker}-webhook.json" for d in CONFIG_DIRS]
    chosen = next((p for p in candidates if p is not None and p.exists()), None)
    if chosen is None:
        if worker == "dot":
            ssh_host = os.environ.get("WAGTAIL_MCP_SSH_HOST", "").strip()
            publish_url = os.environ.get("WAGTAIL_MCP_PUBLISH_URL", "http://127.0.0.1:18781/internal/events/publish")
            cfg_out = {"mode": "mcp_event", "publish_url": publish_url}
            if ssh_host:
                cfg_out["ssh_host"] = ssh_host
            return cfg_out
        searched = ", ".join(str(p) for p in candidates if p is not None)
        raise FileNotFoundError(
            f"Worker webhook config not found (checked: {searched}). "
            f"Create it (chmod 600) with JSON keys 'url' and 'token'."
        )
    cfg = json.loads(chosen.read_text(encoding="utf-8"))
    if worker == "qbot" and (not cfg.get("url") or not cfg.get("token")):
        raise ValueError(f"Invalid webhook config in {chosen}: 'url' and 'token' are required.")
    out = {str(k): str(v) for k, v in cfg.items()}
    if worker == "dot":
        provider = out.get("provider", "").lower()
        if provider == "resend" or (out.get("api_key") and out.get("from") and out.get("to") and not out.get("smtp_host")):
            missing = [k for k in ("api_key", "from", "to") if not out.get(k)]
            if missing:
                raise ValueError(f"Invalid Resend config in {chosen}: missing required keys {missing}.")
            out["mode"] = "resend"
        elif provider == "smtp" or out.get("smtp_host"):
            missing = [k for k in ("smtp_host", "username", "password", "to") if not out.get(k)]
            if missing:
                raise ValueError(f"Invalid SMTP config in {chosen}: missing required keys {missing}.")
            out["mode"] = "smtp"
    return out


def _run_gh(args: list[str]) -> str:
    proc = subprocess.run(["gh", *args], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, check=False)
    if proc.returncode != 0:
        raise RuntimeError(f"gh {' '.join(args)} failed: {proc.stderr.strip()}")
    return proc.stdout.strip()


def create_dispatch_issue(
    *,
    dispatch_repo: str,
    title: str,
    body: str,
    worker: str,
    task_type: str | None,
) -> tuple[int, str]:
    labels = [f"worker:{worker}", "status:todo"]
    if task_type:
        labels.append(f"type:{task_type}")
    cmd = ["issue", "create", "-R", dispatch_repo, "--title", title, "--body", body]
    for lb in labels:
        cmd.extend(["--label", lb])
    url = _run_gh(cmd)
    issue_num = int(url.rstrip("/").split("/")[-1])
    return issue_num, url


def update_dispatch_issue(
    *,
    dispatch_repo: str,
    issue_number: int,
    worker: str,
    task_type: str | None,
    comment: str | None,
) -> str:
    remove_labels = [lb for lb in STATUS_LABELS if lb != "status:todo"]
    remove_labels.extend(lb for lb in WORKER_LABELS if lb != f"worker:{worker}")
    cmd = ["issue", "edit", str(issue_number), "-R", dispatch_repo, "--add-label", f"worker:{worker}", "--add-label", "status:todo"]
    if task_type:
        cmd.extend(["--add-label", f"type:{task_type}"])
    for lb in remove_labels:
        cmd.extend(["--remove-label", lb])
    # Ignore missing-label warnings by falling back cleanly if needed.
    proc = subprocess.run(["gh", *cmd], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, check=False)
    if proc.returncode != 0:
        # Retry with only add-label in case some removed labels were not present.
        add_cmd = ["issue", "edit", str(issue_number), "-R", dispatch_repo, "--add-label", f"worker:{worker}", "--add-label", "status:todo"]
        if task_type:
            add_cmd.extend(["--add-label", f"type:{task_type}"])
        _run_gh(add_cmd)
    if comment:
        _run_gh(["issue", "comment", str(issue_number), "-R", dispatch_repo, "--body", comment])
    return f"https://github.com/{dispatch_repo}/issues/{issue_number}"


def build_payload(
    *,
    worker: str,
    event: str,
    message: str,
    dispatch_repo: str | None,
    target_repo: str | None,
    task_type: str | None,
    action: str | None,
    task_id: str | None,
    issue_number: int | None,
    issue_url: str | None,
    pr_number: int | None = None,
    pr_url: str | None = None,
    callback_url: str | None = None,
    extra_data: dict[str, Any] | None = None,
) -> dict[str, Any]:
    tid = task_id or f"{dt.datetime.now(dt.timezone.utc).strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:6]}"
    data: dict[str, Any] = {
        "source": "wagtail-dispatcher",
        "worker": worker,
        "task_id": tid,
        "dispatched_at": dt.datetime.now(dt.timezone.utc).isoformat().replace("+00:00", "Z"),
        "constraints": DEFAULT_CONSTRAINTS,
    }
    if dispatch_repo:
        data["dispatch_repo"] = dispatch_repo
    if target_repo:
        data["target_repo"] = target_repo
        # Keep legacy alias for compatibility with earlier routines.
        data["repo"] = target_repo
    elif dispatch_repo:
        data["repo"] = dispatch_repo
    if task_type:
        data["task_type"] = task_type
    if action:
        data["action"] = action
    if issue_number is not None:
        data["issue_number"] = issue_number
    if issue_url:
        data["issue_url"] = issue_url
    if pr_number is not None:
        data["pr_number"] = pr_number
        data["review_mode"] = "native_pr"
    if pr_url:
        data["pr_url"] = pr_url
    if callback_url:
        data["callback_url"] = callback_url
    if extra_data:
        data.update(extra_data)

    return {
        "event": event,
        "message": message,
        "data": data,
    }


def dispatch_qbot(cfg: dict[str, str], payload: dict[str, Any], timeout: int = 20) -> dict[str, Any]:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        cfg["url"],
        data=body,
        method="POST",
        headers={
            "Authorization": f"Bearer {cfg['token']}",
            "Content-Type": "application/json",
            "User-Agent": "wagtail-worker-dispatcher",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            return {
                "ok": 200 <= resp.status < 300,
                "status": resp.status,
                "body": raw,
            }
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        return {
            "ok": False,
            "status": exc.code,
            "body": detail,
        }


def _build_dot_doorbell_content(payload: dict[str, Any]) -> tuple[str, str]:
    """Build minimal anti-injection doorbell email subject and plain-text body."""
    pr_num = payload["data"].get("pr_number")
    issue_num = payload["data"].get("issue_number")
    task_id = payload["data"]["task_id"]
    dispatch_repo = payload["data"].get("dispatch_repo") or DEFAULT_DISPATCH_REPO
    target_repo = payload["data"].get("target_repo") or dispatch_repo
    if pr_num is not None:
        subject = f"[wagtail:dot] PR #{pr_num} ({target_repo}) [t:{task_id}]"
        body_lines = [
            f"dispatch_repo: {dispatch_repo}",
            f"target_repo: {target_repo}",
            f"pr_number: {pr_num}",
            f"task_id: {task_id}",
        ]
    elif issue_num is not None:
        suffix = f" ({dispatch_repo})" if dispatch_repo != DEFAULT_DISPATCH_REPO else ""
        subject = f"[wagtail:dot] Issue #{issue_num}{suffix} [t:{task_id}]"
        body_lines = [
            f"dispatch_repo: {dispatch_repo}",
            f"issue_number: {issue_num}",
            f"task_id: {task_id}",
        ]
    else:
        subject = f"[wagtail:dot] Task {task_id}"
        body_lines = [
            f"dispatch_repo: {dispatch_repo}",
            f"task_id: {task_id}",
        ]
    return subject, "\n".join(body_lines) + "\n"


def dispatch_dot_resend(cfg: dict[str, str], payload: dict[str, Any], timeout: int = 20) -> dict[str, Any]:
    """Send a minimal doorbell email via Resend HTTPS API (send-only API key, no mailbox credentials)."""
    subject, text_body = _build_dot_doorbell_content(payload)
    api_url = cfg.get("api_url", "https://api.resend.com/emails")
    to_list = [addr.strip() for addr in cfg["to"].split(",") if addr.strip()]
    req_body = json.dumps(
        {
            "from": cfg["from"],
            "to": to_list,
            "subject": subject,
            "text": text_body,
        },
        ensure_ascii=False,
    ).encode("utf-8")
    req = urllib.request.Request(
        api_url,
        data=req_body,
        method="POST",
        headers={
            "Authorization": f"Bearer {cfg['api_key'].strip()}",
            "Content-Type": "application/json",
            "User-Agent": "wagtail-worker-dispatcher",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            return {
                "ok": 200 <= resp.status < 300,
                "status": resp.status,
                "body": raw,
            }
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        return {"ok": False, "status": exc.code, "body": detail}
    except Exception as exc:
        return {"ok": False, "status": 0, "body": str(exc)}


def dispatch_dot_smtp(cfg: dict[str, str], payload: dict[str, Any], timeout: int = 20) -> dict[str, Any]:
    """Send a minimal doorbell email with subject '[wagtail:dot] Issue #<N>' to wake Dot."""
    subject, text_body = _build_dot_doorbell_content(payload)
    msg = EmailMessage()
    msg["From"] = cfg["username"]
    msg["To"] = cfg["to"]
    msg["Subject"] = subject
    msg.set_content(text_body)

    host = cfg["smtp_host"]
    port = int(cfg.get("smtp_port", "465"))
    password = cfg["password"].replace(" ", "")
    try:
        if port == 465:
            with smtplib.SMTP_SSL(host, port, timeout=timeout, context=ssl.create_default_context()) as srv:
                srv.login(cfg["username"], password)
                srv.send_message(msg)
        else:
            with smtplib.SMTP(host, port, timeout=timeout) as srv:
                srv.starttls(context=ssl.create_default_context())
                srv.login(cfg["username"], password)
                srv.send_message(msg)
        return {
            "ok": True,
            "status": 250,
            "body": json.dumps({"transport": "smtp", "to": cfg["to"], "subject": subject}, ensure_ascii=False),
        }
    except Exception as exc:
        return {"ok": False, "status": 0, "body": str(exc)}


_TASK_ID_TS_RE = re.compile(r"^(\d{4})(\d{2})(\d{2})-(\d{2})(\d{2})(\d{2})(?:[-_]|$)")


def _infer_since_from_task_id(task_id: str | None) -> str | None:
    if not task_id:
        return None
    m = _TASK_ID_TS_RE.match(task_id.strip())
    if not m:
        return None
    y, mo, d, hh, mm, ss = m.groups()
    return f"{y}-{mo}-{d}T{hh}:{mm}:{ss}Z"


def check_worker_ack(
    *,
    dispatch_repo: str,
    worker: str,
    issue_number: int | None = None,
    pr_number: int | None = None,
    task_id: str | None = None,
    since_iso: str | None = None,
) -> dict[str, Any]:
    """Check whether a worker has ACKed an Issue or PR (round-scoped eyes reaction, status label, or review/comment)."""
    num = pr_number if pr_number is not None else issue_number
    if num is None:
        raise ValueError("Either issue_number or pr_number is required for --check-ack.")
    w = worker.strip().lower()
    bot_logins = {
        "qbot": {"qbot-worker", "qbot-worker[bot]"},
        "dot": {"dot-workerr", "dot-workerr[bot]"},
    }.get(w, {w})

    tid = (task_id or "").strip() or None
    eff_since = (since_iso or "").strip() or _infer_since_from_task_id(tid)
    signals: list[str] = []
    hints: list[str] = []

    raw_react = _run_gh(["api", f"repos/{dispatch_repo}/issues/{num}/reactions?per_page=100"])
    bot_eyes = [
        item for item in json.loads(raw_react)
        if (item.get("user") or {}).get("login", "") in bot_logins and item.get("content") == "eyes"
    ]

    has_prior_bot_review = False
    latest_bot_review_ts = ""
    candidate_cmd_ids: list[int] = []
    if pr_number is not None:
        revs = json.loads(_run_gh(["api", f"repos/{dispatch_repo}/pulls/{num}/reviews?per_page=100"]))
        for rev in revs if isinstance(revs, list) else []:
            login = (rev.get("user") or {}).get("login", "")
            if login in bot_logins:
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
        coms = json.loads(_run_gh(["api", f"repos/{dispatch_repo}/issues/{num}/comments?per_page=100"]))
        for c in coms if isinstance(coms, list) else []:
            login = (c.get("user") or {}).get("login", "")
            created = str(c.get("created_at") or "")
            body = str(c.get("body") or "")
            first_line = body.strip().splitlines()[0].strip().lower() if body.strip() else ""
            if first_line == "/review" or first_line.startswith("/review "):
                req_tokens = [tok.strip().lower() for tok in first_line.split()[1:] if tok.strip()]
                if (not req_tokens) or (w in req_tokens):
                    if (not eff_since or not created or created >= eff_since) and (
                        not latest_bot_review_ts or not created or created > latest_bot_review_ts
                    ):
                        cid_val = c.get("id")
                        if isinstance(cid_val, int):
                            candidate_cmd_ids.append(cid_val)
            if login in bot_logins:
                if tid and tid not in body:
                    continue
                if eff_since and created and created < eff_since:
                    continue
                signals.append(f"pr_comment({login})")
    else:
        raw_issue = _run_gh(["issue", "view", str(issue_number), "-R", dispatch_repo, "--json", "labels,comments"])
        issue_data = json.loads(raw_issue)
        label_names = {lb.get("name", "") for lb in issue_data.get("labels", [])}
        if not tid and not eff_since:
            for st in ("status:running", "status:review", "status:done", "status:blocked"):
                if st in label_names:
                    signals.append(f"label:{st}")
        coms = json.loads(_run_gh(["api", f"repos/{dispatch_repo}/issues/{num}/comments?per_page=100"]))
        for c in coms if isinstance(coms, list) else []:
            login = (c.get("user") or {}).get("login", "")
            if login in bot_logins:
                created = str(c.get("created_at") or "")
                body = str(c.get("body") or "")
                if tid and tid not in body:
                    continue
                if eff_since and created and created < eff_since:
                    continue
                signals.append(f"issue_comment({login})")

    for item in bot_eyes:
        login = (item.get("user") or {}).get("login", "")
        created = str(item.get("created_at") or "")
        if eff_since:
            if created >= eff_since:
                signals.append(f"reaction:eyes({login}@{created})")
            else:
                hints.append(f"prior_reaction:eyes({login}@{created})")
        elif tid is not None:
            if not has_prior_bot_review:
                signals.append(f"reaction:eyes({login}@{created})")
            else:
                hints.append(f"prior_reaction:eyes({login}@{created})")
        else:
            signals.append(f"reaction:eyes({login})")

    if pr_number is not None and not signals and candidate_cmd_ids:
        for cmd_id in reversed(candidate_cmd_ids[-3:]):
            cmd_reacts = json.loads(
                _run_gh(["api", f"repos/{dispatch_repo}/issues/comments/{cmd_id}/reactions?per_page=50"])
            )
            for item in cmd_reacts if isinstance(cmd_reacts, list) else []:
                login = (item.get("user") or {}).get("login", "")
                if login in bot_logins and item.get("content") == "eyes":
                    created = str(item.get("created_at") or "")
                    if eff_since and created and created < eff_since:
                        hints.append(f"prior_comment_reaction:eyes({login}#c{cmd_id}@{created})")
                        continue
                    signals.append(f"comment_reaction:eyes({login}#c{cmd_id})")
            if signals:
                break

    return {
        "acked": bool(signals),
        "worker": worker,
        "repo": dispatch_repo,
        "target": f"PR #{pr_number}" if pr_number is not None else f"Issue #{issue_number}",
        "task_id": tid,
        "since_iso": eff_since,
        "signals": signals,
        "hints": hints,
    }


def dispatch_dot_mcp_event(cfg: dict[str, str], payload: dict[str, Any], timeout: int = 20) -> dict[str, Any]:
    """Dispatch to Dot via Resend HTTPS / SMTP doorbell (preferred when dot-mail.json exists) or MCP Events fallback."""
    if cfg.get("mode") == "resend":
        return dispatch_dot_resend(cfg, payload, timeout=timeout)
    if cfg.get("mode") == "smtp":
        return dispatch_dot_smtp(cfg, payload, timeout=timeout)
    event_body = {
        "name": "wagtail.task.created",
        "data": {
            "task_id": payload["data"]["task_id"],
            "worker": payload["data"].get("worker", "dot"),
            "dispatch_repo": payload["data"].get("dispatch_repo"),
            "issue_number": payload["data"].get("issue_number"),
            "issue_url": payload["data"].get("issue_url"),
            "target_repo": payload["data"].get("target_repo"),
            "task_type": payload["data"].get("task_type"),
            "message": payload["message"],
        },
    }
    raw = json.dumps(event_body, ensure_ascii=False)
    ssh_host = cfg.get("ssh_host")
    publish_url = cfg.get("publish_url", "http://127.0.0.1:18781/internal/events/publish")
    if ssh_host:
        ssh_cfg = str(Path("~/.ssh/config").expanduser())
        proc = subprocess.run(
            [
                "ssh",
                "-F",
                ssh_cfg,
                ssh_host,
                "curl",
                "-sS",
                "-w",
                "\n%{http_code}",
                "-X",
                "POST",
                "-H",
                "Content-Type: application/json",
                "--data-binary",
                "@-",
                publish_url,
            ],
            input=raw,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=timeout,
            check=False,
        )
        if proc.returncode != 0:
            return {"ok": False, "status": 0, "body": proc.stderr.strip()}
        lines = proc.stdout.rsplit("\n", 1)
        body_text = lines[0] if len(lines) == 2 else proc.stdout
        status = int(lines[1].strip()) if len(lines) == 2 and lines[1].strip().isdigit() else 0
        return {"ok": 200 <= status < 300, "status": status, "body": body_text}

    req = urllib.request.Request(
        publish_url,
        data=raw.encode("utf-8"),
        method="POST",
        headers={"Content-Type": "application/json", "User-Agent": "wagtail-worker-dispatcher"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return {"ok": 200 <= resp.status < 300, "status": resp.status, "body": resp.read().decode("utf-8", errors="replace")}
    except urllib.error.HTTPError as exc:
        return {"ok": False, "status": exc.code, "body": exc.read().decode("utf-8", errors="replace")}


PROVIDERS = {
    "qbot": dispatch_qbot,
    "dot": dispatch_dot_mcp_event,
}


def main() -> int:
    parser = argparse.ArgumentParser(description="Dispatch a task from Wagtail to an external personal-bot worker.")
    parser.add_argument("--worker", default="qbot", choices=sorted(PROVIDERS.keys()), help="Target worker provider.")
    parser.add_argument("--config", type=Path, help="Optional explicit path to webhook JSON config.")
    parser.add_argument("--event", default="wagtail.task", help="Event name in payload (default: wagtail.task).")
    parser.add_argument("--message", help="Task instruction or follow-up message for the worker (required unless --check-ack).")
    parser.add_argument("--dispatch-repo", default=DEFAULT_DISPATCH_REPO, help="GitHub repo holding the target Issue or PR.")
    parser.add_argument("--repo", dest="target_repo", help="Target code repository (owner/repo) if different from dispatch repo.")
    parser.add_argument("--type", dest="task_type", choices=["coding", "review", "research", "ops"], help="Task type label.")
    parser.add_argument("--action", help="Short action tag, e.g. 'smoke_pr', 'review_pr', 'issue_handoff'.")
    parser.add_argument("--task-id", help="Optional deterministic task ID.")
    parser.add_argument("--create-issue", action="store_true", help="Create a new GitHub Issue in --dispatch-repo before dispatching.")
    parser.add_argument("--issue-title", help="Title for --create-issue (defaults to a truncated --message).")
    parser.add_argument("--issue", type=int, help="Existing Issue number in --dispatch-repo to continue/handoff.")
    parser.add_argument("--pr", type=int, help="Existing PR number in --dispatch-repo for native in-place PR review.")
    parser.add_argument("--no-issue-update", action="store_true", help="Skip gh issue label/comment update when re-ringing an existing --issue.")
    parser.add_argument("--check-ack", action="store_true", help="Only check whether the worker has ACKed --issue or --pr and exit.")
    parser.add_argument("--since", dest="since_iso", help="Optional UTC ISO-8601 floor for --check-ack (auto-inferred from timestamped --task-id).")
    parser.add_argument("--comment", help="Optional comment to post on --issue or --pr before waking the worker.")
    parser.add_argument("--callback-url", help="Optional HTTPS callback URL for completion notification.")
    parser.add_argument("--data-json", help="Optional extra JSON object merged into payload.data.")
    parser.add_argument("--dry-run", action="store_true", help="Print payload without creating Issues or sending HTTP requests.")
    args = parser.parse_args()

    if args.check_ack:
        ack_repo = (args.target_repo or args.dispatch_repo) if args.pr is not None else args.dispatch_repo
        ack = check_worker_ack(
            dispatch_repo=ack_repo,
            worker=args.worker,
            issue_number=args.issue,
            pr_number=args.pr,
            task_id=args.task_id,
            since_iso=args.since_iso,
        )
        print(json.dumps(ack, ensure_ascii=False, indent=2))
        return 0 if ack["acked"] else 2

    if not args.message:
        parser.error("--message is required unless --check-ack is specified.")

    target_modes = sum([bool(args.create_issue), args.issue is not None, args.pr is not None])
    if target_modes > 1:
        raise ValueError("Cannot combine --create-issue, --issue, and --pr.")

    extra = json.loads(args.data_json) if args.data_json else None
    if extra is not None and not isinstance(extra, dict):
        raise ValueError("--data-json must decode to a JSON object.")

    task_id = args.task_id or f"{dt.datetime.now(dt.timezone.utc).strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:6]}"
    issue_number = args.issue
    issue_url = f"https://github.com/{args.dispatch_repo}/issues/{issue_number}" if issue_number is not None else None
    pr_number = args.pr
    pr_repo = args.target_repo or args.dispatch_repo
    pr_url = f"https://github.com/{pr_repo}/pull/{pr_number}" if pr_number is not None else None

    if not args.dry_run:
        if args.create_issue:
            title = args.issue_title or f"[{task_id}] {args.message[:72]}"
            body_lines = [
                f"- **Task ID**: `{task_id}`",
                f"- **Assigned Worker**: `worker:{args.worker}`",
            ]
            if args.target_repo:
                body_lines.append(f"- **Target Repo**: `{args.target_repo}`")
            if args.task_type:
                body_lines.append(f"- **Type**: `type:{args.task_type}`")
            body_lines.extend(["", "## Instruction", "", args.message])
            issue_number, issue_url = create_dispatch_issue(
                dispatch_repo=args.dispatch_repo,
                title=title,
                body="\n".join(body_lines),
                worker=args.worker,
                task_type=args.task_type,
            )
        elif args.issue is not None and not args.no_issue_update:
            issue_url = update_dispatch_issue(
                dispatch_repo=args.dispatch_repo,
                issue_number=args.issue,
                worker=args.worker,
                task_type=args.task_type,
                comment=args.comment,
            )
        elif args.pr is not None and args.comment and not args.no_issue_update:
            _run_gh(["pr", "comment", str(args.pr), "-R", pr_repo, "--body", args.comment])

    payload = build_payload(
        worker=args.worker,
        event=args.event,
        message=args.message,
        dispatch_repo=args.dispatch_repo if (args.create_issue or issue_number is not None or pr_number is not None) else None,
        target_repo=args.target_repo or (args.dispatch_repo if pr_number is not None else None),
        task_type=args.task_type or ("review" if pr_number is not None else None),
        action=args.action or ("review_pr" if pr_number is not None else None),
        task_id=task_id,
        issue_number=issue_number,
        issue_url=issue_url,
        pr_number=pr_number,
        pr_url=pr_url,
        callback_url=args.callback_url,
        extra_data=extra,
    )

    if args.dry_run:
        print(
            json.dumps(
                {
                    "dry_run": True,
                    "worker": args.worker,
                    "would_create_issue": args.create_issue,
                    "dispatch_repo": args.dispatch_repo,
                    "payload": payload,
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0

    cfg = load_worker_config(args.worker, args.config)
    result = PROVIDERS[args.worker](cfg, payload)
    out = {
        "worker": args.worker,
        "task_id": task_id,
        "issue_number": issue_number,
        "issue_url": issue_url,
        "pr_number": pr_number,
        "pr_url": pr_url,
        "status": result["status"],
        "ok": result["ok"],
        "response": result["body"],
    }
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())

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
    "When working from a dispatch Issue, read all existing comments first, update status label to status:running, post structured results back to the Issue, then set status:review (or status:blocked).",
    "Minimize token usage: prefer shell/python filtering over reading large files raw, and avoid opening a browser unless strictly required.",
    "If blocked or uncertain, report the blocker on the Issue and stop instead of retrying blindly.",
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
    if worker == "dot" and out.get("smtp_host") and out.get("username") and out.get("password") and out.get("to"):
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
    callback_url: str | None,
    extra_data: dict[str, Any] | None,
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


def dispatch_dot_smtp(cfg: dict[str, str], payload: dict[str, Any], timeout: int = 20) -> dict[str, Any]:
    """Send a minimal doorbell email with subject '[wagtail:dot] Issue #<N>' to wake Dot."""
    issue_num = payload["data"].get("issue_number")
    task_id = payload["data"]["task_id"]
    dispatch_repo = payload["data"].get("dispatch_repo") or DEFAULT_DISPATCH_REPO
    subject = f"[wagtail:dot] Issue #{issue_num}" if issue_num is not None else f"[wagtail:dot] Task {task_id}"
    body_lines = [
        f"dispatch_repo: {dispatch_repo}",
        f"issue_number: {issue_num}" if issue_num is not None else f"task_id: {task_id}",
        f"task_id: {task_id}",
    ]
    msg = EmailMessage()
    msg["From"] = cfg["username"]
    msg["To"] = cfg["to"]
    msg["Subject"] = subject
    msg.set_content("\n".join(body_lines) + "\n")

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


def dispatch_dot_mcp_event(cfg: dict[str, str], payload: dict[str, Any], timeout: int = 20) -> dict[str, Any]:
    """Dispatch to Dot via SMTP doorbell (preferred when dot-mail.json exists) or MCP Events fallback."""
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
    parser.add_argument("--message", required=True, help="Task instruction or follow-up message for the worker.")
    parser.add_argument("--dispatch-repo", default=DEFAULT_DISPATCH_REPO, help="GitHub repo holding shared task Issues.")
    parser.add_argument("--repo", dest="target_repo", help="Target code repository (owner/repo) if different from dispatch repo.")
    parser.add_argument("--type", dest="task_type", choices=["coding", "review", "research", "ops"], help="Task type label.")
    parser.add_argument("--action", help="Short action tag, e.g. 'smoke_pr', 'review_pr', 'issue_handoff'.")
    parser.add_argument("--task-id", help="Optional deterministic task ID.")
    parser.add_argument("--create-issue", action="store_true", help="Create a new GitHub Issue in --dispatch-repo before dispatching.")
    parser.add_argument("--issue-title", help="Title for --create-issue (defaults to a truncated --message).")
    parser.add_argument("--issue", type=int, help="Existing Issue number in --dispatch-repo to continue/handoff.")
    parser.add_argument("--comment", help="Optional comment to post on --issue before waking the worker.")
    parser.add_argument("--callback-url", help="Optional HTTPS callback URL for completion notification.")
    parser.add_argument("--data-json", help="Optional extra JSON object merged into payload.data.")
    parser.add_argument("--dry-run", action="store_true", help="Print payload without creating Issues or sending HTTP requests.")
    args = parser.parse_args()

    if args.create_issue and args.issue is not None:
        raise ValueError("Cannot combine --create-issue and --issue.")
    if (args.create_issue or args.issue is not None) and not args.dispatch_repo:
        raise ValueError("--dispatch-repo (or WAGTAIL_DISPATCH_REPO env var) is required with --create-issue or --issue.")

    extra = json.loads(args.data_json) if args.data_json else None
    if extra is not None and not isinstance(extra, dict):
        raise ValueError("--data-json must decode to a JSON object.")

    task_id = args.task_id or f"{dt.datetime.now(dt.timezone.utc).strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:6]}"
    issue_number = args.issue
    issue_url = f"https://github.com/{args.dispatch_repo}/issues/{issue_number}" if issue_number is not None else None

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
        elif args.issue is not None:
            issue_url = update_dispatch_issue(
                dispatch_repo=args.dispatch_repo,
                issue_number=args.issue,
                worker=args.worker,
                task_type=args.task_type,
                comment=args.comment,
            )

    payload = build_payload(
        worker=args.worker,
        event=args.event,
        message=args.message,
        dispatch_repo=args.dispatch_repo if (args.create_issue or issue_number is not None) else None,
        target_repo=args.target_repo,
        task_type=args.task_type,
        action=args.action,
        task_id=task_id,
        issue_number=issue_number,
        issue_url=issue_url,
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
        "status": result["status"],
        "ok": result["ok"],
        "response": result["body"],
    }
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())

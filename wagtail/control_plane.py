"""Stdlib multi-machine Control Plane: auth, long-poll dispatch, approvals, SSE, and audit."""
from __future__ import annotations

import argparse
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import pathlib
import queue
import ssl
import threading
import time
import urllib.parse
import uuid

from .protocol import (
    APPROVAL_TTL_S,
    MAX_BODY_BYTES,
    MUTATING_TASK_TYPES,
    generate_token,
    hash_token,
    load_token_file,
    validate_task_payload,
    verify_token,
    write_token_file,
)

_SENSITIVE_AUDIT_KEYS = frozenset({"token", "authorization", "chunk", "content", "admin_token"})

_CONSOLE_HTML = """<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<title>Wagtail Multi-Machine Console</title>
<style>
  body { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; margin: 20px; background: #0f172a; color: #e2e8f0; }
  h1 { font-size: 18px; margin-bottom: 12px; }
  .bar { display: flex; gap: 8px; margin-bottom: 16px; }
  input { background: #1e293b; color: #f8fafc; border: 1px solid #334155; padding: 6px 10px; width: 320px; }
  button { background: #2563eb; color: #fff; border: 0; padding: 6px 12px; cursor: pointer; }
  table { border-collapse: collapse; width: 100%; margin-bottom: 16px; font-size: 13px; }
  th, td { border: 1px solid #334155; padding: 6px 8px; text-align: left; }
  th { background: #1e293b; }
  pre { background: #020617; border: 1px solid #334155; padding: 10px; height: 220px; overflow: auto; font-size: 12px; }
</style>
</head>
<body>
<h1>Wagtail Multi-Machine Console</h1>
<div class="bar">
  <input id="tok" type="password" placeholder="Admin Bearer Token">
  <button onclick="connect()">Connect</button>
</div>
<table>
  <thead><tr><th>Worker</th><th>Online</th><th>Tier</th><th>Policy</th><th>RSS (KiB)</th><th>Load1</th><th>Active Jobs</th></tr></thead>
  <tbody id="workers"></tbody>
</table>
<pre id="events"></pre>
<script>
let es = null;
async function refreshWorkers() {
  const tok = document.getElementById('tok').value.trim();
  if (!tok) return;
  const r = await fetch('/api/v1/workers', { headers: { Authorization: 'Bearer ' + tok } });
  if (!r.ok) return;
  const data = await r.json();
  const tb = document.getElementById('workers');
  tb.innerHTML = '';
  for (const w of data.workers || []) {
    const tr = document.createElement('tr');
    const m = w.metrics || {};
    const jobs = (w.active_jobs || []).map(j => j.job_id + ':' + j.status).join(', ');
    [w.worker_id, w.online ? 'online' : 'offline', w.tier, w.policy_mode, m.rss_kb ?? '-', m.load1 ?? '-', jobs || '-']
      .forEach(v => { const td = document.createElement('td'); td.textContent = String(v); tr.appendChild(td); });
    tb.appendChild(tr);
  }
}
function connect() {
  if (es) es.close();
  refreshWorkers();
  const tok = document.getElementById('tok').value.trim();
  const log = document.getElementById('events');
  fetch('/api/v1/events', { headers: { Authorization: 'Bearer ' + tok } }).then(async resp => {
    const reader = resp.body.getReader();
    const dec = new TextDecoder();
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      log.textContent += dec.decode(value, { stream: true });
      log.scrollTop = log.scrollHeight;
      refreshWorkers();
    }
  });
}
</script>
</body>
</html>
"""


class ControlPlaneState:
    """Thread-safe registry, task queue, one-time approval store, SSE hub, and audit logger."""

    def __init__(
        self,
        *,
        admin_token: str | None = None,
        state_dir: str | pathlib.Path | None = None,
        stale_after_s: float = 45.0,
        readonly_queue_ttl_s: float = 60.0,
        max_queued_readonly_per_worker: int = 64,
        task_retention_s: float = 600.0,
        max_completed_tasks: int = 512,
    ):
        self._lock = threading.Lock()
        self._audit_lock = threading.Lock()
        self.state_dir = pathlib.Path(state_dir) if state_dir else None
        self.stale_after_s = stale_after_s
        self.readonly_queue_ttl_s = max(1.0, float(readonly_queue_ttl_s))
        self.max_queued_readonly_per_worker = max(4, int(max_queued_readonly_per_worker))
        self.task_retention_s = max(5.0, float(task_retention_s))
        self.max_completed_tasks = max(16, int(max_completed_tasks))
        self.closed = False

        if admin_token is None and self.state_dir is not None:
            tok_path = self.state_dir / "admin.token"
            if tok_path.is_file():
                admin_token = load_token_file(tok_path)
            else:
                admin_token = generate_token()
                write_token_file(tok_path, admin_token)
        elif admin_token is None:
            admin_token = generate_token()

        self.admin_token = admin_token
        self.admin_token_hash = hash_token(admin_token)

        self.workers: dict[str, dict] = {}
        self.worker_conditions: dict[str, threading.Condition] = {}
        self.worker_queues: dict[str, list[str]] = {}
        self.tasks: dict[str, dict] = {}
        self.task_events: dict[str, threading.Event] = {}
        self.approvals: dict[str, dict] = {}
        self._sse_subscribers: set[queue.Queue] = set()

        self.audit_path: pathlib.Path | None = None
        if self.state_dir is not None:
            self.state_dir.mkdir(parents=True, exist_ok=True)
            self.audit_path = self.state_dir / "audit.jsonl"
            self._load_registry()
            self._load_approvals()

    def _registry_path(self) -> pathlib.Path | None:
        return (self.state_dir / "workers.json") if self.state_dir else None

    def _approvals_path(self) -> pathlib.Path | None:
        return (self.state_dir / "approvals.json") if self.state_dir else None

    def _load_approvals(self) -> None:
        apr_path = self._approvals_path()
        if apr_path is None or not apr_path.is_file():
            return
        try:
            raw = json.loads(apr_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return
        if not isinstance(raw, dict):
            return
        now = time.time()
        for aid, rec in raw.items():
            if not isinstance(rec, dict) or not aid:
                continue
            # Keep active approvals and recent (<24h) consumed/expired records for idempotency
            exp = float(rec.get("expires_at") or 0.0)
            if rec.get("consumed") and exp > 0 and (now - exp) > 86400:
                continue
            apr_obj = {
                "approval_id": str(rec.get("approval_id") or aid),
                "worker_id": str(rec.get("worker_id") or ""),
                "type": str(rec.get("type") or ""),
                "params": dict(rec.get("params") or {}),
                "expires_at": exp,
                "consumed": bool(rec.get("consumed")),
                "rejected": bool(rec.get("rejected")),
                "task_id": rec.get("task_id"),
                "dispatched": bool(rec.get("dispatched", False)),
            }
            self.approvals[str(aid)] = apr_obj
            # Recover approved-but-undispatched tasks across Hub restarts
            tid = apr_obj.get("task_id")
            wid = apr_obj["worker_id"]
            if (
                apr_obj["consumed"]
                and not apr_obj["rejected"]
                and not apr_obj["dispatched"]
                and tid
                and wid in self.workers
                and not self.workers[wid].get("revoked")
            ):
                with self._lock:
                    self._enqueue_task_locked(
                        wid,
                        apr_obj["type"],
                        apr_obj["params"],
                        task_id=str(tid),
                        approval_id=apr_obj["approval_id"],
                    )

    def _save_approvals_locked(self) -> None:
        apr_path = self._approvals_path()
        if apr_path is None:
            return
        now = time.time()
        serializable = {
            aid: {
                "approval_id": a["approval_id"],
                "worker_id": a["worker_id"],
                "type": a["type"],
                "params": a["params"],
                "expires_at": a["expires_at"],
                "consumed": bool(a.get("consumed")),
                "rejected": bool(a.get("rejected")),
                "task_id": a.get("task_id"),
                "dispatched": bool(a.get("dispatched", False)),
            }
            for aid, a in self.approvals.items()
            if not (a.get("consumed") and float(a.get("expires_at") or 0.0) > 0 and (now - float(a["expires_at"])) > 86400)
        }
        tmp = apr_path.with_suffix(".tmp")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(serializable, fh, ensure_ascii=False, indent=2)
        os.replace(tmp, apr_path)

    def _load_registry(self) -> None:
        reg_path = self._registry_path()
        if reg_path is None or not reg_path.is_file():
            return
        try:
            raw = json.loads(reg_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return
        for worker_id, rec in raw.items():
            self.workers[worker_id] = {
                "worker_id": worker_id,
                "token_hash": rec.get("token_hash", ""),
                "revoked": bool(rec.get("revoked", False)),
                "tier": rec.get("tier", "tier1"),
                "policy_mode": rec.get("policy_mode", "observe_only"),
                "role": rec.get("role", ""),
                "capabilities": rec.get("capabilities", []),
                "named_tasks": rec.get("named_tasks", []),
                "last_seen": 0.0,
                "metrics": {},
                "active_jobs": [],
            }
            self.worker_conditions[worker_id] = threading.Condition(self._lock)
            self.worker_queues[worker_id] = []

    def _save_registry_locked(self) -> None:
        reg_path = self._registry_path()
        if reg_path is None:
            return
        serializable = {
            wid: {
                "token_hash": w["token_hash"],
                "revoked": w["revoked"],
                "tier": w["tier"],
                "policy_mode": w["policy_mode"],
                "role": w.get("role", ""),
                "capabilities": w["capabilities"],
                "named_tasks": w["named_tasks"],
            }
            for wid, w in self.workers.items()
        }
        tmp = reg_path.with_suffix(".tmp")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(serializable, fh, ensure_ascii=False, indent=2)
        os.replace(tmp, reg_path)

    def audit_log(self, event: str, **fields) -> None:
        if self.audit_path is None:
            return
        safe = {
            k: v
            for k, v in fields.items()
            if k.lower() not in _SENSITIVE_AUDIT_KEYS and "token" not in k.lower()
        }
        record = {"ts": time.time(), "event": event, **safe}
        with self._audit_lock:
            with self.audit_path.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(record, ensure_ascii=False) + "\n")

    def _emit_sse_locked(self, event_type: str, payload: dict) -> None:
        item = {"type": event_type, "ts": time.time(), "data": payload}
        for q in list(self._sse_subscribers):
            if q.full():
                try:
                    q.get_nowait()
                except queue.Empty:
                    pass
            try:
                q.put_nowait(item)
            except queue.Full:
                pass

    def subscribe_sse(self) -> queue.Queue:
        q: queue.Queue = queue.Queue(maxsize=200)
        with self._lock:
            self._sse_subscribers.add(q)
        return q

    def unsubscribe_sse(self, q: queue.Queue) -> None:
        with self._lock:
            self._sse_subscribers.discard(q)

    def shutdown(self) -> None:
        with self._lock:
            self.closed = True
            for cond in self.worker_conditions.values():
                cond.notify_all()
            for ev in self.task_events.values():
                ev.set()
            for q in list(self._sse_subscribers):
                try:
                    q.put_nowait(None)
                except queue.Full:
                    pass

    def enroll_worker(self, worker_id: str, token: str | None = None) -> str:
        if not worker_id or not isinstance(worker_id, str):
            raise ValueError("worker_id must be a non-empty string")
        raw_token = token or generate_token()
        token_hash = hash_token(raw_token)
        with self._lock:
            existing = self.workers.get(worker_id)
            if existing is None:
                self.workers[worker_id] = {
                    "worker_id": worker_id,
                    "token_hash": token_hash,
                    "revoked": False,
                    "tier": "tier1",
                    "policy_mode": "observe_only",
                    "role": "",
                    "capabilities": [],
                    "named_tasks": [],
                    "last_seen": 0.0,
                    "metrics": {},
                    "active_jobs": [],
                }
                self.worker_conditions[worker_id] = threading.Condition(self._lock)
                self.worker_queues[worker_id] = []
            else:
                existing["token_hash"] = token_hash
                existing["revoked"] = False
            self._save_registry_locked()
        self.audit_log("worker.enrolled", worker_id=worker_id)
        return raw_token

    def revoke_worker(self, worker_id: str) -> bool:
        with self._lock:
            worker = self.workers.get(worker_id)
            if worker is None:
                return False
            worker["revoked"] = True
            cond = self.worker_conditions.get(worker_id)
            if cond is not None:
                cond.notify_all()
            self._save_registry_locked()
            self._emit_sse_locked("worker.revoked", {"worker_id": worker_id})
        self.audit_log("worker.revoked", worker_id=worker_id)
        return True

    def authenticate_worker(self, token: str) -> str | None:
        with self._lock:
            for wid, w in self.workers.items():
                if not w.get("revoked") and verify_token(token, w.get("token_hash", "")):
                    return wid
        return None

    def authenticate_admin(self, token: str) -> bool:
        return verify_token(token, self.admin_token_hash)

    def register_worker(self, worker_id: str, body: dict) -> dict:
        with self._lock:
            w = self.workers[worker_id]
            w["tier"] = str(body.get("tier") or w["tier"])
            w["policy_mode"] = str(body.get("policy_mode") or w["policy_mode"])
            if "role" in body:
                w["role"] = str(body.get("role") or "")[:200]
            w["capabilities"] = list(body.get("capabilities") or [])
            w["named_tasks"] = list(body.get("named_tasks") or [])
            w["metrics"] = dict(body.get("metrics") or {})
            w["active_jobs"] = list(body.get("active_jobs") or [])
            w["last_seen"] = time.time()
            self._save_registry_locked()
            snap = self._worker_view_locked(w)
            self._emit_sse_locked("worker.online", snap)
        self.audit_log("worker.registered", worker_id=worker_id, tier=snap["tier"], policy_mode=snap["policy_mode"])
        return snap

    @staticmethod
    def _is_ephemeral_readonly_task(task: dict) -> bool:
        return (task.get("type") not in MUTATING_TASK_TYPES) and not task.get("approval_id")

    def _expire_stale_queued_locked(
        self,
        worker_id: str,
        now: float,
        *,
        incoming_readonly: bool = False,
    ) -> int:
        q = self.worker_queues.get(worker_id)
        if not q:
            return 0
        kept: list[str] = []
        expired = 0
        for tid in q:
            task = self.tasks.get(tid)
            if task is None:
                continue
            if (
                self._is_ephemeral_readonly_task(task)
                and (now - float(task.get("created_at") or 0.0)) > self.readonly_queue_ttl_s
            ):
                task["status"] = "failed"
                task["error"] = "expired_in_queue"
                task["completed_at"] = now
                ev = self.task_events.get(tid)
                if ev is not None:
                    ev.set()
                self._emit_sse_locked(
                    "task.done",
                    {"task_id": tid, "worker_id": worker_id, "type": task["type"], "status": "failed"},
                )
                expired += 1
            else:
                kept.append(tid)

        cap = self.max_queued_readonly_per_worker - (1 if incoming_readonly else 0)
        cap = max(0, cap)
        readonly_tids = [
            tid for tid in kept if (t := self.tasks.get(tid)) is not None and self._is_ephemeral_readonly_task(t)
        ]
        if len(readonly_tids) > cap:
            drop_set = set(readonly_tids[: len(readonly_tids) - cap])
            trimmed: list[str] = []
            for tid in kept:
                if tid in drop_set:
                    task = self.tasks.get(tid)
                    if task is not None:
                        task["status"] = "failed"
                        task["error"] = "expired_in_queue"
                        task["completed_at"] = now
                        self._emit_sse_locked(
                            "task.done",
                            {"task_id": tid, "worker_id": worker_id, "type": task["type"], "status": "failed"},
                        )
                    ev = self.task_events.get(tid)
                    if ev is not None:
                        ev.set()
                    expired += 1
                else:
                    trimmed.append(tid)
            kept = trimmed

        q[:] = kept
        return expired

    def _prune_completed_tasks_locked(self, now: float) -> int:
        protected_tids = {
            str(apr["task_id"])
            for apr in self.approvals.values()
            if apr.get("task_id")
        }
        pruned = 0
        readonly_completed: list[tuple[float, str]] = []
        for tid, task in list(self.tasks.items()):
            if tid in protected_tids or task.get("status") not in ("completed", "failed"):
                continue
            comp_at = float(task.get("completed_at") or task.get("created_at") or 0.0)
            if (now - comp_at) > self.task_retention_s:
                self.tasks.pop(tid, None)
                self.task_events.pop(tid, None)
                pruned += 1
            elif self._is_ephemeral_readonly_task(task):
                readonly_completed.append((comp_at, tid))

        if len(readonly_completed) > self.max_completed_tasks:
            readonly_completed.sort()
            overflow = len(readonly_completed) - self.max_completed_tasks
            for _, tid in readonly_completed[:overflow]:
                self.tasks.pop(tid, None)
                self.task_events.pop(tid, None)
                pruned += 1
        return pruned

    def poll_worker(self, worker_id: str, body: dict, timeout_s: float) -> list[dict] | None:
        timeout = max(0.0, min(float(timeout_s), 30.0))
        deadline = time.monotonic() + timeout
        with self._lock:
            if self.closed:
                return None
            w = self.workers[worker_id]
            w["last_seen"] = time.time()
            if isinstance(body.get("metrics"), dict):
                w["metrics"] = dict(body["metrics"])
            if isinstance(body.get("active_jobs"), list):
                w["active_jobs"] = list(body["active_jobs"])
            cond = self.worker_conditions[worker_id]
            q = self.worker_queues[worker_id]
            self._expire_stale_queued_locked(worker_id, time.time())
            while not q and not self.closed and not w.get("revoked"):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                cond.wait(timeout=remaining)
                self._expire_stale_queued_locked(worker_id, time.time())
            w["last_seen"] = time.time()
            if self.closed:
                return None
            if w.get("revoked"):
                return []
            dispatched = []
            while q:
                tid = q.pop(0)
                task = self.tasks.get(tid)
                if task is None:
                    continue
                task["status"] = "dispatched"
                dispatched.append({
                    "task_id": tid,
                    "type": task["type"],
                    "params": task["params"],
                })
            return dispatched

    def mark_dispatched(self, worker_id: str, task_ids: list[str]) -> int:
        """Persist approval dispatched state only after the poll HTTP response was written."""
        if not task_ids:
            return 0
        marked = 0
        with self._lock:
            approvals_dirty = False
            for tid in task_ids:
                task = self.tasks.get(tid)
                if task is None or task["worker_id"] != worker_id:
                    continue
                aid = task.get("approval_id")
                if aid and aid in self.approvals and not self.approvals[aid].get("dispatched"):
                    self.approvals[aid]["dispatched"] = True
                    approvals_dirty = True
                    marked += 1
            if approvals_dirty:
                self._save_approvals_locked()
        return marked

    def requeue_dispatched(self, worker_id: str, task_ids: list[str]) -> int:
        """Re-enqueue tasks that failed to transmit over the poll HTTP response socket."""
        if not task_ids:
            return 0
        requeued = 0
        with self._lock:
            q = self.worker_queues.get(worker_id)
            if q is None:
                return 0
            approvals_dirty = False
            for tid in reversed(task_ids):
                task = self.tasks.get(tid)
                if task is not None and task["worker_id"] == worker_id and task["status"] == "dispatched":
                    task["status"] = "queued"
                    aid = task.get("approval_id")
                    if aid and aid in self.approvals and self.approvals[aid].get("dispatched"):
                        self.approvals[aid]["dispatched"] = False
                        approvals_dirty = True
                    if tid not in q:
                        q.insert(0, tid)
                    requeued += 1
            if approvals_dirty:
                self._save_approvals_locked()
            if requeued:
                cond = self.worker_conditions.get(worker_id)
                if cond is not None:
                    cond.notify_all()
        return requeued

    def submit_result(self, worker_id: str, body: dict) -> dict:
        task_id = body.get("task_id")
        if not isinstance(task_id, str) or not task_id:
            raise ValueError("missing task_id")
        with self._lock:
            task = self.tasks.get(task_id)
            if task is None or task["worker_id"] != worker_id:
                raise LookupError("unknown task_id for worker")
            if isinstance(body.get("metrics"), dict):
                self.workers[worker_id]["metrics"] = dict(body["metrics"])
            self.workers[worker_id]["last_seen"] = time.time()
            ev = self.task_events[task_id]
            if task["status"] in ("completed", "failed"):
                ev.set()
                return self._task_view_locked(task)
            ok = bool(body.get("ok"))
            task["status"] = "completed" if ok else "failed"
            task["result"] = body.get("data")
            task["error"] = body.get("error") or ""
            aid = task.get("approval_id")
            if aid and aid in self.approvals and not self.approvals[aid].get("dispatched"):
                self.approvals[aid]["dispatched"] = True
                self._save_approvals_locked()
            task["completed_at"] = time.time()
            ev.set()
            view = self._task_view_locked(task)
            self._prune_completed_tasks_locked(task["completed_at"])
            self._emit_sse_locked("task.done", {"task_id": task_id, "worker_id": worker_id, "type": task["type"], "status": task["status"]})
        self.audit_log("task.result", worker_id=worker_id, task_id=task_id, task_type=view["type"], status=view["status"])
        return view

    def _worker_view_locked(self, w: dict) -> dict:
        now = time.time()
        online = (not w["revoked"]) and w["last_seen"] > 0 and (now - w["last_seen"] <= self.stale_after_s)
        return {
            "worker_id": w["worker_id"],
            "online": online,
            "revoked": w["revoked"],
            "tier": w["tier"],
            "policy_mode": w["policy_mode"],
            "role": w.get("role", ""),
            "capabilities": w["capabilities"],
            "named_tasks": w["named_tasks"],
            "last_seen": w["last_seen"],
            "metrics": w["metrics"],
            "active_jobs": w["active_jobs"],
        }

    def _task_view_locked(self, t: dict) -> dict:
        return {
            "task_id": t["task_id"],
            "worker_id": t["worker_id"],
            "type": t["type"],
            "params": t["params"],
            "status": t["status"],
            "result": t["result"],
            "error": t["error"],
            "created_at": t["created_at"],
            "completed_at": t["completed_at"],
        }

    def list_workers(self) -> list[dict]:
        with self._lock:
            return [self._worker_view_locked(w) for w in self.workers.values()]

    def request_task(
        self,
        worker_id: str,
        task_type: str,
        params: dict | None,
        *,
        require_approval: bool | None = None,
        approved: bool = False,
    ) -> tuple[int, dict]:
        clean_params = validate_task_payload(task_type, params)
        if require_approval is None:
            require_approval = task_type in MUTATING_TASK_TYPES
        with self._lock:
            if worker_id not in self.workers:
                raise LookupError(f"unknown worker_id: {worker_id}")
            if self.workers[worker_id]["revoked"]:
                raise PermissionError(f"worker {worker_id} is revoked")
            if task_type.startswith("tmux_") or task_type == "transcript_scan":
                w_rec = self.workers[worker_id]
                w_caps = w_rec.get("capabilities") or []
                if (
                    w_rec.get("tier") == "tier0"
                    or (task_type == "transcript_scan" and w_rec.get("policy_mode") != "sandbox_exec")
                    or (w_caps and task_type not in w_caps)
                ):
                    raise PermissionError(f"worker {worker_id} does not support {task_type}")
            if require_approval and not approved:
                aid = "apr-" + uuid.uuid4().hex[:12]
                now = time.time()
                approval = {
                    "approval_id": aid,
                    "worker_id": worker_id,
                    "type": task_type,
                    "params": clean_params,
                    "created_at": now,
                    "expires_at": now + APPROVAL_TTL_S,
                    "consumed": False,
                    "rejected": False,
                }
                self.approvals[aid] = approval
                self._save_approvals_locked()
                self._emit_sse_locked("approval.requested", {"approval_id": aid, "worker_id": worker_id, "type": task_type})
                pending_resp = {"status": "pending_approval", "approval_id": aid, "expires_at": approval["expires_at"]}
            else:
                pending_resp = None
                task = self._enqueue_task_locked(worker_id, task_type, clean_params)
                view = self._task_view_locked(task)
        if pending_resp is not None:
            self.audit_log("approval.requested", approval_id=pending_resp["approval_id"], worker_id=worker_id, task_type=task_type)
            return HTTPStatus.ACCEPTED, pending_resp
        self.audit_log("task.queued", task_id=view["task_id"], worker_id=worker_id, task_type=task_type)
        return HTTPStatus.CREATED, view

    def _enqueue_task_locked(
        self,
        worker_id: str,
        task_type: str,
        clean_params: dict,
        *,
        task_id: str | None = None,
        approval_id: str | None = None,
    ) -> dict:
        now = time.time()
        is_ro = (task_type not in MUTATING_TASK_TYPES) and not approval_id
        self._expire_stale_queued_locked(worker_id, now, incoming_readonly=is_ro)
        self._prune_completed_tasks_locked(now)
        tid = task_id or ("task-" + uuid.uuid4().hex[:12])
        task = {
            "task_id": tid,
            "worker_id": worker_id,
            "type": task_type,
            "params": clean_params,
            "status": "queued",
            "result": None,
            "error": "",
            "created_at": now,
            "completed_at": None,
            "approval_id": approval_id,
        }
        self.tasks[tid] = task
        self.task_events[tid] = threading.Event()
        self.worker_queues[worker_id].append(tid)
        self.worker_conditions[worker_id].notify_all()
        self._emit_sse_locked("task.queued", {"task_id": tid, "worker_id": worker_id, "type": task_type})
        return task

    def approve(self, approval_id: str) -> tuple[int, dict]:
        with self._lock:
            apr = self.approvals.get(approval_id)
            if apr is None:
                return HTTPStatus.NOT_FOUND, {"error": "unknown approval_id"}
            if apr["consumed"]:
                resp_body: dict = {"error": "approval already consumed"}
                if not apr.get("rejected") and apr.get("task_id"):
                    resp_body["task_id"] = apr["task_id"]
                return HTTPStatus.CONFLICT, resp_body
            if time.time() > apr["expires_at"]:
                return HTTPStatus.GONE, {"error": "approval expired"}
            if self.workers[apr["worker_id"]]["revoked"]:
                return HTTPStatus.FORBIDDEN, {"error": "worker revoked"}
            apr["consumed"] = True
            apr["dispatched"] = False
            task = self._enqueue_task_locked(
                apr["worker_id"],
                apr["type"],
                apr["params"],
                approval_id=approval_id,
            )
            apr["task_id"] = task["task_id"]
            self._save_approvals_locked()
            view = self._task_view_locked(task)
        self.audit_log("approval.approved", approval_id=approval_id, task_id=view["task_id"], worker_id=view["worker_id"])
        return HTTPStatus.CREATED, view

    def reject(self, approval_id: str) -> tuple[int, dict]:
        with self._lock:
            apr = self.approvals.get(approval_id)
            if apr is None:
                return HTTPStatus.NOT_FOUND, {"error": "unknown approval_id"}
            if apr["consumed"]:
                return HTTPStatus.CONFLICT, {"error": "approval already consumed"}
            apr["consumed"] = True
            apr["rejected"] = True
            self._save_approvals_locked()
        self.audit_log("approval.rejected", approval_id=approval_id)
        return HTTPStatus.OK, {"approval_id": approval_id, "status": "rejected"}

    def get_task(self, task_id: str, wait_s: float = 0.0) -> dict | None:
        with self._lock:
            ev = self.task_events.get(task_id)
            task = self.tasks.get(task_id)
        if task is None or ev is None:
            return None
        if wait_s > 0:
            ev.wait(timeout=min(float(wait_s), 30.0))
        with self._lock:
            cur = self.tasks.get(task_id)
            return self._task_view_locked(cur) if cur is not None else self._task_view_locked(task)


class _ControlPlaneHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 128

    def __init__(
        self,
        server_address,
        handler_cls,
        cp_state: ControlPlaneState,
        ssl_context: ssl.SSLContext | None = None,
        tls_handshake_timeout_s: float = 10.0,
    ):
        self.cp_state = cp_state
        self.ssl_context = ssl_context
        self.tls_handshake_timeout_s = float(tls_handshake_timeout_s)
        super().__init__(server_address, handler_cls)

    def process_request_thread(self, request, client_address):
        # Perform TLS handshake inside the per-connection worker thread with a
        # bounded timeout so half-open TCP probes or scanners cannot block accept().
        if self.ssl_context is not None:
            try:
                request.settimeout(self.tls_handshake_timeout_s)
                request = self.ssl_context.wrap_socket(request, server_side=True)
                request.settimeout(None)
            except (ssl.SSLError, TimeoutError, OSError):
                self.shutdown_request(request)
                return
        super().process_request_thread(request, client_address)

    def handle_error(self, request, client_address):
        import sys
        _, exc, _ = sys.exc_info()
        if isinstance(exc, (BrokenPipeError, ConnectionResetError, ssl.SSLError, OSError)):
            return
        super().handle_error(request, client_address)


class _ControlPlaneHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        # Suppress default stderr logging; audit_log tracks structured events without secrets.
        pass

    def _bearer_token(self) -> str:
        auth = self.headers.get("Authorization") or ""
        if not auth.startswith("Bearer "):
            return ""
        return auth[7:].strip()

    def _read_json_body(self) -> dict | None:
        raw_len = self.headers.get("Content-Length")
        if not raw_len:
            return {}
        try:
            length = int(raw_len)
        except ValueError:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid Content-Length"})
            return None
        if length < 0 or length > MAX_BODY_BYTES:
            self._send_json(HTTPStatus.REQUEST_ENTITY_TOO_LARGE, {"error": f"body exceeds {MAX_BODY_BYTES} bytes"})
            self.close_connection = True
            return None
        raw = self.rfile.read(length) if length > 0 else b"{}"
        if not raw:
            return {}
        try:
            parsed = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid JSON body"})
            return None
        if not isinstance(parsed, dict):
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "JSON body must be an object"})
            return None
        return parsed

    def _send_json(self, status: int, payload: dict, *, raise_on_error: bool = False) -> bool:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            self.wfile.flush()
            return True
        except (BrokenPipeError, ConnectionResetError, OSError):
            self.close_connection = True
            if raise_on_error:
                raise
            return False

    def _require_admin(self) -> bool:
        if not self.server.cp_state.authenticate_admin(self._bearer_token()):
            self._send_json(HTTPStatus.UNAUTHORIZED, {"error": "unauthorized"})
            return False
        return True

    def _require_worker(self) -> str | None:
        wid = self.server.cp_state.authenticate_worker(self._bearer_token())
        if wid is None:
            self._send_json(HTTPStatus.UNAUTHORIZED, {"error": "unauthorized worker"})
            return None
        return wid

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)
        st: ControlPlaneState = self.server.cp_state

        if path == "/api/v1/health":
            self._send_json(HTTPStatus.OK, {"ok": True, "protocol": "v1"})
            return

        if path == "/":
            raw = _CONSOLE_HTML.encode("utf-8")
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
            return

        if not self._require_admin():
            return

        if path == "/api/v1/workers":
            self._send_json(HTTPStatus.OK, {"workers": st.list_workers()})
            return

        if path.startswith("/api/v1/tasks/"):
            task_id = path[len("/api/v1/tasks/") :]
            wait_s = float((qs.get("wait_s") or ["0"])[0])
            task = st.get_task(task_id, wait_s=wait_s)
            if task is None:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "unknown task_id"})
            else:
                self._send_json(HTTPStatus.OK, task)
            return

        if path == "/api/v1/events":
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "close")
            self.end_headers()
            self.close_connection = True
            q = st.subscribe_sse()
            try:
                snap = json.dumps({"workers": st.list_workers()}, ensure_ascii=False)
                self.wfile.write(f"event: snapshot\ndata: {snap}\n\n".encode("utf-8"))
                self.wfile.flush()
                while not st.closed:
                    try:
                        item = q.get(timeout=15.0)
                    except queue.Empty:
                        self.wfile.write(b": keepalive\n\n")
                        self.wfile.flush()
                        continue
                    if item is None:
                        break
                    data = json.dumps(item["data"], ensure_ascii=False)
                    self.wfile.write(f"event: {item['type']}\ndata: {data}\n\n".encode("utf-8"))
                    self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            finally:
                st.unsubscribe_sse(q)
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})

    def do_POST(self):
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        st: ControlPlaneState = self.server.cp_state

        if path.startswith("/api/v1/worker/"):
            wid = self._require_worker()
            if wid is None:
                return
            body = self._read_json_body()
            if body is None:
                return
            if path == "/api/v1/worker/register":
                self._send_json(HTTPStatus.OK, {"worker": st.register_worker(wid, body)})
                return
            if path == "/api/v1/worker/poll":
                timeout_s = body.get("timeout_s", 20)
                try:
                    tasks = st.poll_worker(wid, body, float(timeout_s))
                except (TypeError, ValueError):
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid timeout_s"})
                    return
                if tasks is None:
                    self.close_connection = True
                    self._send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "hub shutting down"})
                    return
                try:
                    self._send_json(HTTPStatus.OK, {"tasks": tasks}, raise_on_error=True)
                except (BrokenPipeError, ConnectionResetError, OSError):
                    if tasks:
                        st.requeue_dispatched(wid, [t["task_id"] for t in tasks])
                    self.close_connection = True
                    return
                if tasks:
                    st.mark_dispatched(wid, [t["task_id"] for t in tasks])
                return
            if path == "/api/v1/worker/result":
                try:
                    view = st.submit_result(wid, body)
                except ValueError as exc:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                    return
                except LookupError as exc:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": str(exc)})
                    return
                self._send_json(HTTPStatus.OK, {"task": view})
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})
            return

        if not self._require_admin():
            return
        body = self._read_json_body()
        if body is None:
            return

        if path.startswith("/api/v1/workers/") and path.endswith("/tasks"):
            wid = path[len("/api/v1/workers/") : -len("/tasks")]
            try:
                status, payload = st.request_task(
                    wid,
                    str(body.get("type") or ""),
                    body.get("params"),
                    require_approval=body.get("require_approval"),
                    approved=bool(body.get("approved", False)),
                )
            except ValueError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                return
            except LookupError as exc:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": str(exc)})
                return
            except PermissionError as exc:
                self._send_json(HTTPStatus.FORBIDDEN, {"error": str(exc)})
                return
            wait_s = float(body.get("wait_s") or 0.0)
            if status == HTTPStatus.CREATED and wait_s > 0:
                payload = st.get_task(payload["task_id"], wait_s=wait_s) or payload
            self._send_json(status, payload)
            return

        if path.startswith("/api/v1/approvals/") and path.endswith("/approve"):
            aid = path[len("/api/v1/approvals/") : -len("/approve")]
            status, payload = st.approve(aid)
            wait_s = float(body.get("wait_s") or 0.0)
            if status == HTTPStatus.CREATED and wait_s > 0:
                payload = st.get_task(payload["task_id"], wait_s=wait_s) or payload
            self._send_json(status, payload)
            return

        if path.startswith("/api/v1/approvals/") and path.endswith("/reject"):
            aid = path[len("/api/v1/approvals/") : -len("/reject")]
            status, payload = st.reject(aid)
            self._send_json(status, payload)
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})


class ControlPlaneServer:
    """Lifecycle wrapper around _ControlPlaneHTTPServer for daemon and tests."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 8780,
        *,
        state: ControlPlaneState | None = None,
        tls_cert: str | pathlib.Path | None = None,
        tls_key: str | pathlib.Path | None = None,
    ):
        self.state = state or ControlPlaneState()
        ssl_ctx: ssl.SSLContext | None = None
        self._tls = False
        if tls_cert and tls_key:
            ssl_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ssl_ctx.minimum_version = ssl.TLSVersion.TLSv1_2
            ssl_ctx.load_cert_chain(str(tls_cert), str(tls_key))
            self._tls = True
        self.httpd = _ControlPlaneHTTPServer(
            (host, port),
            _ControlPlaneHandler,
            self.state,
            ssl_context=ssl_ctx,
        )
        self.host, self.port = self.httpd.server_address[:2]
        self._thread: threading.Thread | None = None

    @property
    def base_url(self) -> str:
        scheme = "https" if self._tls else "http"
        return f"{scheme}://{self.host}:{self.port}"

    def start(self) -> "ControlPlaneServer":
        self._thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self._thread.start()
        return self

    def close(self) -> None:
        self.state.shutdown()
        self.httpd.shutdown()
        self.httpd.server_close()
        if self._thread is not None:
            self._thread.join(timeout=3.0)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Wagtail Control Plane")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8780)
    parser.add_argument("--state-dir", default="wagtail_state")
    parser.add_argument("--tls-cert", help="PEM certificate path for HTTPS")
    parser.add_argument("--tls-key", help="PEM private key path for HTTPS")
    parser.add_argument("--enroll", help="Enroll a worker_id and write <state-dir>/<worker_id>.token (0600)")
    args = parser.parse_args(argv)

    state = ControlPlaneState(state_dir=args.state_dir)
    if args.enroll:
        token = state.enroll_worker(args.enroll)
        tok_file = write_token_file(pathlib.Path(args.state_dir) / f"{args.enroll}.token", token)
        print(f"enrolled worker={args.enroll} token_file={tok_file}")
        return 0

    srv = ControlPlaneServer(
        args.host,
        args.port,
        state=state,
        tls_cert=args.tls_cert,
        tls_key=args.tls_key,
    ).start()
    print(f"[control_plane] listening on {srv.base_url} state_dir={state.state_dir}")
    try:
        while True:
            time.sleep(1.0)
    except KeyboardInterrupt:
        print("\n[control_plane] shutting down")
    finally:
        srv.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

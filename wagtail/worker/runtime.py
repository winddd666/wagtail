"""PythonWorker runtime loop, Hub failover/failback, task dispatch, and CLI entrypoint."""
from __future__ import annotations

import argparse
import collections
from concurrent.futures import ThreadPoolExecutor
import json
import pathlib
import shutil
import sys
import threading
import time

ROOT_DIR = pathlib.Path(__file__).resolve().parent.parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from jobs import JobManager  # noqa: E402
from ..protocol import (  # noqa: E402
    DEFAULT_POLL_TIMEOUT_S,
    DEFAULT_RING_BYTES,
    load_token_file,
    read_host_metrics,
)
from ..ring_buffer import RingBuffer  # noqa: E402
from .fs_ops import FsShellWorkerMixin  # noqa: E402
from .http_client import PersistentHTTPClient  # noqa: E402
from .tmux_ops import TmuxWorkerMixin  # noqa: E402
from .transcript import TranscriptWorkerMixin  # noqa: E402


class PythonWorker(FsShellWorkerMixin, TmuxWorkerMixin, TranscriptWorkerMixin):
    """Tier-1/2 worker: bounded RingBuffer logs + JobManager live SIGUSR2 stacks + local policy wall."""

    def __init__(
        self,
        *,
        server_url: str | None = None,
        server_urls: list[str] | None = None,
        worker_id: str,
        token: str,
        tier: str = "tier1",
        policy_mode: str = "observe_only",
        role: str = "",
        named_tasks: dict[str, list[str]] | None = None,
        allowed_roots: list[str | pathlib.Path] | None = None,
        workspace_dir: str | pathlib.Path = ".",
        ring_bytes: int = DEFAULT_RING_BYTES,
        max_jobs: int = 4,
        poll_timeout_s: int = DEFAULT_POLL_TIMEOUT_S,
        allow_insecure_http: bool = False,
        ca_cert: str | pathlib.Path | None = None,
        enable_tmux: bool | None = None,
        tmux_socket: str | None = None,
        transcript_roots: list[dict] | None = None,
    ):
        if tier not in ("tier1", "tier2"):
            raise ValueError(f"PythonWorker expects tier1 or tier2, got {tier!r}")
        if policy_mode not in ("observe_only", "named_tasks", "sandbox_exec"):
            raise ValueError(f"invalid policy_mode: {policy_mode!r}")

        urls = [u.strip().rstrip("/") for u in (server_urls or []) if u and u.strip()]
        if not urls and server_url:
            urls = [server_url.strip().rstrip("/")]
        if not urls:
            raise ValueError("at least one server URL is required")

        self.server_urls = urls
        self._hub_index = 0
        self.worker_id = worker_id
        self.token = token
        self.tier = tier
        self.policy_mode = policy_mode
        self.role = str(role or "")[:200]
        self.named_tasks = {k: list(v) for k, v in (named_tasks or {}).items()}
        self.allowed_roots = [pathlib.Path(p).resolve() for p in (allowed_roots or [])]
        self.workspace_dir = pathlib.Path(workspace_dir).resolve()
        self.ring_bytes = ring_bytes
        self.poll_timeout_s = poll_timeout_s
        self.enable_tmux = (policy_mode == "sandbox_exec") if enable_tmux is None else bool(enable_tmux)
        self.tmux_socket = (tmux_socket or "").strip() or None
        self.transcript_roots = list(transcript_roots) if transcript_roots is not None else None

        self._clients = [
            PersistentHTTPClient(
                u,
                timeout_s=float(poll_timeout_s) + 10.0,
                allow_insecure_http=allow_insecure_http,
                ca_cert=ca_cert,
            )
            for u in self.server_urls
        ]
        self._result_clients = [
            PersistentHTTPClient(
                u,
                timeout_s=10.0,
                max_idle_s=45.0,
                allow_insecure_http=allow_insecure_http,
                ca_cert=ca_cert,
            )
            for u in self.server_urls
        ]
        self._task_pool = ThreadPoolExecutor(max_workers=4)
        self.jobs = JobManager(
            cwd=self.workspace_dir,
            max_jobs=max_jobs,
            output_limit=16 * 1024 * 1024,
            live_diag=True,
            stop_with_sigint=True,
        )
        self._job_lock = threading.Lock()
        self._tmux_lock = threading.Lock()
        self._rings: dict[str, RingBuffer] = {}
        self._file_pos: dict[str, int] = {}
        self._seen_tasks_lock = threading.Lock()
        self._inflight_tasks: dict[str, threading.Event] = {}
        self._completed_tasks: collections.OrderedDict[str, tuple[bool, object, str]] = collections.OrderedDict()
        self._idem_lock = threading.Lock()
        self._idem_inflight: dict[str, threading.Event] = {}
        self._idem_cache: collections.OrderedDict[str, tuple[float, dict]] = collections.OrderedDict()

    @property
    def active_server_url(self) -> str:
        return self.server_urls[self._hub_index]

    @property
    def client(self) -> PersistentHTTPClient:
        return self._clients[self._hub_index]

    def _rotate_hub(self) -> None:
        if len(self._clients) <= 1:
            return
        self.client.close()
        self._hub_index = (self._hub_index + 1) % len(self._clients)

    def _sync_ring_locked(self, job_id: str) -> RingBuffer:
        record = self.jobs.records[job_id]
        ring = self._rings.setdefault(job_id, RingBuffer(self.ring_bytes))
        pos = self._file_pos.get(job_id, 0)
        path = record.get("_path")
        if path is not None and path.is_file():
            with path.open("rb") as fh:
                fh.seek(pos)
                chunk = fh.read()
                if chunk:
                    ring.append(chunk)
                    self._file_pos[job_id] = pos + len(chunk)
        return ring

    def _active_job_summaries(self) -> list[dict]:
        with self._job_lock:
            self.jobs.poll()
            out = []
            for jid, rec in self.jobs.records.items():
                self._sync_ring_locked(jid)
                if rec["status"] == "running":
                    out.append({"job_id": jid, "label": rec["label"], "status": rec["status"]})
            return out


    def execute_task(self, task: dict) -> tuple[bool, dict | None, str]:
        ttype = task.get("type", "")
        params = task.get("params") or {}
        try:
            if ttype == "host_metrics":
                raw_units = params.get("units")
                units = [str(u) for u in raw_units[:32] if isinstance(u, str)] if isinstance(raw_units, list) else None
                return (
                    True,
                    read_host_metrics(
                        include_gpu=(self.tier == "tier2"),
                        detailed=bool(params.get("detailed", False)),
                        units=units,
                    ),
                    "",
                )

            if ttype == "read_file":
                return (
                    True,
                    self._safe_read_file(
                        params["path"],
                        params.get("max_bytes", 16384),
                        start_line=params.get("start_line"),
                        end_line=params.get("end_line"),
                    ),
                    "",
                )

            if ttype == "write_file":
                return (
                    True,
                    self._safe_write_file(
                        params["path"],
                        params["content"],
                        overwrite=bool(params.get("overwrite", False)),
                        append=bool(params.get("append", False)),
                        create_dirs=bool(params.get("create_dirs", True)),
                    ),
                    "",
                )

            if ttype == "edit_file":
                return (
                    True,
                    self._safe_edit_file(
                        params["path"],
                        params["edits"],
                        replace_all=bool(params.get("replace_all", False)),
                        expected_sha256=params.get("expected_sha256"),
                    ),
                    "",
                )

            if ttype == "tree_files":
                return (
                    True,
                    self._safe_tree_files(
                        params.get("path", "."),
                        params.get("max_depth", 3),
                        params.get("max_entries", 200),
                    ),
                    "",
                )

            if ttype == "secret_scan":
                return (
                    True,
                    self._safe_secret_scan(
                        params.get("path", "."),
                        params.get("max_results", 50),
                    ),
                    "",
                )

            if ttype == "file_chunk_read":
                return (
                    True,
                    self._safe_file_chunk_read(
                        params["path"],
                        params.get("offset", 0),
                        params.get("max_bytes", 262144),
                    ),
                    "",
                )

            if ttype == "file_chunk_write":
                return (
                    True,
                    self._safe_file_chunk_write(
                        params["path"],
                        params["transfer_id"],
                        params.get("offset", 0),
                        params.get("data_b64", ""),
                        final=bool(params.get("final", False)),
                        overwrite=bool(params.get("overwrite", False)),
                        create_dirs=bool(params.get("create_dirs", True)),
                        expected_sha256=params.get("expected_sha256"),
                    ),
                    "",
                )

            if ttype == "list_files":
                return (
                    True,
                    self._safe_list_files(
                        params.get("path", "."),
                        params.get("max_entries", 120),
                        params.get("max_depth", 2),
                    ),
                    "",
                )

            if ttype == "grep_files":
                return (
                    True,
                    self._safe_grep_files(
                        params["pattern"],
                        params.get("path", "."),
                        params.get("max_matches", 50),
                    ),
                    "",
                )

            if ttype == "shell_exec":
                return (
                    True,
                    self._safe_shell_exec(
                        params["command"],
                        params.get("cwd"),
                        params.get("timeout_s", 15),
                        params.get("max_bytes", 32768),
                        persist_on_timeout=bool(params.get("persist_on_timeout", False)),
                        idempotency_key=params.get("idempotency_key"),
                    ),
                    "",
                )

            if ttype == "job_start":
                if self.policy_mode == "observe_only":
                    return False, None, "policy_denied: observe_only worker refuses job_start"
                task_name = params.get("task_name")
                raw_argv = params.get("argv")
                if self.policy_mode == "named_tasks":
                    if not task_name or task_name not in self.named_tasks:
                        return False, None, f"policy_denied: unknown named_task {task_name!r}"
                    argv = list(self.named_tasks[task_name])
                    label = task_name
                else:  # sandbox_exec
                    if task_name and task_name in self.named_tasks:
                        argv = list(self.named_tasks[task_name])
                        label = task_name
                    elif raw_argv:
                        argv = list(raw_argv)
                        label = argv[0]
                    else:
                        return False, None, "policy_denied: missing task_name or argv"
                with self._job_lock:
                    job_id = self.jobs.start(argv, label=label, cwd=self.workspace_dir)
                    self._rings[job_id] = RingBuffer(self.ring_bytes)
                    self._file_pos[job_id] = 0
                    snap = self.jobs.snapshot(job_id)
                return True, snap, ""

            if ttype == "job_status":
                jid = params["job_id"]
                with self._job_lock:
                    self.jobs.poll()
                    if jid not in self.jobs.records:
                        return False, None, f"unknown job_id: {jid}"
                    ring = self._sync_ring_locked(jid)
                    snap = self.jobs.snapshot(jid)
                    snap["total_bytes"] = ring.total_written
                return True, snap, ""

            if ttype == "job_logs":
                jid = params["job_id"]
                with self._job_lock:
                    self.jobs.poll()
                    if jid not in self.jobs.records:
                        return False, None, f"unknown job_id: {jid}"
                    ring = self._sync_ring_locked(jid)
                    status = self.jobs.records[jid]["status"]
                    data = ring.read_from(
                        params.get("offset", 0), params.get("max_bytes", 16384),
                        final=status != "running",
                    )
                    data["status"] = status
                return True, data, ""

            if ttype == "job_inspect":
                jid = params["job_id"]
                with self._job_lock:
                    self.jobs.poll()
                    if jid not in self.jobs.records:
                        return False, None, f"unknown job_id: {jid}"
                    self._sync_ring_locked(jid)
                    snap = self.jobs.snapshot(jid)
                    diag = self.jobs._sample_live_diag(jid)
                return True, {"job": snap, "live_diag": diag}, ""

            if ttype == "job_cancel":
                if self.policy_mode == "observe_only":
                    return False, None, "policy_denied: observe_only worker refuses job_cancel"
                jid = params["job_id"]
                with self._job_lock:
                    self.jobs.poll()
                    if jid not in self.jobs.records:
                        return False, None, f"unknown job_id: {jid}"
                    self.jobs._stop(jid, "requested")
                    self._sync_ring_locked(jid)
                    snap = self.jobs.snapshot(jid)
                return True, snap, ""

            if ttype == "tmux_list":
                return True, self._tmux_list(params.get("session")), ""

            if ttype == "tmux_capture":
                return (
                    True,
                    self._tmux_capture(
                        params["target"],
                        params.get("lines", 80),
                        params.get("max_bytes", 12288),
                    ),
                    "",
                )

            if ttype == "tmux_new":
                return (
                    True,
                    self._tmux_new(
                        params["session"],
                        params.get("command"),
                        params.get("cwd"),
                        params.get("window_name"),
                        params.get("agent"),
                        params.get("prompt"),
                    ),
                    "",
                )

            if ttype == "tmux_send":
                return (
                    True,
                    self._tmux_send(
                        params["target"],
                        params["text"],
                        params.get("press_enter", True),
                    ),
                    "",
                )

            if ttype == "tmux_interrupt":
                return (
                    True,
                    self._tmux_interrupt(
                        params["target"],
                        params.get("key", "C-c"),
                    ),
                    "",
                )

            if ttype == "tmux_kill":
                return (
                    True,
                    self._tmux_kill(
                        params["target"],
                        params.get("scope", "session"),
                    ),
                    "",
                )

            if ttype == "transcript_scan":
                if self.policy_mode != "sandbox_exec":
                    return False, None, "policy_denied: transcript_scan requires sandbox_exec worker"
                return (
                    True,
                    self._transcript_scan(
                        cursors=params.get("cursors") or {},
                        since_mtime=params.get("since_mtime"),
                        min_idle_s=int(params.get("min_idle_s", 0)),
                        max_files=int(params.get("max_files", 5)),
                        max_chars_per_file=int(params.get("max_chars_per_file", 12000)),
                    ),
                    "",
                )

            return False, None, f"unsupported task type: {ttype}"
        except Exception as exc:
            return False, None, f"{type(exc).__name__}: {exc}"

    def register(self) -> None:
        caps = ["host_metrics", "job_status", "job_logs", "job_inspect"]
        if self.allowed_roots:
            caps.extend(["read_file", "file_chunk_read", "list_files", "tree_files", "grep_files", "secret_scan"])
        if self.policy_mode != "observe_only":
            caps.extend(["job_start", "job_cancel"])
        if self.policy_mode == "sandbox_exec":
            caps.extend(["shell_exec", "transcript_scan"])
            if self.allowed_roots:
                caps.extend(["write_file", "edit_file", "file_chunk_write"])
            if self.enable_tmux and shutil.which("tmux"):
                caps.extend([
                    "tmux_list",
                    "tmux_capture",
                    "tmux_new",
                    "tmux_send",
                    "tmux_interrupt",
                    "tmux_kill",
                ])
        if self.tier == "tier2":
            caps.append("gpu_metrics")
        payload = {
            "tier": self.tier,
            "policy_mode": self.policy_mode,
            "role": self.role,
            "capabilities": caps,
            "named_tasks": sorted(self.named_tasks),
            "metrics": read_host_metrics(include_gpu=False),
            "active_jobs": self._active_job_summaries(),
        }
        status, data = self._result_clients[self._hub_index].post_json("/api/v1/worker/register", payload, token=self.token)
        if status != 200:
            raise RuntimeError(f"register failed status={status}: {data}")

    def _run_and_report(self, task: dict, *, client: PersistentHTTPClient | None = None) -> None:
        tid = str(task.get("task_id") or "")
        cached: tuple[bool, object, str] | None = None
        wait_ev: threading.Event | None = None
        if tid:
            with self._seen_tasks_lock:
                if tid in self._completed_tasks:
                    cached = self._completed_tasks[tid]
                    self._completed_tasks.move_to_end(tid)
                elif tid in self._inflight_tasks:
                    wait_ev = self._inflight_tasks[tid]
                else:
                    self._inflight_tasks[tid] = threading.Event()
        if wait_ev is not None:
            wait_ev.wait(timeout=30.0)
            with self._seen_tasks_lock:
                cached = self._completed_tasks.get(tid)
            if cached is None:
                return
        if cached is not None:
            ok, res, err = cached
        else:
            ok, res, err = False, None, "unexpected task failure"
            try:
                ok, res, err = self.execute_task(task)
            finally:
                if tid:
                    with self._seen_tasks_lock:
                        self._completed_tasks[tid] = (ok, res, err)
                        self._completed_tasks.move_to_end(tid)
                        while len(self._completed_tasks) > 256:
                            self._completed_tasks.popitem(last=False)
                        ev = self._inflight_tasks.pop(tid, None)
                        if ev is not None:
                            ev.set()
        target_client = client or self._result_clients[self._hub_index]
        payload = {
            "task_id": task["task_id"],
            "ok": ok,
            "data": res,
            "error": err,
            "metrics": read_host_metrics(include_gpu=False),
        }
        last_exc: Exception | None = None
        for delay_s in (0.0, 0.5, 1.5, 3.0, 5.0):
            if delay_s > 0:
                time.sleep(delay_s)
            try:
                status, _ = target_client.post_json("/api/v1/worker/result", payload, token=self.token)
                if status in (200, 404):
                    return
                last_exc = RuntimeError(f"result HTTP {status}")
            except Exception as exc:
                last_exc = exc
                target_client.close()
        print(
            f"[worker_py] failed to report task={task.get('task_id')} type={task.get('type')}: {last_exc}",
            file=sys.stderr,
            flush=True,
        )

    def run_once(self, *, async_dispatch: bool = False) -> int:
        payload = {
            "timeout_s": self.poll_timeout_s,
            "metrics": read_host_metrics(include_gpu=False),
            "active_jobs": self._active_job_summaries(),
        }
        status, data = self.client.post_json("/api/v1/worker/poll", payload, token=self.token)
        if status == 401:
            raise PermissionError("worker token rejected/revoked (401)")
        if status != 200:
            raise RuntimeError(f"poll failed status={status}: {data}")
        tasks = data.get("tasks") or []
        if async_dispatch:
            res_client = self._result_clients[self._hub_index]
            for task in tasks:
                self._task_pool.submit(self._run_and_report, task, client=res_client)
        else:
            for task in tasks:
                self._run_and_report(task, client=self.client)
        return len(tasks)

    def _maybe_failback_to_primary(self) -> bool:
        """When connected to a standby Hub (hub_index > 0), probe Hub 0 and fail back if healthy."""
        if self._hub_index == 0 or len(self._clients) <= 1:
            return False
        primary_client = self._result_clients[0]
        try:
            payload = {
                "tier": self.tier,
                "policy_mode": self.policy_mode,
                "role": self.role,
                "capabilities": [],
                "named_tasks": sorted(self.named_tasks),
                "metrics": read_host_metrics(include_gpu=False),
                "active_jobs": self._active_job_summaries(),
            }
            status, _ = primary_client.post_json("/api/v1/worker/register", payload, token=self.token)
            if status == 200:
                self._clients[self._hub_index].close()
                self._hub_index = 0
                return True
        except Exception:
            primary_client.close()
        return False

    def run_forever(self, stop_event: threading.Event | None = None, *, primary_probe_interval_s: float = 60.0) -> None:
        stop = stop_event or threading.Event()
        backoff = 0.5
        registered = False
        fail_streak = 0
        last_primary_probe = time.monotonic()
        try:
            while not stop.is_set():
                if (
                    self._hub_index > 0
                    and len(self._clients) > 1
                    and (time.monotonic() - last_primary_probe) >= primary_probe_interval_s
                ):
                    last_primary_probe = time.monotonic()
                    if self._maybe_failback_to_primary():
                        registered = False
                        backoff = 0.5
                        fail_streak = 0
                try:
                    if not registered:
                        self.register()
                        registered = True
                    self.run_once(async_dispatch=True)
                    backoff = 0.5
                    fail_streak = 0
                except PermissionError:
                    break
                except Exception:
                    registered = False
                    fail_streak += 1
                    if len(self._clients) > 1:
                        self._rotate_hub()
                        if self._hub_index > 0:
                            last_primary_probe = time.monotonic()
                        if fail_streak < len(self._clients):
                            continue
                    if stop.wait(backoff):
                        break
                    backoff = min(backoff * 2.0, 10.0)
        finally:
            self.close()

    def close(self) -> None:
        self._task_pool.shutdown(wait=False, cancel_futures=True)
        for c in self._clients:
            c.close()
        for c in self._result_clients:
            c.close()
        with self._job_lock:
            self.jobs.close("worker_shutdown")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Wagtail Tier-1/2 Python Worker")
    parser.add_argument("--server", help="Single control plane URL")
    parser.add_argument("--servers", help="Comma-separated control plane URLs for active-standby failover")
    parser.add_argument("--worker-id", required=True)
    parser.add_argument("--token-file", required=True)
    parser.add_argument("--ca-cert", help="Optional PEM CA certificate path for HTTPS pinning")
    parser.add_argument("--config", help="JSON config file with policy_mode, named_tasks, allowed_roots, workspace_dir")
    parser.add_argument("--tier", choices=("tier1", "tier2"), default="tier1")
    parser.add_argument("--allow-insecure-loopback", action="store_true")
    args = parser.parse_args(argv)

    cfg = {}
    if args.config:
        cfg = json.loads(pathlib.Path(args.config).read_text(encoding="utf-8"))

    urls: list[str] = []
    if args.servers:
        urls = [u.strip() for u in args.servers.split(",") if u.strip()]
    elif cfg.get("servers"):
        urls = [str(u).strip() for u in cfg["servers"] if str(u).strip()]
    elif args.server:
        urls = [args.server]
    if not urls:
        parser.error("either --servers, --server, or config.servers is required")

    worker = PythonWorker(
        server_urls=urls,
        worker_id=args.worker_id,
        token=load_token_file(args.token_file),
        tier=args.tier,
        policy_mode=cfg.get("policy_mode", "observe_only"),
        role=cfg.get("role", ""),
        named_tasks=cfg.get("named_tasks"),
        allowed_roots=cfg.get("allowed_roots"),
        workspace_dir=cfg.get("workspace_dir", "."),
        ring_bytes=int(cfg.get("ring_bytes", DEFAULT_RING_BYTES)),
        max_jobs=int(cfg.get("max_jobs", 4)),
        poll_timeout_s=int(cfg.get("poll_timeout_s", DEFAULT_POLL_TIMEOUT_S)),
        allow_insecure_http=args.allow_insecure_loopback or bool(cfg.get("allow_insecure_loopback", False)),
        ca_cert=args.ca_cert or cfg.get("ca_cert"),
        enable_tmux=cfg.get("enable_tmux"),
        transcript_roots=cfg.get("transcript_roots"),
    )
    stop_ev = threading.Event()
    try:
        worker.run_forever(stop_ev)
    except KeyboardInterrupt:
        stop_ev.set()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

"""Tier-1/2 zero-fork Keep-Alive Python worker reusing nano-agent JobManager."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import http.client
import json
import os
import pathlib
import re
import shutil
import ssl
import subprocess
import sys
import threading
import time
import urllib.parse

ROOT_DIR = pathlib.Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from jobs import JobManager  # noqa: E402
from .protocol import (  # noqa: E402
    DEFAULT_POLL_TIMEOUT_S,
    DEFAULT_RING_BYTES,
    MAX_LOG_READ_BYTES,
    load_token_file,
    read_host_metrics,
    validate_server_url,
)
from .ring_buffer import RingBuffer  # noqa: E402

_BLOCKED_BASENAMES = frozenset({
    ".env",
    "id_rsa",
    "id_ed25519",
    "plugin-auth.json",
    "logins.json",
    "logins.json.bak",
    "admin.token",
    "ca.key",
    "owner.passphrase",
    "owner_passphrase.hash",
})
_SKIP_DIR_NAMES = frozenset({".git", "node_modules", "__pycache__", "target", ".venv", ".ssh"})
_DANGEROUS_SHELL_RES = (
    re.compile(r"(?:^|\s|;|&&|\|\|)rm\s+-[a-zA-Z]*[rR][a-zA-Z]*f?\s+(?:/(?:\s|$|[;*])|/\*|~(?:/|\s|$)|\$HOME\b)"),
    re.compile(r"\bmkfs(?:\.[a-z0-9]+)?\b"),
    re.compile(r"\b(?:shutdown|reboot|poweroff|halt)\b"),
    re.compile(r"\bdd\b[^\n]*\bof=/dev/"),
    re.compile(r":\s*\(\s*\)\s*\{"),
    re.compile(r"(?:\.ssh/id_|\bowner\.passphrase\b|\badmin\.token\b|\bca\.key\b)"),
)


def _resolve_http_proxy(scheme: str, host: str, proxy_url: str | None = None) -> tuple[str, int] | None:
    """Resolve an HTTP CONNECT proxy (host, port) for non-loopback HTTPS targets."""
    if scheme != "https":
        return None
    norm_host = host.strip().lower().strip("[]")
    if norm_host in ("127.0.0.1", "localhost", "::1"):
        return None
    no_proxy = os.environ.get("NO_PROXY") or os.environ.get("no_proxy") or ""
    for entry in (e.strip().lower() for e in no_proxy.split(",") if e.strip()):
        if entry == "*" or norm_host == entry or (entry.startswith(".") and norm_host.endswith(entry)):
            return None
    raw = proxy_url
    if raw is None:
        raw = (
            os.environ.get("HTTPS_PROXY")
            or os.environ.get("https_proxy")
            or os.environ.get("HTTP_PROXY")
            or os.environ.get("http_proxy")
            or ""
        ).strip()
    if not raw:
        return None
    parsed = urllib.parse.urlparse(raw if "://" in raw else f"http://{raw}")
    if parsed.scheme.lower() != "http" or not parsed.hostname:
        return None
    return parsed.hostname, int(parsed.port or 8080)


class PersistentHTTPClient:
    """Single-connection HTTP(S) Keep-Alive client with strict TLS, optional HTTP CONNECT proxy, and zero forks."""

    def __init__(
        self,
        base_url: str,
        *,
        timeout_s: float = 35.0,
        allow_insecure_http: bool = False,
        ca_cert: str | pathlib.Path | None = None,
        proxy_url: str | None = None,
    ):
        scheme, host, port, base_path = validate_server_url(base_url, allow_insecure_http=allow_insecure_http)
        self.scheme = scheme
        self.host = host
        self.port = port
        self.base_path = base_path
        self.timeout_s = timeout_s
        self._proxy = _resolve_http_proxy(scheme, host, proxy_url=proxy_url)
        if scheme == "https":
            self._ssl_ctx = ssl.create_default_context(cafile=str(ca_cert)) if ca_cert else ssl.create_default_context()
        else:
            self._ssl_ctx = None
        self._conn: http.client.HTTPConnection | None = None
        self._lock = threading.Lock()

    def _connect(self, *, use_proxy: bool = True) -> http.client.HTTPConnection:
        if self.scheme == "https":
            if use_proxy and self._proxy is not None:
                proxy_host, proxy_port = self._proxy
                conn = http.client.HTTPSConnection(
                    proxy_host, proxy_port, timeout=self.timeout_s, context=self._ssl_ctx
                )
                conn.set_tunnel(self.host, self.port)
                return conn
            return http.client.HTTPSConnection(
                self.host, self.port, timeout=self.timeout_s, context=self._ssl_ctx
            )
        return http.client.HTTPConnection(self.host, self.port, timeout=self.timeout_s)

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                try:
                    self._conn.close()
                except Exception:
                    pass
                self._conn = None

    def post_json(self, path: str, payload: dict, *, token: str) -> tuple[int, dict]:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        full_path = f"{self.base_path}{path}"
        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {token}",
            "Connection": "keep-alive",
        }
        with self._lock:
            last_err: Exception | None = None
            attempts = [True, False] if self._proxy is not None else [False, False]
            for use_proxy in attempts:
                if self._conn is None:
                    self._conn = self._connect(use_proxy=use_proxy)
                try:
                    self._conn.request("POST", full_path, body=body, headers=headers)
                    resp = self._conn.getresponse()
                    raw = resp.read()
                    parsed = json.loads(raw.decode("utf-8")) if raw else {}
                    return resp.status, parsed
                except (http.client.HTTPException, OSError, TimeoutError, json.JSONDecodeError) as exc:
                    last_err = exc
                    try:
                        self._conn.close()
                    except Exception:
                        pass
                    self._conn = None
            assert last_err is not None
            raise last_err


class PythonWorker:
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
                timeout_s=15.0,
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
        self._rings: dict[str, RingBuffer] = {}
        self._file_pos: dict[str, int] = {}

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

    def _assert_safe_parts(self, parts: tuple[str, ...]) -> None:
        if any(p == ".." for p in parts):
            raise ValueError("path traversal rejected")
        if ".ssh" in parts or (parts and (parts[-1] in _BLOCKED_BASENAMES or parts[-1].startswith(".env."))):
            raise PermissionError("policy_denied: sensitive filename blocked")

    def _safe_resolve_target(
        self,
        raw_path: str,
        *,
        allow_dir: bool = False,
        allow_file: bool = True,
    ) -> pathlib.Path:
        if not self.allowed_roots:
            raise PermissionError("policy_denied: filesystem access disabled (no allowed_roots)")
        if not raw_path or "\x00" in raw_path:
            raise ValueError("invalid path")

        posix = pathlib.PurePosixPath(raw_path)
        self._assert_safe_parts(posix.parts)

        if raw_path.startswith("/"):
            norm = pathlib.Path(os.path.normpath(raw_path))
            for root in self.allowed_roots:
                if norm != root and root not in norm.parents:
                    continue
                rel_parts = norm.relative_to(root).parts
                self._assert_safe_parts(rel_parts)
                candidate = root
                symlink_found = False
                for part in rel_parts:
                    candidate = candidate / part
                    if candidate.is_symlink():
                        symlink_found = True
                        break
                if symlink_found:
                    raise PermissionError("policy_denied: symlinks are rejected")
                if not candidate.exists():
                    continue
                resolved = candidate.resolve(strict=True)
                if resolved != root and root not in resolved.parents:
                    raise PermissionError("policy_denied: path outside allowed root")
                if (allow_file and resolved.is_file()) or (allow_dir and resolved.is_dir()):
                    return resolved
            raise FileNotFoundError(f"path not found or outside allowed_roots: {raw_path}")

        parts = posix.parts
        if not parts or any(p in ("", ".") for p in parts):
            raise ValueError("path traversal rejected")

        for root in self.allowed_roots:
            candidate = root
            symlink_found = False
            for part in parts:
                candidate = candidate / part
                if candidate.is_symlink():
                    symlink_found = True
                    break
            if symlink_found:
                raise PermissionError("policy_denied: symlinks are rejected")
            if not candidate.exists():
                continue
            resolved = candidate.resolve(strict=True)
            if resolved != root and root not in resolved.parents:
                raise PermissionError("policy_denied: path outside allowed root")
            if (allow_file and resolved.is_file()) or (allow_dir and resolved.is_dir()):
                return resolved
        raise FileNotFoundError(f"file not found in allowed_roots: {raw_path}")

    def _safe_read_file(self, rel_path: str, max_bytes: int) -> dict:
        resolved = self._safe_resolve_target(rel_path, allow_dir=False, allow_file=True)
        limit = min(int(max_bytes), MAX_LOG_READ_BYTES)
        with resolved.open("rb") as fh:
            raw = fh.read(limit + 1)
        truncated = len(raw) > limit
        content = raw[:limit].decode("utf-8", errors="replace")
        return {"path": rel_path, "resolved_path": str(resolved), "content": content, "truncated": truncated}

    def _resolve_scan_roots(self, path: str) -> list[pathlib.Path]:
        if not self.allowed_roots:
            raise PermissionError("policy_denied: filesystem access disabled (no allowed_roots)")
        clean = (path or ".").strip()
        if clean in ("", "."):
            return [r for r in self.allowed_roots if r.exists()]
        target = self._safe_resolve_target(clean, allow_dir=True, allow_file=True)
        return [target]

    def _safe_list_files(self, path: str, max_entries: int, max_depth: int) -> dict:
        roots = self._resolve_scan_roots(path)
        entries: list[str] = []
        truncated = False

        def walk(dir_path: pathlib.Path, prefix: str, depth: int) -> None:
            nonlocal truncated
            if truncated or depth > max_depth:
                return
            try:
                children = sorted(dir_path.iterdir(), key=lambda p: (not p.is_dir(), p.name))
            except OSError:
                return
            for child in children:
                if child.is_symlink() or child.name in _SKIP_DIR_NAMES or child.name in _BLOCKED_BASENAMES or child.name.startswith(".env."):
                    continue
                is_dir = child.is_dir()
                label = f"{prefix}/{child.name}/" if is_dir else f"{prefix}/{child.name}"
                entries.append(label)
                if len(entries) >= max_entries:
                    truncated = True
                    return
                if is_dir and depth < max_depth:
                    walk(child, f"{prefix}/{child.name}", depth + 1)

        for root in roots:
            if truncated:
                break
            if root.is_file():
                entries.append(str(root))
                if len(entries) >= max_entries:
                    truncated = True
            elif root.is_dir():
                walk(root, str(root), 1)
        return {"roots": [str(r) for r in roots], "entries": entries, "truncated": truncated}

    def _safe_grep_files(
        self,
        pattern: str,
        path: str,
        max_matches: int,
        timeout_s: float = 5.0,
    ) -> dict:
        roots = self._resolve_scan_roots(path)
        matches: list[dict] = []
        truncated = False
        timed_out = False

        # Prefer ripgrep (fast, respects .gitignore) with a hard wall-clock timeout
        rg_bin = shutil.which("rg")
        if rg_bin and roots:
            cmd = [
                rg_bin,
                "--no-heading",
                "--line-number",
                "--with-filename",
                "--ignore-case",
                "--max-filesize",
                "1M",
                "--glob",
                "!.env",
                "--glob",
                "!.env.*",
                "--glob",
                "!.ssh/**",
                "--glob",
                "!*.pem",
                "--glob",
                "!*.key",
                "--glob",
                "!*admin.token",
                "--",
                pattern,
                *[str(r) for r in roots],
            ]
            raw_out = ""
            try:
                proc = subprocess.run(
                    cmd,
                    capture_output=True,
                    text=True,
                    timeout=max(1.0, float(timeout_s)),
                )
                raw_out = proc.stdout or ""
            except subprocess.TimeoutExpired as exc:
                timed_out = True
                truncated = True
                out_part = exc.stdout
                if isinstance(out_part, bytes):
                    raw_out = out_part.decode("utf-8", errors="replace")
                elif isinstance(out_part, str):
                    raw_out = out_part
            except OSError:
                rg_bin = None

            if rg_bin:
                for line in raw_out.splitlines():
                    parts = line.split(":", 2)
                    if len(parts) < 3:
                        continue
                    fstr, lno_s, text = parts
                    fpath = pathlib.Path(fstr)
                    if fpath.is_symlink() or fpath.name in _BLOCKED_BASENAMES or fpath.name.startswith(".env."):
                        continue
                    try:
                        lno = int(lno_s)
                    except ValueError:
                        continue
                    matches.append({"file": fstr, "line": lno, "text": text[:300]})
                    if len(matches) >= max_matches:
                        truncated = True
                        break
                return {
                    "pattern": pattern,
                    "matches": matches,
                    "truncated": truncated,
                    "timed_out": timed_out,
                    "engine": "rg",
                }

        # Pure-Python fallback with hard monotonic deadline
        deadline = time.monotonic() + max(1.0, float(timeout_s))
        try:
            rx = re.compile(pattern, re.IGNORECASE)
        except re.error:
            rx = re.compile(re.escape(pattern), re.IGNORECASE)

        def scan_file(fpath: pathlib.Path) -> None:
            nonlocal truncated, timed_out
            if truncated:
                return
            if time.monotonic() >= deadline:
                truncated = True
                timed_out = True
                return
            if fpath.is_symlink() or fpath.name in _BLOCKED_BASENAMES or fpath.name.startswith(".env."):
                return
            try:
                if fpath.stat().st_size > 1024 * 1024:
                    return
                raw = fpath.read_bytes()
            except OSError:
                return
            if b"\x00" in raw[:1024]:
                return
            for lineno, line in enumerate(raw.decode("utf-8", errors="replace").splitlines(), 1):
                if rx.search(line):
                    matches.append({"file": str(fpath), "line": lineno, "text": line[:300]})
                    if len(matches) >= max_matches:
                        truncated = True
                        return

        def walk_grep(dir_path: pathlib.Path) -> None:
            nonlocal truncated, timed_out
            if truncated:
                return
            if time.monotonic() >= deadline:
                truncated = True
                timed_out = True
                return
            try:
                children = sorted(dir_path.iterdir(), key=lambda p: p.name)
            except OSError:
                return
            for child in children:
                if truncated:
                    return
                if child.is_symlink() or child.name in _SKIP_DIR_NAMES:
                    continue
                if child.is_dir():
                    walk_grep(child)
                elif child.is_file():
                    scan_file(child)

        for root in roots:
            if truncated:
                break
            if root.is_file():
                scan_file(root)
            elif root.is_dir():
                walk_grep(root)

        return {
            "pattern": pattern,
            "matches": matches,
            "truncated": truncated,
            "timed_out": timed_out,
            "engine": "python",
        }

    def _safe_shell_exec(
        self,
        command: str,
        cwd: str | None,
        timeout_s: int,
        max_bytes: int,
    ) -> dict:
        if self.policy_mode != "sandbox_exec":
            raise PermissionError("policy_denied: shell_exec requires sandbox_exec policy_mode")
        for pat in _DANGEROUS_SHELL_RES:
            if pat.search(command):
                raise PermissionError("policy_denied: dangerous or secret-reading shell pattern blocked")

        if cwd:
            run_cwd = pathlib.Path(cwd).expanduser().resolve()
            if ".ssh" in run_cwd.parts:
                raise PermissionError("policy_denied: sensitive cwd blocked")
            if not run_cwd.is_dir():
                raise ValueError(f"cwd does not exist or is not a directory: {cwd}")
        else:
            run_cwd = self.workspace_dir

        bash_bin = shutil.which("bash") or "/bin/bash"
        argv = [bash_bin, "-lc", command] if pathlib.Path(bash_bin).exists() else ["/bin/sh", "-c", command]
        t0 = time.monotonic()
        timed_out = False
        try:
            proc = subprocess.run(
                argv,
                cwd=str(run_cwd),
                stdin=subprocess.DEVNULL,
                capture_output=True,
                timeout=float(timeout_s),
                check=False,
            )
            exit_code = int(proc.returncode)
            out_b = proc.stdout or b""
            err_b = proc.stderr or b""
        except subprocess.TimeoutExpired as exc:
            timed_out = True
            exit_code = -1
            out_b = exc.stdout or b""
            err_b = exc.stderr or b""

        dur_ms = round((time.monotonic() - t0) * 1000)
        limit = min(int(max_bytes), MAX_LOG_READ_BYTES)
        truncated = (len(out_b) + len(err_b)) > limit
        out_slice = out_b[:limit]
        rem = max(0, limit - len(out_slice))
        err_slice = err_b[:rem]
        return {
            "exit_code": exit_code,
            "timed_out": timed_out,
            "stdout": out_slice.decode("utf-8", errors="replace"),
            "stderr": err_slice.decode("utf-8", errors="replace"),
            "truncated": truncated,
            "cwd": str(run_cwd),
            "duration_ms": dur_ms,
        }

    def execute_task(self, task: dict) -> tuple[bool, dict | None, str]:
        ttype = task.get("type", "")
        params = task.get("params") or {}
        try:
            if ttype == "host_metrics":
                return True, read_host_metrics(include_gpu=(self.tier == "tier2")), ""

            if ttype == "read_file":
                return True, self._safe_read_file(params["path"], params.get("max_bytes", 16384)), ""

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
                    data = ring.read_from(params.get("offset", 0), params.get("max_bytes", 16384))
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

            return False, None, f"unsupported task type: {ttype}"
        except Exception as exc:
            return False, None, f"{type(exc).__name__}: {exc}"

    def register(self) -> None:
        caps = ["host_metrics", "job_status", "job_logs", "job_inspect"]
        if self.allowed_roots:
            caps.extend(["read_file", "list_files", "grep_files"])
        if self.policy_mode != "observe_only":
            caps.extend(["job_start", "job_cancel"])
        if self.policy_mode == "sandbox_exec":
            caps.append("shell_exec")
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
        ok, res, err = self.execute_task(task)
        target_client = client or self._result_clients[self._hub_index]
        try:
            target_client.post_json(
                "/api/v1/worker/result",
                {
                    "task_id": task["task_id"],
                    "ok": ok,
                    "data": res,
                    "error": err,
                    "metrics": read_host_metrics(include_gpu=False),
                },
                token=self.token,
            )
        except Exception:
            pass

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

    def run_forever(self, stop_event: threading.Event | None = None) -> None:
        stop = stop_event or threading.Event()
        backoff = 0.5
        registered = False
        fail_streak = 0
        try:
            while not stop.is_set():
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
    )
    stop_ev = threading.Event()
    try:
        worker.run_forever(stop_ev)
    except KeyboardInterrupt:
        stop_ev.set()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

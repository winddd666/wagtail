"""Safe file reading, directory listing, ripgrep search, and sandboxed shell execution mixin."""
from __future__ import annotations

import collections
import os
import pathlib
import re
import shutil
import subprocess
import threading
import time

from ..protocol import MAX_LOG_READ_BYTES
from ..ring_buffer import RingBuffer

_IDEMPOTENCY_CACHE_MAX = 256
_IDEMPOTENCY_TTL_S = 3600.0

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
_TMUX_MUTATION_SHELL_RE = re.compile(
    r"(?:^|[;&|()\s])(?:/[^\s]*/)?tmux\b[^\n;|&]*\b"
    r"(?:new-session|new-window|new|neww|split-window|splitw|send-keys|send|"
    r"kill-session|kill-pane|kill-window|kill-server|killp|killw|"
    r"source-file|source|run-shell|run|rename-session|rename-window|rename|renamew|"
    r"set-option|set-window-option|set|setw|set-hook|bind-key|bind|unbind-key|unbind|"
    r"swap-pane|swap-window|swapp|swapw|move-pane|move-window|movep|movew|"
    r"join-pane|joinp|break-pane|breakp|respawn-pane|respawn-window|respawnp|respawnw|"
    r"pipe-pane|pipep|load-buffer|paste-buffer|command-prompt|display-popup|popup)\b"
)


class FsShellWorkerMixin:
    """Read-only filesystem inspection and policy-checked shell execution."""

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

    def _validate_shell_exec(self, command: str, cwd: str | None) -> tuple[list[str], pathlib.Path]:
        if self.policy_mode != "sandbox_exec":
            raise PermissionError("policy_denied: shell_exec requires sandbox_exec policy_mode")
        for pat in _DANGEROUS_SHELL_RES:
            if pat.search(command):
                raise PermissionError("policy_denied: dangerous or secret-reading shell pattern blocked")
        if _TMUX_MUTATION_SHELL_RE.search(command):
            raise PermissionError(
                "policy_denied: mutating tmux commands in shell_exec are blocked; use HITL propose_tmux_action"
            )

        if cwd:
            run_cwd = pathlib.Path(cwd).expanduser().resolve()
            if ".ssh" in run_cwd.parts or ".gnupg" in run_cwd.parts:
                raise PermissionError("policy_denied: sensitive cwd blocked")
            if not run_cwd.is_dir():
                raise ValueError(f"cwd does not exist or is not a directory: {cwd}")
        else:
            run_cwd = self.workspace_dir

        bash_bin = shutil.which("bash") or "/bin/bash"
        argv = [bash_bin, "-lc", command] if pathlib.Path(bash_bin).exists() else ["/bin/sh", "-c", command]
        return argv, run_cwd

    def _run_persisted_shell_exec(
        self,
        command: str,
        argv: list[str],
        run_cwd: pathlib.Path,
        timeout_s: int,
        max_bytes: int,
    ) -> dict:
        t0 = time.monotonic()
        label_cmd = " ".join(command.split())[:48]
        label = f"shell:{label_cmd}" if label_cmd else "shell"
        with self._job_lock:
            job_id = self.jobs.start(argv, label=label, cwd=run_cwd)
            self._rings[job_id] = RingBuffer(self.ring_bytes)
            self._file_pos[job_id] = 0

        deadline = t0 + float(timeout_s)
        while True:
            with self._job_lock:
                self.jobs.poll()
                rec = self.jobs.records[job_id]
                status = rec["status"]
                if status != "running":
                    ring = self._sync_ring_locked(job_id)
                    snap = self.jobs.snapshot(job_id)
                    limit = min(int(max_bytes), MAX_LOG_READ_BYTES)
                    log_data = ring.read_from(0, limit)
                    dur_ms = round((time.monotonic() - t0) * 1000)
                    truncated = bool(log_data.get("dropped_bytes", 0)) or (
                        log_data.get("next_offset", 0) < log_data.get("total_bytes", 0)
                    )
                    return {
                        "exit_code": snap.get("exit_code"),
                        "timed_out": False,
                        "persisted": False,
                        "job_id": job_id,
                        "status": status,
                        "stdout": log_data.get("chunk", ""),
                        "stderr": "",
                        "truncated": truncated,
                        "cwd": str(run_cwd),
                        "duration_ms": dur_ms,
                    }
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(0.05, remaining))

        with self._job_lock:
            self.jobs.poll()
            rec = self.jobs.records[job_id]
            status = rec["status"]
            ring = self._sync_ring_locked(job_id)
            snap = self.jobs.snapshot(job_id)
            limit = min(int(max_bytes), MAX_LOG_READ_BYTES)
            log_data = ring.read_from(0, limit)
            dur_ms = round((time.monotonic() - t0) * 1000)
            truncated = bool(log_data.get("dropped_bytes", 0)) or (
                log_data.get("next_offset", 0) < log_data.get("total_bytes", 0)
            )
            still_running = status == "running"
            return {
                "exit_code": None if still_running else snap.get("exit_code"),
                "timed_out": still_running,
                "persisted": still_running,
                "job_id": job_id,
                "status": status,
                "stdout": log_data.get("chunk", ""),
                "stderr": "",
                "truncated": truncated,
                "cwd": str(run_cwd),
                "duration_ms": dur_ms,
            }

    def _safe_shell_exec(
        self,
        command: str,
        cwd: str | None,
        timeout_s: int,
        max_bytes: int,
        *,
        persist_on_timeout: bool = False,
        idempotency_key: str | None = None,
    ) -> dict:
        argv, run_cwd = self._validate_shell_exec(command, cwd)

        clean_key = (idempotency_key or "").strip() or None
        idem_lock = getattr(self, "_idem_lock", None)
        if idem_lock is None:
            idem_lock = threading.Lock()
            self._idem_lock = idem_lock
            self._idem_inflight: dict[str, threading.Event] = {}
            self._idem_cache: collections.OrderedDict[str, tuple[float, dict]] = collections.OrderedDict()

        owner_event: threading.Event | None = None
        if clean_key is not None:
            while True:
                now = time.monotonic()
                wait_ev: threading.Event | None = None
                with idem_lock:
                    # Prune all expired entries regardless of LRU order
                    expired_keys = [k for k, (ts, _) in self._idem_cache.items() if now - ts > _IDEMPOTENCY_TTL_S]
                    for k in expired_keys:
                        self._idem_cache.pop(k, None)
                    hit = self._idem_cache.get(clean_key)
                    if hit is not None:
                        ts, cached_res = hit
                        if now - ts > _IDEMPOTENCY_TTL_S:
                            self._idem_cache.pop(clean_key, None)
                            hit = None
                    if hit is not None:
                        _, cached_res = hit
                        self._idem_cache.move_to_end(clean_key)
                        out = dict(cached_res)
                        out["deduplicated"] = True
                        jid = out.get("job_id")
                        if out.get("persisted") and jid and hasattr(self, "_job_lock"):
                            with self._job_lock:
                                self.jobs.poll()
                                if jid in self.jobs.records:
                                    snap = self.jobs.snapshot(jid)
                                    out["status"] = snap.get("status")
                                    if snap.get("status") != "running":
                                        out["exit_code"] = snap.get("exit_code")
                        return out
                    wait_ev = self._idem_inflight.get(clean_key)
                    if wait_ev is None:
                        owner_event = threading.Event()
                        self._idem_inflight[clean_key] = owner_event
                        break
                wait_ev.wait(timeout=float(timeout_s) + 5.0)

        try:
            if persist_on_timeout:
                result = self._run_persisted_shell_exec(command, argv, run_cwd, timeout_s, max_bytes)
            else:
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
                result = {
                    "exit_code": exit_code,
                    "timed_out": timed_out,
                    "persisted": False,
                    "stdout": out_slice.decode("utf-8", errors="replace"),
                    "stderr": err_slice.decode("utf-8", errors="replace"),
                    "truncated": truncated,
                    "cwd": str(run_cwd),
                    "duration_ms": dur_ms,
                }

            if clean_key is not None:
                with idem_lock:
                    self._idem_cache[clean_key] = (time.monotonic(), dict(result))
                    self._idem_cache.move_to_end(clean_key)
                    while len(self._idem_cache) > _IDEMPOTENCY_CACHE_MAX:
                        self._idem_cache.popitem(last=False)
            return result
        finally:
            if clean_key is not None and owner_event is not None:
                with idem_lock:
                    self._idem_inflight.pop(clean_key, None)
                    owner_event.set()


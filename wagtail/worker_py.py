"""Tier-1/2 zero-fork Keep-Alive Python worker reusing nano-agent JobManager."""
from __future__ import annotations

import argparse
import collections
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
    TMUX_AGENT_PRESETS,
    TMUX_INTERRUPT_KEYS,
    TMUX_SESSION_RE,
    TMUX_TARGET_RE,
    load_token_file,
    normalize_tmux_agent,
    read_host_metrics,
    sanitize_git_remote_url,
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
_ANSI_ESCAPE_RE = re.compile(r"\x1b(?:\[[0-9;?]*[ -/]*[@-~]|\][^\x07\x1b]*(?:\x07|\x1b\\)|[@-Z\\-_])")
_SECRET_REDACT_RES = (
    re.compile(r"\bsk-[A-Za-z0-9_-]{20,}\b"),
    re.compile(r"\bgh[pousr]_[A-Za-z0-9]{20,}\b"),
    re.compile(r"\bgithub_pat_[A-Za-z0-9_]{20,}\b"),
    re.compile(r"\bre_[A-Za-z0-9_]{20,}\b"),
    re.compile(r"\bAIza[0-9A-Za-z_-]{30,}\b"),
    re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{20,}\b"),
)
_BEARER_REDACT_RE = re.compile(r"(?i)(\bBearer\s+)[A-Za-z0-9._~+/=-]{20,}")
_KV_SECRET_REDACT_RE = re.compile(
    r"(?i)(\b(?:api[_-]?key|access[_-]?token|auth[_-]?token|secret|password|passphrase)\s*[:=]\s*['\"]?)"
    r"[A-Za-z0-9._~+/=-]{16,}(['\"]?)"
)
_PEM_BLOCK_RE = re.compile(
    r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----"
)
_USER_REQ_TAG_RE = re.compile(r"<USER_REQUEST>\s*([\s\S]*?)\s*</USER_REQUEST>")
_DETECTED_PATH_RE = re.compile(
    r"(?:file://)?(/(?:home|Users|opt|srv|mnt|root|var|tmp|data|work)/[A-Za-z0-9._-]+(?:/[A-Za-z0-9._-]+){1,8})"
)
_IGNORED_PATH_SEGMENTS = frozenset({
    ".gemini",
    ".codex",
    ".codex-plus",
    ".claude",
    ".ssh",
    ".gnupg",
    ".cache",
    "antigravity-cli",
})
MAX_INITIAL_TRANSCRIPT_SCAN_BYTES = 4 * 1024 * 1024
MAX_TRANSCRIPT_LINE_PARSE_BYTES = 512 * 1024


def _redact_transcript_text(text: str) -> str:
    cleaned = _sanitize_terminal_text(text, strip_braille_art=False)
    cleaned = _PEM_BLOCK_RE.sub("<REDACTED_PRIVATE_KEY>", cleaned)
    cleaned = _KV_SECRET_REDACT_RE.sub(r"\1<REDACTED>\2", cleaned)
    return cleaned


def _sanitize_git_remote_url(raw_url: str) -> str:
    """Strip embedded userinfo/query credentials from git remote URLs before leaving the worker."""
    return _redact_transcript_text(sanitize_git_remote_url(raw_url))


def _inspect_git_repo(raw_path: str) -> dict | None:
    """Resolve enclosing git repository root, branch, and origin remote URL without spawning git."""
    if not raw_path:
        return None
    try:
        p = pathlib.Path(raw_path)
        if not p.exists():
            p = p.parent
        if not p.exists():
            return None
        cur = p.resolve() if p.is_dir() else p.parent.resolve()
    except OSError:
        return None

    if any(seg in _IGNORED_PATH_SEGMENTS for seg in cur.parts):
        return None

    git_root: pathlib.Path | None = None
    git_entry: pathlib.Path | None = None
    for candidate in (cur, *cur.parents):
        ge = candidate / ".git"
        try:
            if ge.exists():
                git_root = candidate
                git_entry = ge
                break
        except OSError:
            continue
    if git_root is None or git_entry is None:
        return None

    git_dir = git_entry
    common_dir = git_entry
    try:
        if git_entry.is_file():
            first = git_entry.read_text(encoding="utf-8", errors="replace").strip()
            if first.startswith("gitdir:"):
                rel_gitdir = first.split(":", 1)[1].strip()
                git_dir = (git_root / rel_gitdir).resolve()
                commondir_file = git_dir / "commondir"
                if commondir_file.is_file():
                    rel_common = commondir_file.read_text(encoding="utf-8", errors="replace").strip()
                    common_dir = (git_dir / rel_common).resolve()
                else:
                    common_dir = git_dir
    except OSError:
        return {"root": str(git_root), "branch": "", "remote_url": ""}

    branch = ""
    try:
        head_file = git_dir / "HEAD"
        if head_file.is_file():
            head = head_file.read_text(encoding="utf-8", errors="replace").strip()
            if head.startswith("ref: refs/heads/"):
                branch = head[len("ref: refs/heads/") :].strip()
            elif head.startswith("ref:"):
                branch = head.split("/")[-1].strip()
            elif len(head) >= 7:
                branch = head[:12]
    except OSError:
        pass

    remote_url = ""
    try:
        cfg_file = common_dir / "config"
        if cfg_file.is_file():
            in_origin = False
            first_remote_url = ""
            in_any_remote = False
            for raw_ln in cfg_file.read_text(encoding="utf-8", errors="replace").splitlines():
                ln = raw_ln.strip()
                if ln.startswith("[") and ln.endswith("]"):
                    sec = ln[1:-1].strip().lower()
                    in_origin = sec == 'remote "origin"'
                    in_any_remote = sec.startswith('remote "')
                    continue
                if (in_origin or in_any_remote) and "=" in ln:
                    k, v = ln.split("=", 1)
                    if k.strip().lower() == "url":
                        val = v.strip()
                        if in_origin:
                            remote_url = val
                            break
                        if not first_remote_url:
                            first_remote_url = val
            if not remote_url:
                remote_url = first_remote_url
    except OSError:
        pass

    return {
        "root": str(git_root),
        "branch": branch,
        "remote_url": _sanitize_git_remote_url(remote_url),
    }


def _fold_and_batch_dialogue_turns(
    raw_turns: list[tuple[str, str, int]],
    *,
    eof_offset: int,
    max_chars: int,
    is_cold_start: bool,
) -> tuple[str, int, int, bool]:
    """Group turns into complete units and advance byte cursor ONLY across units included in this batch."""
    blocks: list[tuple[int, str, bool]] = []
    cur_start: int | None = None
    cur_user: str | None = None
    pending_assistant: list[str] = []

    def _flush_block() -> None:
        nonlocal cur_start, cur_user
        if cur_start is None:
            return
        parts: list[str] = []
        has_u = False
        if cur_user:
            parts.append(f"[User]\n{cur_user}")
            has_u = True
        if pending_assistant:
            last = pending_assistant[-1]
            best = max(pending_assistant, key=len)
            chosen = last if len(last) >= 60 or best == last else f"{best}\n{last}"
            parts.append(f"[Assistant]\n{_redact_transcript_text(chosen)[:2400]}")
            pending_assistant.clear()
        if parts:
            blocks.append((cur_start, "\n\n".join(parts), has_u))
        cur_start = None
        cur_user = None

    for role, text, line_start in raw_turns:
        clean = (text or "").strip()
        if not clean:
            continue
        if role == "user":
            _flush_block()
            cur_start = line_start
            cur_user = _redact_transcript_text(clean)[:2400]
        else:
            if cur_start is None:
                cur_start = line_start
            pending_assistant.append(clean)
    _flush_block()

    if not blocks:
        return "", 0, eof_offset, False

    # On brand-new cold start over a massive historical transcript (> 3x batch cap),
    # fast-forward to the newest 2x window aligned on a clean block boundary.
    if is_cold_start:
        total_chars = sum(len(b[1]) + 2 for b in blocks)
        if total_chars > max_chars * 3:
            keep_budget = max_chars * 2
            kept_idx = len(blocks) - 1
            acc = 0
            while kept_idx > 0 and acc + len(blocks[kept_idx][1]) + 2 <= keep_budget:
                acc += len(blocks[kept_idx][1]) + 2
                kept_idx -= 1
            blocks = blocks[kept_idx:]

    selected_texts: list[str] = []
    user_count = 0
    used_chars = 0
    consumed_count = 0

    for idx, (_, b_text, has_u) in enumerate(blocks):
        sep_cost = 2 if selected_texts else 0
        if selected_texts and used_chars + sep_cost + len(b_text) > max_chars:
            break
        if not selected_texts and len(b_text) > max_chars:
            selected_texts.append(b_text[:max_chars])
            if has_u:
                user_count += 1
            consumed_count = 1
            break
        selected_texts.append(b_text)
        used_chars += sep_cost + len(b_text)
        if has_u:
            user_count += 1
        consumed_count = idx + 1

    if consumed_count < len(blocks):
        next_offset = blocks[consumed_count][0]
        return "\n\n".join(selected_texts), user_count, next_offset, True

    return "\n\n".join(selected_texts), user_count, eof_offset, False


def _sanitize_terminal_text(text: str, *, strip_braille_art: bool = True) -> str:
    cleaned = _ANSI_ESCAPE_RE.sub("", text or "").replace("\r\n", "\n").replace("\r", "\n")
    for pat in _SECRET_REDACT_RES:
        cleaned = pat.sub("<REDACTED>", cleaned)
    cleaned = _BEARER_REDACT_RE.sub(r"\1<REDACTED>", cleaned)
    if not strip_braille_art:
        return cleaned
    out_lines: list[str] = []
    for ln in cleaned.splitlines():
        non_space = [ch for ch in ln if not ch.isspace()]
        if len(non_space) >= 6:
            braille_n = sum(1 for ch in non_space if 0x2800 <= ord(ch) <= 0x28FF)
            if braille_n / len(non_space) >= 0.6:
                continue
        out_lines.append(ln)
    return "\n".join(out_lines)


def _detect_tui_state(text: str) -> str:
    """Classify interactive CLI agent TUI screen state (agyp / codexp / plain shell)."""
    if not text or not text.strip():
        return "empty"
    tail = "\n".join(text.splitlines()[-25:])
    low = tail.lower()
    if "update available" in low and ("esc skip" in low or "update now" in low):
        return "modal_update"
    if (
        "currently not signed in" in low
        or "select login method" in low
        or "signing in..." in low
        or "please sign in" in low
    ):
        return "modal_login"
    if "do you trust the contents of this project" in low or "trust this folder?" in low:
        return "modal_trust"
    if (
        ("↑/↓ navigate" in low and "enter confirm" in low)
        or ("allow" in low and "deny" in low and ("enter" in low or "y/n" in low))
        or ("approve" in low and "reject" in low)
    ):
        return "modal_approval"
    if "esc to interrupt" in low or "esc to cancel" in low or "thinking..." in low:
        return "running"
    if "? for shortcuts" in low or "ask codex to do anything" in low or "shift+tab to cycle" in low:
        return "idle_prompt"
    return "active"


def _detect_pane_agent(root_pid: int | None, fallback_cmd: str) -> str | None:
    """Inspect /proc descendant cmdlines/env under pane PID so bwrap/shell wrappers reveal agyp or codexp."""
    known = ("agyp", "codexp", "agy", "codex")
    fb = (fallback_cmd or "").strip().lower()
    if fb in ("agyp", "codexp"):
        return fb
    if not root_pid or root_pid <= 0 or not pathlib.Path("/proc").is_dir():
        return fb if fb in known else None
    visited: set[int] = set()
    frontier = [root_pid]
    found: str | None = fb if fb in known else None
    while frontier and len(visited) < 24:
        pid = frontier.pop(0)
        if pid in visited:
            continue
        visited.add(pid)
        try:
            raw_env = pathlib.Path(f"/proc/{pid}/environ").read_bytes().decode("utf-8", "ignore")
            if "AGYP_DESKTOP_BUS_ADDRESS=" in raw_env or "/profiles/plus/.gemini" in raw_env or "agyp-profile" in raw_env:
                return "agyp"
            if ".codex-plus" in raw_env:
                return "codexp"
        except OSError:
            pass
        try:
            raw_cmd = pathlib.Path(f"/proc/{pid}/cmdline").read_bytes().replace(b"\x00", b" ").decode("utf-8", "ignore")
            if "/profiles/plus/.gemini" in raw_cmd or "agyp-profile" in raw_cmd:
                return "agyp"
            for token in raw_cmd.split():
                base = token.rsplit("/", 1)[-1].lower()
                if base in ("agyp", "codexp"):
                    return base
                if base in known and found is None:
                    found = base
            task_dir = pathlib.Path(f"/proc/{pid}/task")
            if task_dir.is_dir():
                for child_file in task_dir.glob("*/children"):
                    for c_str in child_file.read_text(encoding="utf-8", errors="ignore").split():
                        if c_str.isdigit():
                            frontier.append(int(c_str))
        except OSError:
            continue
    return found


def _detect_git_branch(path_str: str) -> str | None:
    if not path_str:
        return None
    try:
        cur = pathlib.Path(path_str)
    except Exception:
        return None
    for _ in range(5):
        git_entry = cur / ".git"
        try:
            if git_entry.is_dir():
                head_file = git_entry / "HEAD"
            elif git_entry.is_file():
                raw_gitdir = git_entry.read_text(encoding="utf-8", errors="replace").strip()
                if not raw_gitdir.startswith("gitdir:"):
                    return None
                gdir = pathlib.Path(raw_gitdir.split(":", 1)[1].strip())
                head_file = (gdir if gdir.is_absolute() else (cur / gdir)) / "HEAD"
            else:
                head_file = None
            if head_file is not None and head_file.is_file():
                ref = head_file.read_text(encoding="utf-8", errors="replace").strip()
                if ref.startswith("ref: refs/heads/"):
                    return ref[len("ref: refs/heads/"):]
                return ref[:10] if ref else None
        except OSError:
            return None
        if cur.parent == cur:
            break
        cur = cur.parent
    return None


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
        max_idle_s: float = 45.0,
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
        self.max_idle_s = float(max_idle_s)
        self._proxy = _resolve_http_proxy(scheme, host, proxy_url=proxy_url)
        if scheme == "https":
            self._ssl_ctx = ssl.create_default_context(cafile=str(ca_cert)) if ca_cert else ssl.create_default_context()
        else:
            self._ssl_ctx = None
        self._conn: http.client.HTTPConnection | None = None
        self._last_used_mono: float = 0.0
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

    def _drop_conn_locked(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass
            self._conn = None
        self._last_used_mono = 0.0

    def close(self) -> None:
        with self._lock:
            self._drop_conn_locked()

    def post_json(self, path: str, payload: dict, *, token: str) -> tuple[int, dict]:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        full_path = f"{self.base_path}{path}"
        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {token}",
            "Connection": "keep-alive",
        }
        with self._lock:
            if self._conn is not None and (
                self.max_idle_s <= 0 or (time.monotonic() - self._last_used_mono) > self.max_idle_s
            ):
                self._drop_conn_locked()
            last_err: Exception | None = None
            if self._proxy is not None:
                attempts = [True, True, False] if self._conn is not None else [True, False]
            else:
                attempts = [False, False]
            for use_proxy in attempts:
                if self._conn is None:
                    self._conn = self._connect(use_proxy=use_proxy)
                try:
                    self._conn.request("POST", full_path, body=body, headers=headers)
                    resp = self._conn.getresponse()
                    raw = resp.read()
                    self._last_used_mono = time.monotonic()
                    parsed = json.loads(raw.decode("utf-8")) if raw else {}
                    return resp.status, parsed
                except (http.client.HTTPException, OSError, TimeoutError, json.JSONDecodeError) as exc:
                    last_err = exc
                    self._drop_conn_locked()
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

    def _require_tmux(self) -> list[str]:
        if not self.enable_tmux or self.policy_mode != "sandbox_exec":
            raise PermissionError("policy_denied: tmux operations require sandbox_exec worker with enable_tmux=True")
        tmux_bin = shutil.which("tmux")
        if not tmux_bin:
            raise RuntimeError("tmux binary is not installed on this worker")
        base = [tmux_bin]
        if self.tmux_socket:
            base.extend(["-L", self.tmux_socket, "-f", "/dev/null"])
        return base

    def _run_tmux_cmd(self, args: list[str], *, timeout_s: float = 5.0) -> subprocess.CompletedProcess[str]:
        base = self._require_tmux()
        return subprocess.run(
            [*base, *args],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout_s,
            check=False,
        )

    @staticmethod
    def _is_no_tmux_server(stderr_text: str) -> bool:
        low = (stderr_text or "").lower()
        return (
            "no server running" in low
            or "error connecting to" in low
            or "no current client" in low
        )

    def _tmux_list(self, session: str | None = None) -> dict:
        fmt = (
            "#{session_name}\t#{window_index}\t#{window_name}\t#{pane_index}\t#{pane_id}\t"
            "#{pane_active}\t#{window_active}\t#{session_attached}\t#{pane_pid}\t"
            "#{pane_width}x#{pane_height}\t#{window_activity}\t#{pane_current_command}\t#{pane_current_path}"
        )
        if session is not None:
            clean_sess = session.strip()
            if not TMUX_SESSION_RE.fullmatch(clean_sess):
                raise ValueError(f"invalid tmux session name: {session!r}")
            args = ["list-panes", "-s", "-t", f"={clean_sess}", "-F", fmt]
        else:
            args = ["list-panes", "-a", "-F", fmt]
        proc = self._run_tmux_cmd(args)
        if proc.returncode != 0:
            err = (proc.stderr or proc.stdout or "").strip()
            if self._is_no_tmux_server(err):
                return {"running": False, "panes": []}
            if session is not None and "can't find session" in err.lower():
                return {"running": True, "session": session.strip(), "panes": []}
            raise RuntimeError(f"tmux list-panes failed: {err[:240]}")

        panes: list[dict] = []
        sessions_seen: set[str] = set()
        for line in (proc.stdout or "").splitlines():
            parts = line.split("\t", 12)
            if len(parts) < 13:
                continue
            (
                sname,
                widx_s,
                wname,
                pidx_s,
                pid_tag,
                p_active_s,
                w_active_s,
                attached_s,
                os_pid_s,
                geom,
                activity_s,
                cmd_name,
                cur_path,
            ) = parts
            sessions_seen.add(sname)
            try:
                widx = int(widx_s)
            except ValueError:
                widx = 0
            try:
                pidx = int(pidx_s)
            except ValueError:
                pidx = 0
            os_pid = int(os_pid_s) if os_pid_s.isdigit() else None
            panes.append({
                "target": f"{sname}:{widx}.{pidx}",
                "pane_id": pid_tag,
                "session": sname,
                "window_index": widx,
                "window_name": wname,
                "pane_index": pidx,
                "active": (p_active_s == "1" and w_active_s == "1"),
                "attached": int(attached_s) if attached_s.isdigit() else 0,
                "pid": os_pid,
                "size": geom,
                "last_activity": int(activity_s) if activity_s.isdigit() else None,
                "command": cmd_name,
                "agent": _detect_pane_agent(os_pid, cmd_name),
                "cwd": cur_path,
                "git_branch": _detect_git_branch(cur_path),
            })
        return {
            "running": True,
            "session_count": len(sessions_seen),
            "pane_count": len(panes),
            "panes": panes,
        }

    def _tmux_capture(self, target: str, lines: int = 80, max_bytes: int = 12288) -> dict:
        clean_target = (target or "").strip()
        if not TMUX_TARGET_RE.fullmatch(clean_target):
            raise ValueError(f"invalid tmux target: {target!r}")
        line_count = max(1, min(400, int(lines)))
        byte_cap = max(256, min(32768, int(max_bytes)))
        proc = self._run_tmux_cmd(["capture-pane", "-p", "-J", "-S", f"-{line_count}", "-t", clean_target])
        if proc.returncode != 0:
            err = (proc.stderr or proc.stdout or "").strip()
            raise RuntimeError(f"tmux capture-pane ({clean_target}) failed: {err[:240]}")

        sanitized = _sanitize_terminal_text(proc.stdout or "")
        # Trim trailing blank lines that empty tmux rows produce
        stripped_lines = sanitized.splitlines()
        while stripped_lines and not stripped_lines[-1].strip():
            stripped_lines.pop()
        joined = "\n".join(stripped_lines)
        encoded = joined.encode("utf-8")
        truncated = len(encoded) > byte_cap
        if truncated:
            tail_text = encoded[-byte_cap:].decode("utf-8", errors="ignore")
            nl_idx = tail_text.find("\n")
            if 0 <= nl_idx < 120:
                tail_text = tail_text[nl_idx + 1:]
            joined = tail_text
        return {
            "target": clean_target,
            "lines_requested": line_count,
            "truncated": truncated,
            "tui_state": _detect_tui_state(joined),
            "content": joined,
        }

    def _resolve_tmux_cwd(self, cwd: str | None) -> pathlib.Path:
        if cwd and cwd.strip():
            raw_p = pathlib.Path(cwd.strip()).expanduser()
            run_cwd = (raw_p if raw_p.is_absolute() else (self.workspace_dir / raw_p)).resolve()
        else:
            run_cwd = self.workspace_dir
        if ".ssh" in run_cwd.parts or ".gnupg" in run_cwd.parts:
            raise PermissionError("policy_denied: sensitive cwd blocked")
        if not run_cwd.is_dir():
            raise ValueError(f"cwd does not exist or is not a directory: {cwd}")
        return run_cwd

    @staticmethod
    def _resolve_agent_command(agent: str) -> tuple[str, str]:
        clean_a = normalize_tmux_agent(agent)
        found = shutil.which(clean_a)
        if not found:
            for cand in (
                pathlib.Path.home() / ".local" / "bin" / clean_a,
                pathlib.Path.home() / ".npm-global" / "bin" / clean_a,
            ):
                if cand.is_file() and os.access(cand, os.X_OK):
                    found = str(cand)
                    break
        if not found:
            # Support interactive shell functions/wrappers (e.g. codexp() in ~/.zshrc)
            user_shell = os.environ.get("SHELL") or shutil.which("zsh") or shutil.which("bash") or "/bin/sh"
            try:
                chk = subprocess.run(
                    [user_shell, "-ic", f"command -v {clean_a}"],
                    stdin=subprocess.DEVNULL,
                    capture_output=True,
                    text=True,
                    timeout=3.0,
                    check=False,
                )
                if chk.returncode == 0 and (chk.stdout or "").strip():
                    found = clean_a
            except Exception:
                found = None
        if not found:
            raise FileNotFoundError(
                f"CLI agent preset {clean_a!r} not found in PATH, ~/.local/bin, or interactive shell functions"
            )
        if clean_a == "codexp":
            return clean_a, f"{found} -c check_for_update_on_startup=false"
        return clean_a, found

    def _safe_capture_preview(self, target: str, *, lines: int = 36, max_bytes: int = 6144) -> dict:
        try:
            snap = self._tmux_capture(target, lines=lines, max_bytes=max_bytes)
            return {"tui_state": snap["tui_state"], "preview": snap["content"], "preview_error": None}
        except Exception as exc:
            return {"tui_state": "closed", "preview": "", "preview_error": str(exc)[:180]}

    def _tmux_new(
        self,
        session: str,
        command: str | None = None,
        cwd: str | None = None,
        window_name: str | None = None,
        agent: str | None = None,
        prompt: str | None = None,
    ) -> dict:
        clean_sess = (session or "").strip()
        if not TMUX_SESSION_RE.fullmatch(clean_sess):
            raise ValueError(f"invalid tmux session name: {session!r}")
        if agent and command:
            raise ValueError("tmux_new cannot specify both agent preset and raw command")
        norm_agent: str | None = None
        if agent:
            norm_agent, eff_cmd = self._resolve_agent_command(agent)
        else:
            eff_cmd = command
        if eff_cmd:
            if "\r" in eff_cmd or "\n" in eff_cmd or "\x00" in eff_cmd:
                raise ValueError("tmux_new command must be single-line")
            for pat in _DANGEROUS_SHELL_RES:
                if pat.search(eff_cmd):
                    raise PermissionError("policy_denied: dangerous or secret-reading shell pattern blocked")
        clean_prompt = (prompt or "").strip() or None
        if clean_prompt:
            if not norm_agent:
                raise ValueError("tmux_new prompt requires an agent preset")
            if "\r" in clean_prompt or "\n" in clean_prompt or "\x00" in clean_prompt:
                raise ValueError("tmux_new prompt must be single-line")
            for pat in _DANGEROUS_SHELL_RES:
                if pat.search(clean_prompt):
                    raise PermissionError("policy_denied: dangerous or secret-reading shell pattern blocked")
        run_cwd = self._resolve_tmux_cwd(cwd)

        prompt_sent = False
        with self._tmux_lock:
            chk = self._run_tmux_cmd(["has-session", "-t", f"={clean_sess}"])
            if chk.returncode == 0:
                raise ValueError(f"tmux session already exists: {clean_sess}")

            # Use 120x36 detached viewport and -P -F so new-session atomically reports the created pane target
            new_args = [
                "new-session",
                "-d",
                "-P",
                "-F",
                "#{session_name}:#{window_index}.#{pane_index}",
                "-x",
                "120",
                "-y",
                "36",
                "-s",
                clean_sess,
                "-c",
                str(run_cwd),
            ]
            if window_name and window_name.strip():
                clean_win = window_name.strip()
                if not TMUX_SESSION_RE.fullmatch(clean_win):
                    raise ValueError(f"invalid window_name: {window_name!r}")
                new_args.extend(["-n", clean_win])
            proc = self._run_tmux_cmd(new_args)
            if proc.returncode != 0:
                err = (proc.stderr or proc.stdout or "").strip()
                if "duplicate session" in err.lower():
                    raise ValueError(f"tmux session already exists: {clean_sess}")
                raise RuntimeError(f"tmux new-session failed: {err[:240]}")

            printed_target = (proc.stdout or "").strip().splitlines()[0].strip() if (proc.stdout or "").strip() else ""
            if printed_target and TMUX_TARGET_RE.fullmatch(printed_target):
                first_target = printed_target
            else:
                try:
                    pane_info = self._tmux_list(session=clean_sess)
                    first_target = (
                        pane_info["panes"][0]["target"]
                        if pane_info.get("panes")
                        else f"{clean_sess}:0.0"
                    )
                except Exception:
                    first_target = f"{clean_sess}:0.0"
            startup_error: str | None = None
            if eff_cmd and eff_cmd.strip():
                try:
                    if norm_agent:
                        time.sleep(0.3)
                    self._tmux_send_unlocked(first_target, eff_cmd.strip(), press_enter=True)
                    if norm_agent:
                        # Wait for TUI startup and automatically clear update/trust modals on the owner-approved cwd
                        cleared_update = False
                        cleared_trust = False
                        for _ in range(12):
                            time.sleep(0.35)
                            probe = self._safe_capture_preview(first_target, lines=36, max_bytes=6144)
                            p_state = probe["tui_state"]
                            if p_state == "modal_update" and not cleared_update:
                                self._run_tmux_cmd(["send-keys", "-t", first_target, "Escape"])
                                cleared_update = True
                                continue
                            if p_state == "modal_trust" and not cleared_trust:
                                self._run_tmux_cmd(["send-keys", "-t", first_target, "Enter"])
                                cleared_trust = True
                                continue
                            if p_state in ("idle_prompt", "modal_login", "modal_approval", "closed"):
                                break
                        if clean_prompt:
                            probe = self._safe_capture_preview(first_target, lines=36, max_bytes=6144)
                            if probe["tui_state"] not in ("modal_login", "modal_trust", "modal_update", "modal_approval", "closed"):
                                time.sleep(0.15)
                                self._tmux_send_unlocked(first_target, clean_prompt, press_enter=True)
                                prompt_sent = True
                                time.sleep(0.45)
                except Exception as exc:
                    startup_error = str(exc)[:240]
            else:
                time.sleep(0.1)
            snap = self._safe_capture_preview(first_target, lines=36, max_bytes=6144)
        out = {
            "created": True,
            "session": clean_sess,
            "target": first_target,
            "cwd": str(run_cwd),
            "agent": norm_agent,
            "command": eff_cmd.strip() if eff_cmd else None,
            "prompt_sent": prompt_sent,
            "tui_state": snap["tui_state"],
            "preview": snap["content"] if "content" in snap else snap["preview"],
        }
        if startup_error:
            out["startup_error"] = startup_error
        if snap["preview_error"]:
            out["preview_error"] = snap["preview_error"]
        return out

    def _tmux_send_unlocked(self, clean_target: str, text: str, *, press_enter: bool = True) -> None:
        p1 = self._run_tmux_cmd(["send-keys", "-t", clean_target, "-l", "--", text])
        if p1.returncode != 0:
            err = (p1.stderr or p1.stdout or "").strip()
            raise RuntimeError(f"tmux send-keys ({clean_target}) failed: {err[:240]}")
        if press_enter:
            # 120ms pause prevents Ink/Crossterm/Ratatui TUIs (agyp/codexp) from treating text+CR as multiline paste
            time.sleep(0.12)
            p2 = self._run_tmux_cmd(["send-keys", "-t", clean_target, "Enter"])
            if p2.returncode != 0:
                err = (p2.stderr or p2.stdout or "").strip()
                raise RuntimeError(f"tmux send-keys Enter ({clean_target}) failed: {err[:240]}")

    def _tmux_send(self, target: str, text: str, press_enter: bool = True) -> dict:
        clean_target = (target or "").strip()
        if not TMUX_TARGET_RE.fullmatch(clean_target):
            raise ValueError(f"invalid tmux target: {target!r}")
        if not text or "\r" in text or "\n" in text or "\x00" in text:
            raise ValueError("tmux_send text must be a non-empty single-line string")
        for pat in _DANGEROUS_SHELL_RES:
            if pat.search(text):
                raise PermissionError("policy_denied: dangerous or secret-reading shell pattern blocked")

        with self._tmux_lock:
            self._tmux_send_unlocked(clean_target, text, press_enter=press_enter)
            time.sleep(0.25)
            snap = self._safe_capture_preview(clean_target, lines=36, max_bytes=6144)
        out = {
            "sent": True,
            "target": clean_target,
            "press_enter": bool(press_enter),
            "tui_state": snap["tui_state"],
            "preview": snap["preview"],
        }
        if snap["preview_error"]:
            out["preview_error"] = snap["preview_error"]
        return out

    def _tmux_interrupt(self, target: str, key: str = "C-c") -> dict:
        clean_target = (target or "").strip()
        if not TMUX_TARGET_RE.fullmatch(clean_target):
            raise ValueError(f"invalid tmux target: {target!r}")
        clean_key = (key or "C-c").strip()
        if clean_key not in TMUX_INTERRUPT_KEYS:
            raise ValueError(f"unsupported interrupt key: {key!r}")
        with self._tmux_lock:
            proc = self._run_tmux_cmd(["send-keys", "-t", clean_target, clean_key])
            if proc.returncode != 0:
                err = (proc.stderr or proc.stdout or "").strip()
                raise RuntimeError(f"tmux interrupt ({clean_target}) failed: {err[:240]}")
            time.sleep(0.35)
            snap = self._safe_capture_preview(clean_target, lines=36, max_bytes=6144)
        out = {
            "interrupted": True,
            "target": clean_target,
            "key": clean_key,
            "tui_state": snap["tui_state"],
            "preview": snap["preview"],
        }
        if snap["preview_error"]:
            out["preview_error"] = snap["preview_error"]
        return out

    def _tmux_kill(self, target: str, scope: str = "session") -> dict:
        clean_target = (target or "").strip()
        if not TMUX_TARGET_RE.fullmatch(clean_target):
            raise ValueError(f"invalid tmux target: {target!r}")
        clean_scope = (scope or "session").strip()
        with self._tmux_lock:
            if clean_scope == "pane":
                proc = self._run_tmux_cmd(["kill-pane", "-t", clean_target])
            elif clean_scope == "session":
                if not TMUX_SESSION_RE.fullmatch(clean_target):
                    raise ValueError("tmux_kill with scope='session' requires a plain session name")
                proc = self._run_tmux_cmd(["kill-session", "-t", f"={clean_target}"])
            else:
                raise ValueError(f"invalid tmux_kill scope: {scope!r}")
            if proc.returncode != 0:
                err = (proc.stderr or proc.stdout or "").strip()
                raise RuntimeError(f"tmux kill-{clean_scope} ({clean_target}) failed: {err[:240]}")
        return {"killed": True, "target": clean_target, "scope": clean_scope}

    def _discover_transcript_roots(self) -> list[tuple[str, pathlib.Path]]:
        """Discover isolated Plus-profile CLI agent transcript roots (agyp & codexp)."""
        candidates: list[tuple[str, pathlib.Path]] = []
        if self.transcript_roots is not None:
            for item in self.transcript_roots:
                if not isinstance(item, dict):
                    continue
                agent = str(item.get("agent") or "").strip().lower()
                raw_p = str(item.get("path") or "").strip()
                if agent in ("agyp", "codexp") and raw_p:
                    candidates.append((agent, pathlib.Path(raw_p).expanduser()))
        else:
            home = pathlib.Path.home()
            env_codex = os.environ.get("WAGTAIL_CODEXP_SESSIONS_DIR", "").strip()
            if env_codex:
                candidates.append(("codexp", pathlib.Path(env_codex).expanduser()))
            candidates.append(("codexp", home / ".codex-plus" / "sessions"))

            env_agy = os.environ.get("WAGTAIL_AGYP_BRAIN_DIR", "").strip()
            if env_agy:
                candidates.append(("agyp", pathlib.Path(env_agy).expanduser()))
            candidates.append(("agyp", home / ".config" / "agy" / "profiles" / "plus" / ".gemini" / "antigravity-cli" / "brain"))

            agyp_bin_str = shutil.which("agyp") or str(home / ".local" / "bin" / "agyp")
            agyp_bin = pathlib.Path(agyp_bin_str)
            try:
                if agyp_bin.exists():
                    resolved_bin = agyp_bin.resolve()
                    for parent in list(resolved_bin.parents)[:4]:
                        candidates.append(("agyp", parent / "profiles" / "plus" / ".gemini" / "antigravity-cli" / "brain"))
                        candidates.append(("agyp", parent / "private" / "agyp-profile" / ".gemini" / "antigravity-cli" / "brain"))
            except OSError:
                pass

        roots: list[tuple[str, pathlib.Path]] = []
        seen: set[tuple[str, pathlib.Path]] = set()
        for agent, raw_dir in candidates:
            try:
                if not raw_dir.is_dir():
                    continue
                resolved = raw_dir.resolve()
            except OSError:
                continue
            if ".ssh" in resolved.parts or ".gnupg" in resolved.parts:
                continue
            key = (agent, resolved)
            if key not in seen:
                seen.add(key)
                roots.append(key)
        return roots

    @staticmethod
    def _scan_single_transcript(
        *,
        agent_kind: str,
        fpath: pathlib.Path,
        native_id: str,
        cursor_key: str,
        prev_offset: int,
        file_size: int,
        file_mtime: float,
        max_chars: int,
    ) -> dict:
        cwd = ""
        was_reset = prev_offset > file_size
        eff_prev = prev_offset if 0 <= prev_offset <= file_size else 0
        is_cold_start = eff_prev == 0
        start_offset = eff_prev
        raw_turns: list[tuple[str, str, int]] = []
        path_hits: dict[str, int] = {}

        def _record_paths(sample: str) -> None:
            for m in _DETECTED_PATH_RE.finditer(sample):
                p_str = m.group(1).rstrip(".,;:)'\"`]>")
                if any(f"/{seg}/" in p_str or p_str.endswith(f"/{seg}") for seg in _IGNORED_PATH_SEGMENTS):
                    continue
                path_hits[p_str] = path_hits.get(p_str, 0) + 1

        with fpath.open("rb") as fh:
            if agent_kind == "codexp":
                first_line = fh.readline(262144)
                if first_line.endswith(b"\n") and b'"session_meta"' in first_line:
                    try:
                        meta_obj = json.loads(first_line.decode("utf-8", errors="replace"))
                        payload = meta_obj.get("payload") or {}
                        if isinstance(payload, dict):
                            cwd = str(payload.get("cwd") or "").strip()
                    except json.JSONDecodeError:
                        pass

            if start_offset == 0 and file_size > MAX_INITIAL_TRANSCRIPT_SCAN_BYTES:
                fh.seek(file_size - MAX_INITIAL_TRANSCRIPT_SCAN_BYTES)
                fh.readline()  # align cleanly to next JSONL line boundary
                start_offset = fh.tell()
            else:
                fh.seek(start_offset)

            committed_offset = start_offset
            fallback_codex_events: list[tuple[str, str, int]] = []

            while True:
                line_start = fh.tell()
                raw_line = fh.readline()
                if not raw_line:
                    break
                if not raw_line.endswith(b"\n"):
                    # Incomplete trailing write in progress; leave for next scan
                    committed_offset = line_start
                    break
                committed_offset = fh.tell()

                # Record path clues from a bounded prefix even on large tool lines
                prefix_sample = raw_line[:4096].decode("utf-8", errors="ignore")
                _record_paths(prefix_sample)

                if len(raw_line) > MAX_TRANSCRIPT_LINE_PARSE_BYTES:
                    continue

                if agent_kind == "agyp":
                    if b'"USER_INPUT"' not in raw_line and b'"PLANNER_RESPONSE"' not in raw_line:
                        continue
                    try:
                        obj = json.loads(raw_line.decode("utf-8", errors="replace"))
                    except json.JSONDecodeError:
                        continue
                    if not isinstance(obj, dict):
                        continue
                    ltype = obj.get("type")
                    content = str(obj.get("content") or "")
                    if ltype == "USER_INPUT":
                        m_req = _USER_REQ_TAG_RE.search(content)
                        if m_req:
                            raw_turns.append(("user", m_req.group(1), line_start))
                        elif "<SYSTEM_MESSAGE>" not in content and "<CONTEXT_SUMMARY>" not in content:
                            cleaned_u = content.split("<ADDITIONAL_METADATA>", 1)[0].strip()
                            if cleaned_u:
                                raw_turns.append(("user", cleaned_u, line_start))
                    elif ltype == "PLANNER_RESPONSE" and content.strip():
                        raw_turns.append(("assistant", content, line_start))

                elif agent_kind == "codexp":
                    if (
                        b'"response_item"' not in raw_line
                        and b'"event_msg"' not in raw_line
                        and b'"session_meta"' not in raw_line
                    ):
                        continue
                    if b'"function_call_output"' in raw_line:
                        continue
                    try:
                        obj = json.loads(raw_line.decode("utf-8", errors="replace"))
                    except json.JSONDecodeError:
                        continue
                    if not isinstance(obj, dict):
                        continue
                    otype = obj.get("type")
                    payload = obj.get("payload") or {}
                    if not isinstance(payload, dict):
                        continue
                    if otype == "session_meta" and not cwd:
                        cwd = str(payload.get("cwd") or "").strip()
                    elif otype == "response_item" and payload.get("type") == "message":
                        role = str(payload.get("role") or "").lower()
                        if role not in ("user", "assistant"):
                            continue
                        parts = payload.get("content") or []
                        text = "".join(
                            str(c.get("text") or "")
                            for c in parts
                            if isinstance(c, dict)
                        ).strip()
                        if not text:
                            continue
                        if role == "user" and (
                            text.startswith("<environment_context>")
                            or text.startswith("<permissions instructions>")
                            or text.startswith("# AGENTS.md instructions")
                            or text.startswith("<INSTRUCTIONS>")
                            or text.startswith("<user_instructions>")
                        ):
                            continue
                        raw_turns.append((role, text, line_start))
                    elif otype == "event_msg":
                        ev_type = payload.get("type")
                        if ev_type == "user_message" and payload.get("message"):
                            fallback_codex_events.append(("user", str(payload["message"]), line_start))
                        elif ev_type == "agent_message" and payload.get("message"):
                            fallback_codex_events.append(("assistant", str(payload["message"]), line_start))

            if agent_kind == "codexp" and not raw_turns and fallback_codex_events:
                raw_turns = fallback_codex_events

        dialogue_md, user_turns, batch_end_offset, has_more = _fold_and_batch_dialogue_turns(
            raw_turns,
            eof_offset=committed_offset,
            max_chars=max_chars,
            is_cold_start=is_cold_start,
        )

        repo_cache: dict[str, dict | None] = {}
        repo_scores: dict[str, dict] = {}
        for p_str, count in sorted(path_hits.items(), key=lambda kv: kv[1], reverse=True)[:40]:
            dir_key = str(pathlib.Path(p_str).parent)
            if dir_key not in repo_cache:
                repo_cache[dir_key] = _inspect_git_repo(p_str)
            info = repo_cache[dir_key]
            if info:
                root = info["root"]
                rec = repo_scores.setdefault(
                    root,
                    {
                        "root": root,
                        "branch": info["branch"],
                        "remote_url": info["remote_url"],
                        "hits": 0,
                    },
                )
                rec["hits"] += count

        cwd_repo = _inspect_git_repo(cwd) if cwd else None
        if cwd_repo:
            rec = repo_scores.setdefault(
                cwd_repo["root"],
                {
                    "root": cwd_repo["root"],
                    "branch": cwd_repo["branch"],
                    "remote_url": cwd_repo["remote_url"],
                    "hits": 0,
                },
            )
            rec["hits"] += 1

        detected_repos = sorted(repo_scores.values(), key=lambda r: r["hits"], reverse=True)[:4]
        primary = detected_repos[0] if detected_repos else (cwd_repo or {"root": "", "branch": "", "remote_url": ""})

        return {
            "cursor_key": cursor_key,
            "agent_kind": agent_kind,
            "native_session_id": native_id,
            "cwd": cwd or primary["root"],
            "git_root": primary["root"],
            "git_branch": primary["branch"],
            "git_remote_url": primary["remote_url"],
            "detected_repos": detected_repos,
            "prev_offset": eff_prev,
            "new_offset": batch_end_offset,
            "reset": was_reset,
            "has_more": has_more,
            "file_mtime": round(file_mtime, 3),
            "user_turn_count": user_turns,
            "dialogue_md": dialogue_md,
        }

    def _transcript_scan(
        self,
        *,
        cursors: dict[str, int] | None = None,
        since_mtime: float | None = None,
        min_idle_s: int = 0,
        max_files: int = 5,
        max_chars_per_file: int = 12000,
    ) -> dict:
        cursor_map = dict(cursors or {})
        now = time.time()
        eff_since = float(since_mtime) if since_mtime is not None else (now - 48 * 3600)
        roots = self._discover_transcript_roots()

        candidates: list[tuple[float, str, pathlib.Path, str, str, int, int]] = []
        for agent_kind, root_dir in roots:
            files_iter = (
                root_dir.glob("*/.system_generated/logs/transcript.jsonl")
                if agent_kind == "agyp"
                else root_dir.rglob("*.jsonl")
            )
            for fpath in files_iter:
                try:
                    if fpath.is_symlink():
                        continue
                    st = fpath.stat()
                    resolved = fpath.resolve()
                except OSError:
                    continue
                if root_dir not in resolved.parents:
                    continue
                if st.st_mtime < eff_since:
                    continue
                if min_idle_s > 0 and (now - st.st_mtime) < min_idle_s:
                    continue
                if agent_kind == "agyp":
                    # <brain>/<conv_id>/.system_generated/logs/transcript.jsonl
                    try:
                        native_id = fpath.parents[2].name
                    except IndexError:
                        continue
                else:
                    native_id = fpath.stem
                ckey = f"{agent_kind}:{native_id}"
                prev_off = int(cursor_map.get(ckey, 0))
                if 0 < st.st_size == prev_off:
                    continue
                if st.st_size == 0:
                    continue
                candidates.append((st.st_mtime, agent_kind, resolved, native_id, ckey, prev_off, st.st_size))

        candidates.sort(key=lambda item: item[0], reverse=True)
        selected = candidates[: max(1, min(20, int(max_files)))]
        deltas = []
        for mtime, agent_kind, resolved, native_id, ckey, prev_off, fsize in selected:
            try:
                deltas.append(
                    self._scan_single_transcript(
                        agent_kind=agent_kind,
                        fpath=resolved,
                        native_id=native_id,
                        cursor_key=ckey,
                        prev_offset=prev_off,
                        file_size=fsize,
                        file_mtime=mtime,
                        max_chars=max(500, min(32000, int(max_chars_per_file))),
                    )
                )
            except OSError:
                continue

        return {
            "scanned_roots": [{"agent": a, "path": str(r)} for a, r in roots],
            "eligible_count": len(candidates),
            "deltas": deltas,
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
            caps.extend(["read_file", "list_files", "grep_files"])
        if self.policy_mode != "observe_only":
            caps.extend(["job_start", "job_cancel"])
        if self.policy_mode == "sandbox_exec":
            caps.extend(["shell_exec", "transcript_scan"])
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

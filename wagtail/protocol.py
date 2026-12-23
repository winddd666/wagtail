"""Shared v1 protocol constants, token helpers, payload validation, and host metrics."""
from __future__ import annotations

import hashlib
import hmac
import os
import pathlib
import re
import secrets
import subprocess
import time
from urllib.parse import urlparse, urlsplit, urlunsplit

PROTOCOL_VERSION = "v1"
MAX_BODY_BYTES = 1024 * 1024
MAX_TRANSCRIPT_CURSORS = 2000
DEFAULT_RING_BYTES = 256 * 1024
DEFAULT_POLL_TIMEOUT_S = 25
APPROVAL_TTL_S = 1800
MAX_LOG_READ_BYTES = 65536
MAX_WRITE_FILE_BYTES = 262144
MAX_EDIT_OPS = 32
MAX_TRANSFER_CHUNK_BYTES = 262144
MAX_TRANSFER_FILE_BYTES = 50 * 1024 * 1024
TRANSFER_ID_RE = re.compile(r"^[A-Za-z0-9_.-]{4,64}$")

TIERS = ("tier0", "tier1", "tier2")
POLICY_MODES = ("observe_only", "named_tasks", "sandbox_exec")
ALLOWED_TASK_TYPES = (
    "host_metrics",
    "job_start",
    "job_status",
    "job_logs",
    "job_inspect",
    "job_cancel",
    "read_file",
    "write_file",
    "edit_file",
    "file_chunk_read",
    "file_chunk_write",
    "list_files",
    "tree_files",
    "grep_files",
    "secret_scan",
    "shell_exec",
    "tmux_list",
    "tmux_capture",
    "tmux_new",
    "tmux_send",
    "tmux_interrupt",
    "tmux_kill",
    "transcript_scan",
)
MUTATING_TASK_TYPES = frozenset({
    "job_start",
    "job_cancel",
    "write_file",
    "edit_file",
    "file_chunk_write",
    "shell_exec",
    "tmux_new",
    "tmux_send",
    "tmux_interrupt",
    "tmux_kill",
})
TMUX_SESSION_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
IDEMPOTENCY_KEY_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,128}$")
TMUX_TARGET_RE = re.compile(
    r"^(%[0-9]+|@[0-9]+|[A-Za-z0-9][A-Za-z0-9_.-]{0,63}(:[A-Za-z0-9_.-]{1,64}(\.[0-9]+)?)?)$"
)
TMUX_INTERRUPT_KEYS = (
    "C-c",
    "C-d",
    "C-z",
    "Escape",
    "Enter",
    "Up",
    "Down",
    "Left",
    "Right",
    "Tab",
    "BTab",
    "Space",
)
TMUX_AGENT_PRESETS = ("agyp", "codexp")
TMUX_AGENT_ALIASES = {
    "agyp": "agyp",
    "agy": "agyp",
    "codexp": "codexp",
    "codex": "codexp",
}
LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})


def normalize_tmux_agent(raw: str) -> str:
    clean = (raw or "").strip().lower()
    mapped = TMUX_AGENT_ALIASES.get(clean)
    if mapped is None:
        raise ValueError(f"tmux_new agent must be one of {TMUX_AGENT_PRESETS}")
    return mapped


def generate_token() -> str:
    return secrets.token_urlsafe(32)


def hash_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def verify_token(token: str, expected_hash: str) -> bool:
    if not token or not expected_hash:
        return False
    return hmac.compare_digest(hash_token(token), expected_hash)


def write_token_file(path: str | pathlib.Path, token: str) -> pathlib.Path:
    target = pathlib.Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        fh.write(token.strip() + "\n")
    os.chmod(target, 0o600)
    return target


def load_token_file(path: str | pathlib.Path) -> str:
    target = pathlib.Path(path)
    token = target.read_text(encoding="utf-8").strip()
    if not token:
        raise ValueError(f"token file {target} is empty")
    return token


def validate_server_url(url: str, *, allow_insecure_http: bool = False) -> tuple[str, str, int, str]:
    """Parse and enforce HTTPS for non-loopback endpoints."""
    parsed = urlparse(url)
    scheme = parsed.scheme.lower()
    host = parsed.hostname or ""
    if scheme not in ("http", "https") or not host:
        raise ValueError(f"invalid server URL: {url!r}")
    if scheme == "http" and host not in LOOPBACK_HOSTS and not allow_insecure_http:
        raise ValueError(f"refusing plaintext http:// to non-loopback host {host!r}; use https://")
    port = parsed.port or (443 if scheme == "https" else 80)
    base_path = parsed.path.rstrip("/")
    return scheme, host, port, base_path


def validate_task_payload(task_type: str, params: dict | None) -> dict:
    if task_type not in ALLOWED_TASK_TYPES:
        raise ValueError(f"unsupported task_type: {task_type!r}")
    if params is None:
        params = {}
    if not isinstance(params, dict):
        raise ValueError("params must be a JSON object")

    clean = dict(params)
    if task_type == "host_metrics":
        if "detailed" in clean:
            if type(clean["detailed"]) is not bool:
                raise ValueError("host_metrics detailed must be a boolean")
        if "units" in clean and clean["units"] is not None:
            units = clean["units"]
            if not isinstance(units, list) or len(units) > 32:
                raise ValueError("host_metrics units must be a list of at most 32 strings")
            valid_units = []
            for u in units:
                if not isinstance(u, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9@._-]{0,127}", u):
                    raise ValueError(f"invalid systemd unit name: {u!r}")
                valid_units.append(u)
            clean["units"] = valid_units
    elif task_type == "job_start":
        task_name = clean.get("task_name")
        argv = clean.get("argv")
        has_name = isinstance(task_name, str) and bool(task_name.strip())
        has_argv = (
            isinstance(argv, list)
            and bool(argv)
            and all(isinstance(x, str) and "\x00" not in x for x in argv)
        )
        if not has_name and not has_argv:
            raise ValueError("job_start requires non-empty task_name or argv list")
        if has_name:
            clean["task_name"] = task_name.strip()
    elif task_type in ("job_status", "job_logs", "job_inspect", "job_cancel"):
        job_id = clean.get("job_id")
        if not isinstance(job_id, str) or not job_id.strip():
            raise ValueError(f"{task_type} requires non-empty job_id")
        clean["job_id"] = job_id.strip()
        if task_type == "job_logs":
            offset = clean.get("offset", 0)
            max_bytes = clean.get("max_bytes", 16384)
            if type(offset) is not int or offset < 0:
                raise ValueError("job_logs offset must be a non-negative integer")
            if type(max_bytes) is not int or max_bytes <= 0 or max_bytes > MAX_LOG_READ_BYTES:
                raise ValueError(f"job_logs max_bytes must be 1..{MAX_LOG_READ_BYTES}")
            clean["offset"] = offset
            clean["max_bytes"] = max_bytes
    elif task_type == "read_file":
        rel = clean.get("path")
        if not isinstance(rel, str) or not rel.strip() or "\x00" in rel:
            raise ValueError("read_file requires non-empty path")
        clean["path"] = rel.strip()
        max_bytes = clean.get("max_bytes", 16384)
        if type(max_bytes) is not int or max_bytes <= 0 or max_bytes > MAX_LOG_READ_BYTES:
            raise ValueError(f"read_file max_bytes must be 1..{MAX_LOG_READ_BYTES}")
        clean["max_bytes"] = max_bytes
        start_line = clean.get("start_line")
        end_line = clean.get("end_line")
        if start_line is not None:
            if type(start_line) is not int or start_line < 1:
                raise ValueError("read_file start_line must be an integer >= 1")
            clean["start_line"] = start_line
        if end_line is not None:
            if type(end_line) is not int or end_line < 1:
                raise ValueError("read_file end_line must be an integer >= 1")
            if start_line is not None and end_line < start_line:
                raise ValueError("read_file end_line must be >= start_line")
            clean["end_line"] = end_line
    elif task_type == "write_file":
        rel = clean.get("path")
        if not isinstance(rel, str) or not rel.strip() or "\x00" in rel or len(rel) > 512:
            raise ValueError("write_file requires non-empty path <= 512 chars")
        clean["path"] = rel.strip()
        content = clean.get("content")
        if not isinstance(content, str) or "\x00" in content:
            raise ValueError("write_file content must be a UTF-8 string without NUL bytes")
        if len(content.encode("utf-8")) > MAX_WRITE_FILE_BYTES:
            raise ValueError(f"write_file content exceeds {MAX_WRITE_FILE_BYTES} bytes")
        clean["content"] = content
        overwrite = clean.get("overwrite", False)
        append = clean.get("append", False)
        create_dirs = clean.get("create_dirs", True)
        if type(overwrite) is not bool or type(append) is not bool or type(create_dirs) is not bool:
            raise ValueError("write_file overwrite/append/create_dirs must be booleans")
        if overwrite and append:
            raise ValueError("write_file overwrite and append cannot both be true")
        clean["overwrite"] = overwrite
        clean["append"] = append
        clean["create_dirs"] = create_dirs
    elif task_type == "edit_file":
        rel = clean.get("path")
        if not isinstance(rel, str) or not rel.strip() or "\x00" in rel or len(rel) > 512:
            raise ValueError("edit_file requires non-empty path <= 512 chars")
        clean["path"] = rel.strip()
        raw_edits = clean.get("edits")
        if raw_edits is None:
            target = clean.get("target")
            replacement = clean.get("replacement")
            if not isinstance(target, str) or not target or "\x00" in target:
                raise ValueError("edit_file requires non-empty target or edits list")
            if not isinstance(replacement, str) or "\x00" in replacement:
                raise ValueError("edit_file replacement must be a string without NUL bytes")
            raw_edits = [{"target": target, "replacement": replacement}]
        if not isinstance(raw_edits, list) or not (1 <= len(raw_edits) <= MAX_EDIT_OPS):
            raise ValueError(f"edit_file edits must be a list of 1..{MAX_EDIT_OPS} objects")
        norm_edits: list[dict[str, str]] = []
        total_edit_bytes = 0
        for item in raw_edits:
            if not isinstance(item, dict):
                raise ValueError("edit_file edits entries must be objects")
            tgt = item.get("target")
            rep = item.get("replacement")
            if not isinstance(tgt, str) or not tgt or "\x00" in tgt:
                raise ValueError("each edit requires a non-empty target string without NUL bytes")
            if not isinstance(rep, str) or "\x00" in rep:
                raise ValueError("each edit requires a replacement string without NUL bytes")
            total_edit_bytes += len(tgt.encode("utf-8")) + len(rep.encode("utf-8"))
            if total_edit_bytes > MAX_WRITE_FILE_BYTES:
                raise ValueError(f"edit_file total edit payload exceeds {MAX_WRITE_FILE_BYTES} bytes")
            norm_edits.append({"target": tgt, "replacement": rep})
        clean["edits"] = norm_edits
        clean.pop("target", None)
        clean.pop("replacement", None)
        replace_all = clean.get("replace_all", False)
        if type(replace_all) is not bool:
            raise ValueError("edit_file replace_all must be a boolean")
        clean["replace_all"] = replace_all
        exp_sha = clean.get("expected_sha256")
        if exp_sha is not None:
            if not isinstance(exp_sha, str) or (exp_sha.strip() and not re.fullmatch(r"[0-9a-fA-F]{64}", exp_sha.strip())):
                raise ValueError("edit_file expected_sha256 must be a 64-char hex sha256")
            clean["expected_sha256"] = exp_sha.strip().lower() or None
    elif task_type == "tree_files":
        rel = clean.get("path", ".")
        if not isinstance(rel, str) or "\x00" in rel or len(rel) > 512:
            raise ValueError("tree_files path must be a valid string <= 512 chars")
        clean["path"] = rel.strip() or "."
        max_depth = clean.get("max_depth", 3)
        if type(max_depth) is not int or max_depth < 1 or max_depth > 6:
            raise ValueError("tree_files max_depth must be 1..6")
        clean["max_depth"] = max_depth
        max_entries = clean.get("max_entries", 200)
        if type(max_entries) is not int or max_entries < 1 or max_entries > 500:
            raise ValueError("tree_files max_entries must be 1..500")
        clean["max_entries"] = max_entries
    elif task_type == "secret_scan":
        rel = clean.get("path", ".")
        if not isinstance(rel, str) or "\x00" in rel or len(rel) > 512:
            raise ValueError("secret_scan path must be a valid string <= 512 chars")
        clean["path"] = rel.strip() or "."
        max_results = clean.get("max_results", 50)
        if type(max_results) is not int or max_results < 1 or max_results > 200:
            raise ValueError("secret_scan max_results must be 1..200")
        clean["max_results"] = max_results
    elif task_type == "file_chunk_read":
        rel = clean.get("path")
        if not isinstance(rel, str) or not rel.strip() or "\x00" in rel or len(rel) > 512:
            raise ValueError("file_chunk_read requires non-empty path <= 512 chars")
        clean["path"] = rel.strip()
        offset = clean.get("offset", 0)
        if type(offset) is not int or offset < 0 or offset > MAX_TRANSFER_FILE_BYTES:
            raise ValueError(f"file_chunk_read offset must be 0..{MAX_TRANSFER_FILE_BYTES}")
        clean["offset"] = offset
        max_bytes = clean.get("max_bytes", MAX_TRANSFER_CHUNK_BYTES)
        if type(max_bytes) is not int or max_bytes < 1 or max_bytes > MAX_TRANSFER_CHUNK_BYTES:
            raise ValueError(f"file_chunk_read max_bytes must be 1..{MAX_TRANSFER_CHUNK_BYTES}")
        clean["max_bytes"] = max_bytes
    elif task_type == "file_chunk_write":
        rel = clean.get("path")
        if not isinstance(rel, str) or not rel.strip() or "\x00" in rel or len(rel) > 512:
            raise ValueError("file_chunk_write requires non-empty path <= 512 chars")
        clean["path"] = rel.strip()
        tid = clean.get("transfer_id")
        if not isinstance(tid, str) or not TRANSFER_ID_RE.fullmatch(tid.strip()):
            raise ValueError("file_chunk_write transfer_id must match ^[A-Za-z0-9_.-]{4,64}$")
        clean["transfer_id"] = tid.strip()
        offset = clean.get("offset", 0)
        if type(offset) is not int or offset < 0 or offset > MAX_TRANSFER_FILE_BYTES:
            raise ValueError(f"file_chunk_write offset must be 0..{MAX_TRANSFER_FILE_BYTES}")
        clean["offset"] = offset
        data_b64 = clean.get("data_b64", "")
        if not isinstance(data_b64, str) or len(data_b64) > (MAX_TRANSFER_CHUNK_BYTES * 2):
            raise ValueError("file_chunk_write data_b64 must be a bounded base64 string")
        clean["data_b64"] = data_b64
        final = clean.get("final", False)
        overwrite = clean.get("overwrite", False)
        create_dirs = clean.get("create_dirs", True)
        if type(final) is not bool or type(overwrite) is not bool or type(create_dirs) is not bool:
            raise ValueError("file_chunk_write final/overwrite/create_dirs must be booleans")
        clean["final"] = final
        clean["overwrite"] = overwrite
        clean["create_dirs"] = create_dirs
        exp_sha = clean.get("expected_sha256")
        if exp_sha is not None:
            if not isinstance(exp_sha, str) or (exp_sha.strip() and not re.fullmatch(r"[0-9a-fA-F]{64}", exp_sha.strip())):
                raise ValueError("file_chunk_write expected_sha256 must be a 64-char hex sha256")
            clean["expected_sha256"] = exp_sha.strip().lower() or None
    elif task_type == "list_files":
        rel = clean.get("path", ".")
        if not isinstance(rel, str) or "\x00" in rel or len(rel) > 512:
            raise ValueError("list_files path must be a valid string <= 512 chars")
        clean["path"] = rel.strip() or "."
        max_entries = clean.get("max_entries", 120)
        if type(max_entries) is not int or max_entries < 1 or max_entries > 500:
            raise ValueError("list_files max_entries must be 1..500")
        clean["max_entries"] = max_entries
        max_depth = clean.get("max_depth", 2)
        if type(max_depth) is not int or max_depth < 1 or max_depth > 4:
            raise ValueError("list_files max_depth must be 1..4")
        clean["max_depth"] = max_depth
    elif task_type == "grep_files":
        pattern = clean.get("pattern")
        if not isinstance(pattern, str) or not pattern.strip() or "\x00" in pattern or len(pattern) > 256:
            raise ValueError("grep_files pattern must be non-empty string <= 256 chars")
        clean["pattern"] = pattern
        rel = clean.get("path", ".")
        if not isinstance(rel, str) or "\x00" in rel or len(rel) > 512:
            raise ValueError("grep_files path must be a valid string <= 512 chars")
        clean["path"] = rel.strip() or "."
        max_matches = clean.get("max_matches", 50)
        if type(max_matches) is not int or max_matches < 1 or max_matches > 200:
            raise ValueError("grep_files max_matches must be 1..200")
        clean["max_matches"] = max_matches
    elif task_type == "shell_exec":
        cmd = clean.get("command")
        if not isinstance(cmd, str) or not cmd.strip() or "\x00" in cmd or len(cmd) > 4096:
            raise ValueError("shell_exec command must be non-empty string <= 4096 chars")
        clean["command"] = cmd
        if "cwd" in clean and clean["cwd"] is not None:
            cwd = clean["cwd"]
            if not isinstance(cwd, str) or "\x00" in cwd or len(cwd) > 512:
                raise ValueError("shell_exec cwd must be string <= 512 chars")
            clean["cwd"] = cwd.strip()
        timeout_s = clean.get("timeout_s", 15)
        if type(timeout_s) is not int or timeout_s < 1 or timeout_s > 30:
            raise ValueError("shell_exec timeout_s must be 1..30")
        clean["timeout_s"] = timeout_s
        max_bytes = clean.get("max_bytes", 32768)
        if type(max_bytes) is not int or max_bytes < 1 or max_bytes > MAX_LOG_READ_BYTES:
            raise ValueError(f"shell_exec max_bytes must be 1..{MAX_LOG_READ_BYTES}")
        clean["max_bytes"] = max_bytes
        persist = clean.get("persist_on_timeout", False)
        if type(persist) is not bool:
            raise ValueError("shell_exec persist_on_timeout must be a boolean")
        clean["persist_on_timeout"] = persist
        if persist and timeout_s > 25:
            raise ValueError("shell_exec timeout_s must be 1..25 when persist_on_timeout=true")
        idem = clean.get("idempotency_key")
        if idem is not None:
            if not isinstance(idem, str):
                raise ValueError("shell_exec idempotency_key must be a string")
            idem_s = idem.strip()
            if idem_s and not IDEMPOTENCY_KEY_RE.fullmatch(idem_s):
                raise ValueError("shell_exec idempotency_key must match ^[A-Za-z0-9_.:-]{1,128}$")
            clean["idempotency_key"] = idem_s or None
    elif task_type == "tmux_list":
        sess = clean.get("session")
        if sess is not None:
            if not isinstance(sess, str) or not TMUX_SESSION_RE.fullmatch(sess.strip()):
                raise ValueError("tmux_list session must match ^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
            clean["session"] = sess.strip()
    elif task_type == "tmux_capture":
        target = clean.get("target")
        if not isinstance(target, str) or not TMUX_TARGET_RE.fullmatch(target.strip()):
            raise ValueError("tmux_capture requires a safe target (e.g. 'dev', 'dev:0.0', or '%1')")
        clean["target"] = target.strip()
        lines = clean.get("lines", 80)
        if type(lines) is not int or lines < 1 or lines > 400:
            raise ValueError("tmux_capture lines must be an integer 1..400")
        clean["lines"] = lines
        max_bytes = clean.get("max_bytes", 12288)
        if type(max_bytes) is not int or max_bytes < 256 or max_bytes > 32768:
            raise ValueError("tmux_capture max_bytes must be an integer 256..32768")
        clean["max_bytes"] = max_bytes
    elif task_type == "tmux_new":
        sess = clean.get("session")
        if not isinstance(sess, str) or not TMUX_SESSION_RE.fullmatch(sess.strip()):
            raise ValueError("tmux_new session must match ^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
        clean["session"] = sess.strip()
        agent = clean.get("agent")
        if agent is not None:
            if not isinstance(agent, str):
                raise ValueError(f"tmux_new agent must be one of {TMUX_AGENT_PRESETS}")
            clean["agent"] = normalize_tmux_agent(agent)
        cmd = clean.get("command")
        if cmd is not None:
            if not isinstance(cmd, str) or "\x00" in cmd or "\r" in cmd or "\n" in cmd or len(cmd) > 4096:
                raise ValueError("tmux_new command must be a single-line string <= 4096 chars")
            clean["command"] = cmd.strip() or None
        if clean.get("agent") and clean.get("command"):
            raise ValueError("tmux_new cannot specify both agent preset and raw command")
        prompt = clean.get("prompt")
        if prompt is not None:
            if not isinstance(prompt, str) or "\x00" in prompt or "\r" in prompt or "\n" in prompt or len(prompt) > 2048:
                raise ValueError("tmux_new prompt must be a single-line string <= 2048 chars")
            clean_p = prompt.strip() or None
            if clean_p and not clean.get("agent"):
                raise ValueError("tmux_new prompt requires an agent preset ('agyp' or 'codexp')")
            clean["prompt"] = clean_p
        cwd = clean.get("cwd")
        if cwd is not None:
            if not isinstance(cwd, str) or "\x00" in cwd or len(cwd) > 512:
                raise ValueError("tmux_new cwd must be a string <= 512 chars")
            clean["cwd"] = cwd.strip() or None
        wname = clean.get("window_name")
        if wname is not None:
            if not isinstance(wname, str) or (wname.strip() and not TMUX_SESSION_RE.fullmatch(wname.strip())):
                raise ValueError("tmux_new window_name must match ^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
            clean["window_name"] = wname.strip() or None
    elif task_type == "tmux_send":
        target = clean.get("target")
        if not isinstance(target, str) or not TMUX_TARGET_RE.fullmatch(target.strip()):
            raise ValueError("tmux_send requires a safe target (e.g. 'dev', 'dev:0.0', or '%1')")
        clean["target"] = target.strip()
        text = clean.get("text")
        if (
            not isinstance(text, str)
            or not text
            or "\x00" in text
            or "\r" in text
            or "\n" in text
            or len(text) > 2048
        ):
            raise ValueError("tmux_send text must be a non-empty single-line string <= 2048 chars")
        clean["text"] = text
        press_enter = clean.get("press_enter", True)
        if type(press_enter) is not bool:
            raise ValueError("tmux_send press_enter must be a boolean")
        clean["press_enter"] = press_enter
    elif task_type == "tmux_interrupt":
        target = clean.get("target")
        if not isinstance(target, str) or not TMUX_TARGET_RE.fullmatch(target.strip()):
            raise ValueError("tmux_interrupt requires a safe target")
        clean["target"] = target.strip()
        key = clean.get("key", "C-c")
        if not isinstance(key, str) or key.strip() not in TMUX_INTERRUPT_KEYS:
            raise ValueError(f"tmux_interrupt key must be one of {TMUX_INTERRUPT_KEYS}")
        clean["key"] = key.strip()
    elif task_type == "tmux_kill":
        target = clean.get("target")
        if not isinstance(target, str) or not TMUX_TARGET_RE.fullmatch(target.strip()):
            raise ValueError("tmux_kill requires a safe target")
        target_s = target.strip()
        clean["target"] = target_s
        default_scope = "pane" if (target_s.startswith("%") or ":" in target_s) else "session"
        scope = clean.get("scope", default_scope)
        if not isinstance(scope, str) or scope.strip() not in ("session", "pane"):
            raise ValueError("tmux_kill scope must be 'session' or 'pane'")
        scope_s = scope.strip()
        if scope_s == "session" and not TMUX_SESSION_RE.fullmatch(target_s):
            raise ValueError("tmux_kill with scope='session' requires a plain session name")
        clean["scope"] = scope_s
    elif task_type == "transcript_scan":
        cursors = clean.get("cursors", {})
        if cursors is None:
            cursors = {}
        if not isinstance(cursors, dict) or len(cursors) > MAX_TRANSCRIPT_CURSORS:
            raise ValueError(f"transcript_scan cursors must be a JSON object with <= {MAX_TRANSCRIPT_CURSORS} entries")
        clean_cursors: dict[str, int] = {}
        for k, v in cursors.items():
            if not isinstance(k, str) or not k.strip() or len(k) > 200 or "\x00" in k:
                raise ValueError("transcript_scan cursor key must be a non-empty string <= 200 chars")
            if type(v) is not int or v < 0:
                raise ValueError("transcript_scan cursor offset must be a non-negative integer")
            clean_cursors[k.strip()] = v
        clean["cursors"] = clean_cursors

        since_mtime = clean.get("since_mtime")
        if since_mtime is not None:
            if type(since_mtime) not in (int, float) or since_mtime < 0:
                raise ValueError("transcript_scan since_mtime must be a non-negative number")
            clean["since_mtime"] = float(since_mtime)

        min_idle_s = clean.get("min_idle_s", 0)
        if type(min_idle_s) is not int or min_idle_s < 0 or min_idle_s > 86400:
            raise ValueError("transcript_scan min_idle_s must be an integer 0..86400")
        clean["min_idle_s"] = min_idle_s

        max_files = clean.get("max_files", 5)
        if type(max_files) is not int or max_files < 1 or max_files > 20:
            raise ValueError("transcript_scan max_files must be an integer 1..20")
        clean["max_files"] = max_files

        max_chars_per_file = clean.get("max_chars_per_file", 12000)
        if type(max_chars_per_file) is not int or max_chars_per_file < 500 or max_chars_per_file > 32000:
            raise ValueError("transcript_scan max_chars_per_file must be an integer 500..32000")
        clean["max_chars_per_file"] = max_chars_per_file
    return clean


_UNIT_NAME_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9@._-]{0,127}")


def _read_self_rss_kb() -> int | None:
    try:
        for line in pathlib.Path("/proc/self/status").read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith("VmRSS:"):
                parts = line.split()
                if len(parts) >= 2:
                    return int(parts[1])
    except (OSError, ValueError):
        pass
    return None


def _read_meminfo_full_kb() -> tuple[int | None, int | None, int | None, int | None]:
    total = avail = swap_total = swap_free = None
    try:
        for line in pathlib.Path("/proc/meminfo").read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith("MemTotal:"):
                total = int(line.split()[1])
            elif line.startswith("MemAvailable:"):
                avail = int(line.split()[1])
            elif line.startswith("SwapTotal:"):
                swap_total = int(line.split()[1])
            elif line.startswith("SwapFree:"):
                swap_free = int(line.split()[1])
    except (OSError, ValueError, IndexError):
        pass
    return total, avail, swap_total, swap_free


def _read_meminfo_kb() -> tuple[int | None, int | None]:
    total, avail, _, _ = _read_meminfo_full_kb()
    return total, avail


def _read_cpu_totals() -> tuple[int, int]:
    try:
        first = pathlib.Path("/proc/stat").read_text(encoding="utf-8", errors="replace").splitlines()[0]
        vals = [int(x) for x in first.split()[1:9]]
        if len(vals) >= 5:
            return sum(vals), vals[3] + vals[4]
    except (OSError, ValueError, IndexError):
        pass
    return 0, 0


def _read_disk_root() -> tuple[int, int, int]:
    try:
        st = os.statvfs("/")
        frsize = st.f_frsize if st.f_frsize > 0 else st.f_bsize
        total = int(st.f_blocks) * int(frsize)
        free_root = int(st.f_bfree) * int(frsize)
        avail = int(st.f_bavail) * int(frsize)
        used = max(0, total - free_root)
        return total, used, avail
    except OSError:
        return 0, 0, 0


def _read_network_counters() -> dict[str, dict[str, int]]:
    net: dict[str, dict[str, int]] = {}
    try:
        lines = pathlib.Path("/proc/net/dev").read_text(encoding="utf-8", errors="replace").splitlines()
        for line in lines[2:]:
            if ":" not in line:
                continue
            iface, rest = line.split(":", 1)
            name = iface.strip()
            if not name or name == "lo":
                continue
            vals = rest.split()
            if len(vals) >= 9:
                net[name] = {"rx": int(vals[0]), "tx": int(vals[8])}
    except (OSError, ValueError):
        pass
    return net


def _query_systemctl_units(valid_units: list[str], *, user: bool = False) -> dict[str, dict[str, str]]:
    if not valid_units:
        return {}
    cmd = ["systemctl"]
    if user:
        cmd.append("--user")
    cmd.extend([
        "show",
        "--no-pager",
        "--property=Id,LoadState,ActiveState,SubState,UnitFileState,MemoryCurrent",
        "--",
        *valid_units,
    ])
    try:
        proc = subprocess.run(
            cmd,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=2.5,
            check=False,
        )
        if proc.returncode != 0 or not proc.stdout.strip():
            return {}
    except (OSError, subprocess.SubprocessError):
        return {}

    services: dict[str, dict[str, str]] = {}
    for block in proc.stdout.strip().split("\n\n"):
        obj: dict[str, str] = {}
        for line in block.splitlines():
            if "=" in line:
                k, v = line.split("=", 1)
                obj[k] = v
        uid = obj.get("Id")
        if uid:
            services[uid] = obj
    return services


def _read_services_status(units: list[str] | None) -> dict[str, dict[str, str]]:
    valid = [u for u in (units or []) if isinstance(u, str) and _UNIT_NAME_RE.fullmatch(u)][:32]
    if not valid:
        return {}
    services = _query_systemctl_units(valid, user=False)
    if not services:
        return _query_systemctl_units(valid, user=True)
    missing = [uid for uid, info in services.items() if info.get("LoadState") == "not-found"]
    if missing:
        user_services = _query_systemctl_units(missing, user=True)
        for uid, uinfo in user_services.items():
            if uinfo.get("LoadState") and uinfo.get("LoadState") != "not-found":
                services[uid] = uinfo
    return services


def _version_tuple(s: str) -> tuple[int, ...]:
    return tuple(int(x) for x in re.findall(r"\d+", s or ""))


def _read_installed_kernel(running_kernel: str) -> tuple[str | None, bool | None]:
    try:
        proc = subprocess.run(
            ["dpkg-query", "-W", "-f=${db:Status-Abbrev} ${Package}\n", "linux-image*"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=2.5,
            check=False,
        )
        if proc.returncode == 0 and proc.stdout.strip():
            latest: str | None = None
            for line in proc.stdout.splitlines():
                if line.startswith("ii "):
                    pkg = line[3:].strip()
                    if pkg.startswith("linux-image-"):
                        ver = pkg[len("linux-image-"):]
                        if ver and ver[0].isdigit():
                            if latest is None or _version_tuple(ver) > _version_tuple(latest):
                                latest = ver
            if latest is not None:
                return latest, _version_tuple(latest) > _version_tuple(running_kernel)
    except (OSError, subprocess.SubprocessError):
        pass

    # Fallback for Arch/RPM systems via /lib/modules
    try:
        mod_root = pathlib.Path("/lib/modules")
        if mod_root.is_dir():
            candidates = [
                p.name
                for p in mod_root.iterdir()
                if p.is_dir() and p.name and p.name[0].isdigit() and ((p / "modules.dep").is_file() or (p / "kernel").is_dir())
            ]
            if candidates:
                latest_mod = max(candidates, key=_version_tuple)
                running_present = (mod_root / running_kernel).is_dir() if running_kernel else True
                pending = (not running_present) or (_version_tuple(latest_mod) > _version_tuple(running_kernel))
                return latest_mod, pending
    except OSError:
        pass
    return None, None


def _read_gpu_metrics() -> list[dict] | None:
    try:
        proc = subprocess.run(
            [
                "nvidia-smi",
                "--query-gpu=name,utilization.gpu,memory.used,memory.total,temperature.gpu",
                "--format=csv,noheader,nounits",
            ],
            capture_output=True,
            text=True,
            timeout=2.0,
            check=False,
        )
        if proc.returncode != 0 or not proc.stdout.strip():
            return None
        gpus = []
        for line in proc.stdout.strip().splitlines():
            parts = [p.strip() for p in line.split(",")]
            if len(parts) >= 5:
                gpus.append({
                    "name": parts[0],
                    "util_pct": int(float(parts[1])),
                    "mem_used_mb": int(float(parts[2])),
                    "mem_total_mb": int(float(parts[3])),
                    "temp_c": int(float(parts[4])),
                })
        return gpus or None
    except (OSError, subprocess.SubprocessError, ValueError):
        return None


def read_host_metrics(
    include_gpu: bool = False,
    *,
    detailed: bool = False,
    units: list[str] | None = None,
) -> dict:
    load1 = load5 = load15 = None
    try:
        parts = pathlib.Path("/proc/loadavg").read_text(encoding="utf-8").split()
        if len(parts) >= 3:
            load1, load5, load15 = float(parts[0]), float(parts[1]), float(parts[2])
    except (OSError, ValueError):
        pass
    uptime_s = None
    try:
        uptime_s = float(pathlib.Path("/proc/uptime").read_text(encoding="utf-8").split()[0])
    except (OSError, ValueError, IndexError):
        pass
    mem_total_kb, mem_avail_kb, swap_total_kb, swap_free_kb = _read_meminfo_full_kb()
    metrics: dict = {
        "rss_kb": _read_self_rss_kb(),
        "load1": load1,
        "load5": load5,
        "load15": load15,
        "mem_total_kb": mem_total_kb,
        "mem_avail_kb": mem_avail_kb,
        "uptime_s": uptime_s,
    }
    clean_units = [u for u in (units or []) if isinstance(u, str) and _UNIT_NAME_RE.fullmatch(u)][:32]
    if detailed or clean_units:
        cpu_total, cpu_idle = _read_cpu_totals()
        disk_total, disk_used, disk_free = _read_disk_root()
        mem_total_b = (mem_total_kb or 0) * 1024
        mem_avail_b = (mem_avail_kb or 0) * 1024
        swap_total_b = (swap_total_kb or 0) * 1024
        swap_free_b = (swap_free_kb or 0) * 1024
        try:
            boot_id = pathlib.Path("/proc/sys/kernel/random/boot_id").read_text(encoding="utf-8").strip()
        except OSError:
            boot_id = ""
        try:
            kernel = pathlib.Path("/proc/sys/kernel/osrelease").read_text(encoding="utf-8").strip()
        except OSError:
            kernel = ""
        installed_kernel, reboot_pending = _read_installed_kernel(kernel) if clean_units else (None, None)
        metrics.update({
            "timestamp": time.time(),
            "boot_id": boot_id,
            "uptime": uptime_s,
            "cpu_total": cpu_total,
            "cpu_idle": cpu_idle,
            "cores": os.cpu_count() or 1,
            "load": [load1 or 0.0, load5 or 0.0, load15 or 0.0],
            "memory_total": mem_total_b,
            "memory_used": max(0, mem_total_b - mem_avail_b),
            "swap_total": swap_total_b,
            "swap_used": max(0, swap_total_b - swap_free_b),
            "disk_total": disk_total,
            "disk_used": disk_used,
            "disk_free": disk_free,
            "network": _read_network_counters(),
            "services": _read_services_status(clean_units),
            "kernel": kernel,
            "installed_kernel": installed_kernel,
            "reboot_pending": reboot_pending,
        })
    if include_gpu:
        metrics["gpus"] = _read_gpu_metrics()
    return metrics


def sanitize_git_remote_url(raw_url: str) -> str:
    """Strip embedded userinfo/query credentials from git remote URLs."""
    val = (raw_url or "").strip()
    if not val:
        return ""
    if "://" in val:
        try:
            sp = urlsplit(val)
            host = sp.hostname or ""
            if host:
                netloc = f"[{host}]" if ":" in host else host
                if sp.port:
                    netloc = f"{netloc}:{sp.port}"
                val = urlunsplit((sp.scheme, netloc, sp.path, "", ""))
            else:
                val = re.sub(r"://[^/@]+@", "://", val)
        except ValueError:
            val = re.sub(r"://[^/@]+@", "://", val)
    elif "@" in val:
        userinfo, rest = val.split("@", 1)
        if ":" in userinfo or userinfo.lower() != "git":
            val = rest
    return val

"""Transcript redaction, dialogue batching, and incremental scanner mixin for PythonWorker."""
from __future__ import annotations

import json
import os
import pathlib
import re
import shutil
import time

from ..protocol import sanitize_git_remote_url
from .tmux_ops import _sanitize_terminal_text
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




class TranscriptWorkerMixin:
    """Incremental agyp/codexp transcript discovery and byte-offset scanning."""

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


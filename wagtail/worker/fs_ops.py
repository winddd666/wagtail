"""Safe file reading, directory listing, ripgrep search, and sandboxed shell execution mixin."""
from __future__ import annotations

import base64
import collections
import difflib
import hashlib
import os
import pathlib
import re
import shutil
import subprocess
import threading
import time

from ..protocol import (
    MAX_LOG_READ_BYTES,
    MAX_TRANSFER_CHUNK_BYTES,
    MAX_TRANSFER_FILE_BYTES,
    MAX_WRITE_FILE_BYTES,
)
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


_SECRET_SCAN_RULES: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("private_key_header", re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH |DSA |PGP )?PRIVATE KEY-----")),
    ("github_pat", re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}\b")),
    ("github_fine_grained_pat", re.compile(r"\bgithub_pat_[A-Za-z0-9_]{30,}\b")),
    ("aws_access_key_id", re.compile(r"\bAKIA[0-9A-Z]{16}\b")),
    ("openai_or_anthropic_key", re.compile(r"\bsk-(?:proj-|ant-api\d{2}-)?[A-Za-z0-9_-]{20,}\b")),
    ("slack_token", re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{16,}\b")),
    ("telegram_bot_token", re.compile(r"\b\d{8,10}:[A-Za-z0-9_-]{35}\b")),
)


def _mask_secret(raw: str) -> str:
    if len(raw) <= 8:
        return "***"
    return f"{raw[:4]}...{raw[-2:]}"


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class FsShellWorkerMixin:
    """Safe filesystem inspection, bounded write/edit, and policy-checked shell execution."""

    def _assert_safe_parts(self, parts: tuple[str, ...], *, for_write: bool = False) -> None:
        if any(p == ".." for p in parts):
            raise ValueError("path traversal rejected")
        blocked_dirs = {".ssh", ".gnupg"}
        if for_write:
            blocked_dirs.add(".git")
        if any(p in blocked_dirs for p in parts) or (
            parts and (parts[-1] in _BLOCKED_BASENAMES or parts[-1].startswith(".env."))
        ):
            raise PermissionError("policy_denied: sensitive filename or directory blocked")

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

    def _safe_resolve_write_target(self, raw_path: str, *, create_dirs: bool = True) -> pathlib.Path:
        if self.policy_mode != "sandbox_exec":
            raise PermissionError("policy_denied: file mutation requires sandbox_exec policy_mode")
        if not self.allowed_roots:
            raise PermissionError("policy_denied: filesystem access disabled (no allowed_roots)")
        if not raw_path or "\x00" in raw_path:
            raise ValueError("invalid path")

        posix = pathlib.PurePosixPath(raw_path)
        self._assert_safe_parts(posix.parts, for_write=True)

        matched_root: pathlib.Path | None = None
        rel_parts: tuple[str, ...] = ()
        if raw_path.startswith("/"):
            norm = pathlib.Path(os.path.normpath(raw_path))
            for root in self.allowed_roots:
                if norm == root:
                    raise ValueError("cannot write directly to allowed_root directory")
                if root in norm.parents:
                    matched_root = root
                    rel_parts = norm.relative_to(root).parts
                    break
            if matched_root is None:
                raise PermissionError(f"policy_denied: path outside allowed_roots: {raw_path}")
        else:
            parts = posix.parts
            if not parts or any(p in ("", ".") for p in parts):
                raise ValueError("path traversal rejected")
            # Prefer an allowed_root where the file or its parent directory already exists
            for root in self.allowed_roots:
                if (root.joinpath(*parts)).exists() or (root.joinpath(*parts[:-1])).exists():
                    matched_root = root
                    rel_parts = parts
                    break
            if matched_root is None:
                matched_root = self.allowed_roots[0]
                rel_parts = parts

        self._assert_safe_parts(rel_parts, for_write=True)
        candidate = matched_root
        for part in rel_parts:
            candidate = candidate / part
            if candidate.is_symlink():
                raise PermissionError("policy_denied: symlinks are rejected")

        parent = candidate.parent
        if parent.exists():
            resolved_parent = parent.resolve(strict=True)
            if resolved_parent != matched_root and matched_root not in resolved_parent.parents:
                raise PermissionError("policy_denied: parent escapes allowed_root")
        else:
            if not create_dirs:
                raise FileNotFoundError(f"parent directory does not exist: {parent}")
            # Verify deepest existing ancestor stays inside matched_root without symlinks
            anc = parent
            while not anc.exists() and anc != matched_root:
                anc = anc.parent
            resolved_anc = anc.resolve(strict=True)
            if resolved_anc != matched_root and matched_root not in resolved_anc.parents:
                raise PermissionError("policy_denied: ancestor escapes allowed_root")
            parent.mkdir(parents=True, exist_ok=True)

        if candidate.exists() and candidate.is_dir():
            raise IsADirectoryError(f"target path is a directory: {candidate}")
        return candidate

    def _atomic_write_bytes(self, target: pathlib.Path, data: bytes) -> None:
        mode = (target.stat().st_mode & 0o777) if target.exists() else 0o644
        tmp = target.with_name(f".{target.name}.wagtail.{os.getpid()}.{threading.get_ident()}.tmp")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
        try:
            with os.fdopen(fd, "wb") as fh:
                fh.write(data)
            os.chmod(tmp, mode)
            os.replace(tmp, target)
        except Exception:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass
            raise

    def _safe_read_file(
        self,
        rel_path: str,
        max_bytes: int,
        *,
        start_line: int | None = None,
        end_line: int | None = None,
    ) -> dict:
        resolved = self._safe_resolve_target(rel_path, allow_dir=False, allow_file=True)
        limit = min(int(max_bytes), MAX_LOG_READ_BYTES)
        file_size = resolved.stat().st_size
        sha256: str | None = None
        if file_size <= 4 * 1024 * 1024:
            sha256 = _sha256_bytes(resolved.read_bytes())

        if start_line is None and end_line is None:
            with resolved.open("rb") as fh:
                raw = fh.read(limit + 1)
            truncated = len(raw) > limit
            content = raw[:limit].decode("utf-8", errors="replace")
            out: dict = {
                "path": rel_path,
                "resolved_path": str(resolved),
                "content": content,
                "truncated": truncated,
            }
            if sha256 is not None:
                out["sha256"] = sha256
            return out

        s_line = max(1, int(start_line or 1))
        e_line = int(end_line) if end_line is not None else None
        selected: list[bytes] = []
        used_bytes = 0
        truncated = False
        total_lines = 0
        actual_end = s_line - 1
        with resolved.open("rb") as fh:
            for lineno, raw_line in enumerate(fh, 1):
                total_lines = lineno
                if lineno < s_line:
                    continue
                if e_line is not None and lineno > e_line:
                    if file_size > 4 * 1024 * 1024:
                        total_lines = -1
                        break
                    continue
                if truncated:
                    if file_size > 4 * 1024 * 1024:
                        total_lines = -1
                        break
                    continue
                if used_bytes + len(raw_line) > limit:
                    rem = max(0, limit - used_bytes)
                    if rem > 0:
                        selected.append(raw_line[:rem])
                        used_bytes += rem
                        actual_end = lineno
                    truncated = True
                    if file_size > 4 * 1024 * 1024:
                        total_lines = -1
                        break
                    continue
                selected.append(raw_line)
                used_bytes += len(raw_line)
                actual_end = lineno

        content = b"".join(selected).decode("utf-8", errors="replace")
        out = {
            "path": rel_path,
            "resolved_path": str(resolved),
            "content": content,
            "truncated": truncated,
            "start_line": s_line,
            "end_line": actual_end if selected else s_line - 1,
        }
        if total_lines >= 0:
            out["total_lines"] = total_lines
        if sha256 is not None:
            out["sha256"] = sha256
        return out

    def _safe_write_file(
        self,
        rel_path: str,
        content: str,
        *,
        overwrite: bool = False,
        append: bool = False,
        create_dirs: bool = True,
    ) -> dict:
        target = self._safe_resolve_write_target(rel_path, create_dirs=create_dirs)
        existed = target.exists()
        if existed and not overwrite and not append:
            raise FileExistsError(f"file already exists (pass overwrite=true or append=true): {target}")

        payload_bytes = content.encode("utf-8")
        if append and existed:
            prev_bytes = target.read_bytes()
            if len(prev_bytes) + len(payload_bytes) > MAX_WRITE_FILE_BYTES:
                raise ValueError(f"resulting file exceeds {MAX_WRITE_FILE_BYTES} bytes limit")
            final_bytes = prev_bytes + payload_bytes
            mode_label = "append"
        else:
            if len(payload_bytes) > MAX_WRITE_FILE_BYTES:
                raise ValueError(f"write_file content exceeds {MAX_WRITE_FILE_BYTES} bytes limit")
            final_bytes = payload_bytes
            mode_label = "overwrite" if existed else "create"

        self._atomic_write_bytes(target, final_bytes)
        return {
            "path": rel_path,
            "resolved_path": str(target),
            "bytes_written": len(payload_bytes),
            "total_bytes": len(final_bytes),
            "sha256": _sha256_bytes(final_bytes),
            "created": not existed,
            "mode": mode_label,
        }

    def _safe_edit_file(
        self,
        rel_path: str,
        edits: list[dict[str, str]],
        *,
        replace_all: bool = False,
        expected_sha256: str | None = None,
    ) -> dict:
        if self.policy_mode != "sandbox_exec":
            raise PermissionError("policy_denied: edit_file requires sandbox_exec policy_mode")
        resolved = self._safe_resolve_target(rel_path, allow_dir=False, allow_file=True)
        # Re-check write-specific rules (e.g., disallow editing inside .git/)
        self._assert_safe_parts(resolved.parts, for_write=True)
        raw_before = resolved.read_bytes()
        if b"\x00" in raw_before[:4096]:
            raise ValueError("edit_file refuses binary files containing NUL bytes")
        if len(raw_before) > MAX_WRITE_FILE_BYTES * 2:
            raise ValueError(f"edit_file target file too large ({len(raw_before)} bytes)")

        before_sha = _sha256_bytes(raw_before)
        if expected_sha256 and before_sha != expected_sha256.lower():
            raise ValueError(f"sha256 mismatch: expected {expected_sha256}, actual {before_sha}")

        before_text = raw_before.decode("utf-8")
        working = before_text
        total_replacements = 0
        for idx, op in enumerate(edits, 1):
            tgt = op["target"]
            rep = op["replacement"]
            count = working.count(tgt)
            if count == 0:
                raise ValueError(f"edit #{idx} target not found in {rel_path}")
            if count > 1 and not replace_all:
                raise ValueError(
                    f"edit #{idx} target matched {count} times in {rel_path}; add surrounding context or set replace_all=true"
                )
            working = working.replace(tgt, rep) if replace_all else working.replace(tgt, rep, 1)
            total_replacements += count if replace_all else 1

        after_bytes = working.encode("utf-8")
        if len(after_bytes) > MAX_WRITE_FILE_BYTES:
            raise ValueError(f"edited file exceeds {MAX_WRITE_FILE_BYTES} bytes limit")

        self._atomic_write_bytes(resolved, after_bytes)
        after_sha = _sha256_bytes(after_bytes)

        diff_lines = list(
            difflib.unified_diff(
                before_text.splitlines(keepends=True),
                working.splitlines(keepends=True),
                fromfile=f"a/{rel_path}",
                tofile=f"b/{rel_path}",
                n=2,
            )
        )
        diff_text = "".join(diff_lines)
        diff_truncated = len(diff_text.encode("utf-8")) > 8192
        if diff_truncated:
            diff_text = diff_text.encode("utf-8")[:8192].decode("utf-8", errors="ignore") + "\n...(diff truncated)"

        return {
            "path": rel_path,
            "resolved_path": str(resolved),
            "replacements": total_replacements,
            "before_sha256": before_sha,
            "after_sha256": after_sha,
            "bytes_total": len(after_bytes),
            "diff": diff_text,
            "diff_truncated": diff_truncated,
        }

    def _safe_tree_files(self, path: str, max_depth: int, max_entries: int) -> dict:
        roots = self._resolve_scan_roots(path)
        lines: list[str] = []
        count = 0
        truncated = False

        def walk(dir_path: pathlib.Path, prefix: str, depth: int) -> None:
            nonlocal count, truncated
            if truncated or depth > max_depth:
                return
            try:
                children = [
                    c
                    for c in sorted(dir_path.iterdir(), key=lambda p: (not p.is_dir(), p.name))
                    if not (
                        c.is_symlink()
                        or c.name in _SKIP_DIR_NAMES
                        or c.name in _BLOCKED_BASENAMES
                        or c.name.startswith(".env.")
                    )
                ]
            except OSError:
                return
            for idx, child in enumerate(children):
                if truncated:
                    return
                is_last = idx == len(children) - 1
                branch = "└── " if is_last else "├── "
                suffix = "/" if child.is_dir() else ""
                lines.append(f"{prefix}{branch}{child.name}{suffix}")
                count += 1
                if count >= max_entries:
                    truncated = True
                    return
                if child.is_dir() and depth < max_depth:
                    walk(child, prefix + ("    " if is_last else "│   "), depth + 1)

        for root in roots:
            if truncated:
                break
            lines.append(f"{root}/" if root.is_dir() else str(root))
            if root.is_dir():
                walk(root, "", 1)

        return {
            "roots": [str(r) for r in roots],
            "tree": "\n".join(lines),
            "entries_count": count,
            "truncated": truncated,
        }

    def _safe_secret_scan(self, path: str, max_results: int, timeout_s: float = 5.0) -> dict:
        roots = self._resolve_scan_roots(path)
        findings: list[dict] = []
        truncated = False
        timed_out = False
        files_scanned = 0
        deadline = time.monotonic() + max(1.0, float(timeout_s))

        def scan_file(fpath: pathlib.Path) -> None:
            nonlocal truncated, timed_out, files_scanned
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
            files_scanned += 1
            for lineno, line in enumerate(raw.decode("utf-8", errors="replace").splitlines(), 1):
                for rule_name, rx in _SECRET_SCAN_RULES:
                    m = rx.search(line)
                    if m:
                        findings.append({
                            "file": str(fpath),
                            "line": lineno,
                            "rule": rule_name,
                            "masked_preview": _mask_secret(m.group(0)),
                        })
                        if len(findings) >= max_results:
                            truncated = True
                            return

        def walk(dir_path: pathlib.Path) -> None:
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
                    walk(child)
                elif child.is_file():
                    scan_file(child)

        for root in roots:
            if truncated:
                break
            if root.is_file():
                scan_file(root)
            elif root.is_dir():
                walk(root)

        return {
            "findings": findings,
            "files_scanned": files_scanned,
            "truncated": truncated,
            "timed_out": timed_out,
        }

    def _safe_resolve_transfer_dest(self, raw_path: str, *, create_dirs: bool = True) -> pathlib.Path:
        if self.policy_mode != "sandbox_exec":
            raise PermissionError("policy_denied: file_chunk_write requires sandbox_exec policy_mode")
        if not self.allowed_roots:
            raise PermissionError("policy_denied: filesystem access disabled (no allowed_roots)")
        if not raw_path or "\x00" in raw_path:
            raise ValueError("invalid path")

        posix = pathlib.PurePosixPath(raw_path)
        self._assert_safe_parts(posix.parts)
        if ".git" in posix.parts or ".gnupg" in posix.parts:
            raise PermissionError("policy_denied: sensitive directory blocked")

        matched_root: pathlib.Path | None = None
        rel_parts: tuple[str, ...] = ()
        if raw_path.startswith("/"):
            norm = pathlib.Path(os.path.normpath(raw_path))
            for root in self.allowed_roots:
                if norm == root:
                    raise ValueError("cannot write directly to allowed_root directory")
                if root in norm.parents:
                    matched_root = root
                    rel_parts = norm.relative_to(root).parts
                    break
            if matched_root is None:
                raise PermissionError(f"policy_denied: path outside allowed_roots: {raw_path}")
        else:
            parts = posix.parts
            if not parts or any(p in ("", ".") for p in parts):
                raise ValueError("path traversal rejected")
            for root in self.allowed_roots:
                if (root.joinpath(*parts)).exists() or (root.joinpath(*parts[:-1])).exists():
                    matched_root = root
                    rel_parts = parts
                    break
            if matched_root is None:
                matched_root = self.allowed_roots[0]
                rel_parts = parts

        self._assert_safe_parts(rel_parts)
        if ".git" in rel_parts or ".gnupg" in rel_parts:
            raise PermissionError("policy_denied: sensitive directory blocked")

        candidate = matched_root
        for part in rel_parts:
            candidate = candidate / part
            if candidate.is_symlink():
                raise PermissionError("policy_denied: symlinks are rejected")

        parent = candidate.parent
        if parent.exists():
            resolved_parent = parent.resolve(strict=True)
            if resolved_parent != matched_root and matched_root not in resolved_parent.parents:
                raise PermissionError("policy_denied: parent escapes allowed_root")
        else:
            if not create_dirs:
                raise FileNotFoundError(f"parent directory does not exist: {parent}")
            anc = parent
            while not anc.exists() and anc != matched_root:
                anc = anc.parent
            resolved_anc = anc.resolve(strict=True)
            if resolved_anc != matched_root and matched_root not in resolved_anc.parents:
                raise PermissionError("policy_denied: ancestor escapes allowed_root")
            parent.mkdir(parents=True, exist_ok=True)

        if candidate.exists() and candidate.is_dir():
            raise IsADirectoryError(f"target path is a directory: {candidate}")
        return candidate

    def _safe_file_chunk_read(self, rel_path: str, offset: int, max_bytes: int) -> dict:
        resolved = self._safe_resolve_target(rel_path, allow_dir=False, allow_file=True)
        total_size = resolved.stat().st_size
        if total_size > MAX_TRANSFER_FILE_BYTES:
            raise ValueError(f"file exceeds transfer limit ({total_size} > {MAX_TRANSFER_FILE_BYTES} bytes)")
        limit = min(int(max_bytes), MAX_TRANSFER_CHUNK_BYTES)
        off = int(offset)
        if off > total_size:
            raise ValueError(f"offset {off} exceeds file size {total_size}")
        with resolved.open("rb") as fh:
            fh.seek(off)
            chunk = fh.read(limit)
        next_offset = off + len(chunk)
        eof = next_offset >= total_size
        return {
            "path": rel_path,
            "resolved_path": str(resolved),
            "filename": resolved.name,
            "offset": off,
            "bytes_read": len(chunk),
            "next_offset": next_offset,
            "total_size": total_size,
            "eof": eof,
            "data_b64": base64.b64encode(chunk).decode("ascii"),
        }

    def _safe_file_chunk_write(
        self,
        rel_path: str,
        transfer_id: str,
        offset: int,
        data_b64: str,
        *,
        final: bool = False,
        overwrite: bool = False,
        create_dirs: bool = True,
        expected_sha256: str | None = None,
    ) -> dict:
        target = self._safe_resolve_transfer_dest(rel_path, create_dirs=create_dirs)
        if target.exists() and not overwrite:
            raise FileExistsError(f"destination already exists (pass overwrite=true): {target}")

        try:
            chunk = base64.b64decode(data_b64.encode("ascii"), validate=True) if data_b64 else b""
        except Exception as exc:
            raise ValueError(f"invalid base64 chunk: {exc}") from exc
        if len(chunk) > MAX_TRANSFER_CHUNK_BYTES:
            raise ValueError(f"chunk exceeds {MAX_TRANSFER_CHUNK_BYTES} bytes")

        part_path = target.with_name(f".wagtail-xfer.{transfer_id}.part")
        if part_path.is_symlink():
            raise PermissionError("policy_denied: staging part file is a symlink")

        off = int(offset)
        if off == 0:
            if len(chunk) > MAX_TRANSFER_FILE_BYTES:
                raise ValueError(f"transfer exceeds {MAX_TRANSFER_FILE_BYTES} bytes")
            with part_path.open("wb") as fh:
                fh.write(chunk)
        else:
            if not part_path.is_file():
                raise FileNotFoundError(f"missing staging transfer {transfer_id} for offset {off}")
            cur_size = part_path.stat().st_size
            if cur_size != off:
                raise ValueError(f"offset mismatch for transfer {transfer_id}: expected {cur_size}, got {off}")
            if cur_size + len(chunk) > MAX_TRANSFER_FILE_BYTES:
                part_path.unlink(missing_ok=True)
                raise ValueError(f"transfer exceeds {MAX_TRANSFER_FILE_BYTES} bytes")
            with part_path.open("ab") as fh:
                fh.write(chunk)

        written_total = part_path.stat().st_size
        if not final:
            return {
                "path": rel_path,
                "resolved_path": str(target),
                "transfer_id": transfer_id,
                "bytes_received": written_total,
                "finalized": False,
            }

        # Finalize: stream-hash staging file and atomically replace target
        h = hashlib.sha256()
        with part_path.open("rb") as fh:
            while True:
                buf = fh.read(65536)
                if not buf:
                    break
                h.update(buf)
        actual_sha = h.hexdigest()
        if expected_sha256 and actual_sha != expected_sha256.lower():
            part_path.unlink(missing_ok=True)
            raise ValueError(f"sha256 mismatch: expected {expected_sha256}, actual {actual_sha}")

        if target.exists() and not overwrite:
            part_path.unlink(missing_ok=True)
            raise FileExistsError(f"destination already exists (pass overwrite=true): {target}")
        os.chmod(part_path, 0o644)
        os.replace(part_path, target)
        return {
            "path": rel_path,
            "resolved_path": str(target),
            "transfer_id": transfer_id,
            "total_bytes": written_total,
            "sha256": actual_sha,
            "finalized": True,
        }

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


"""Terminal sanitization, TUI/agent detection, and tmux control mixin for PythonWorker."""
from __future__ import annotations

import os
import pathlib
import re
import shutil
import subprocess
import time

from ..protocol import (
    TMUX_INTERRUPT_KEYS,
    TMUX_SESSION_RE,
    TMUX_TARGET_RE,
    normalize_tmux_agent,
)
from .fs_ops import _DANGEROUS_SHELL_RES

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




class TmuxWorkerMixin:
    """tmux_list, tmux_capture, tmux_new, tmux_send, tmux_interrupt, and tmux_kill."""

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


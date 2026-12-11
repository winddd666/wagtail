"""Modular PythonWorker subpackage (split from monolithic worker_py.py)."""
from __future__ import annotations

from .fs_ops import _BLOCKED_BASENAMES, _DANGEROUS_SHELL_RES, _SKIP_DIR_NAMES, _TMUX_MUTATION_SHELL_RE
from .http_client import PersistentHTTPClient, _resolve_http_proxy
from .runtime import PythonWorker, main
from .tmux_ops import (
    _ANSI_ESCAPE_RE,
    _detect_git_branch,
    _detect_pane_agent,
    _detect_tui_state,
    _sanitize_terminal_text,
)
from .transcript import (
    MAX_INITIAL_TRANSCRIPT_SCAN_BYTES,
    MAX_TRANSCRIPT_LINE_PARSE_BYTES,
    _fold_and_batch_dialogue_turns,
    _inspect_git_repo,
    _redact_transcript_text,
    _sanitize_git_remote_url,
)

__all__ = [
    "MAX_INITIAL_TRANSCRIPT_SCAN_BYTES",
    "MAX_TRANSCRIPT_LINE_PARSE_BYTES",
    "PersistentHTTPClient",
    "PythonWorker",
    "_ANSI_ESCAPE_RE",
    "_BLOCKED_BASENAMES",
    "_DANGEROUS_SHELL_RES",
    "_SKIP_DIR_NAMES",
    "_TMUX_MUTATION_SHELL_RE",
    "_detect_git_branch",
    "_detect_pane_agent",
    "_detect_tui_state",
    "_fold_and_batch_dialogue_turns",
    "_inspect_git_repo",
    "_redact_transcript_text",
    "_resolve_http_proxy",
    "_sanitize_git_remote_url",
    "_sanitize_terminal_text",
    "main",
]

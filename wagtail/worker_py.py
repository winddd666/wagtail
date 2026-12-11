"""Backward-compatible facade re-exporting wagtail.worker."""
from __future__ import annotations

from .worker import (
    MAX_INITIAL_TRANSCRIPT_SCAN_BYTES,
    MAX_TRANSCRIPT_LINE_PARSE_BYTES,
    PersistentHTTPClient,
    PythonWorker,
    _ANSI_ESCAPE_RE,
    _BLOCKED_BASENAMES,
    _DANGEROUS_SHELL_RES,
    _SKIP_DIR_NAMES,
    _TMUX_MUTATION_SHELL_RE,
    _detect_git_branch,
    _detect_pane_agent,
    _detect_tui_state,
    _fold_and_batch_dialogue_turns,
    _inspect_git_repo,
    _redact_transcript_text,
    _resolve_http_proxy,
    _sanitize_git_remote_url,
    _sanitize_terminal_text,
    main,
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

if __name__ == '__main__':
    raise SystemExit(main())

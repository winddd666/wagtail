"""Background & on-demand Logical Session digestor (Three-Layer LCM Zoom).

Polls online ``sandbox_exec`` workers for byte-offset CLI agent transcript deltas
(``agyp`` & ``codexp``) plus live ``tmux_list`` bindings, quietly pauses sessions
inactive for >= 7 days, and synthesizes incremental updates into:
1. Layer 1 (Standing Consensus): ``standing_context_md`` + ``decisions``
2. Layer 2 (Recent High-Res Context): ``summary_md`` + ``current_phase`` + ``next_actions``
3. Layer 3 (Collapsible Chapters): ``session_episodes`` (1-line TOC + denoised dialogue)
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json
import os
import pathlib
import re
import threading
import time
from typing import Callable

try:
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None  # type: ignore[assignment]

from .consolidate import _extract_json_object
from .core_state import (
    MAX_EPISODE_DIALOGUE_CHARS,
    MAX_SESSION_SUMMARY_CHARS,
    MAX_STANDING_CONTEXT_CHARS,
    VALID_MEMORY_KINDS,
    WagtailCoreStore,
)
from .llm import LLMProfile, OpenAICompatClient, resolve_llm_profile
from .protocol import MAX_TRANSCRIPT_CURSORS, sanitize_git_remote_url as _sanitize_git_remote_url


_SYNC_LOCK_GUARD = threading.Lock()
_PATH_SYNC_LOCKS: dict[str, threading.Lock] = {}
_GIT_URL_CLEAN_RE = re.compile(r"^(?:ssh://|https?://|git@)")
_PINNED_SESSION_RE = re.compile(r"\[logical_session:([A-Za-z0-9_-]{3,64})\]")
_GENERIC_CWD_RE = re.compile(r"^(?:/|/tmp|/root|/home/[^/]+(?:/\.config)?)$")


def _is_generic_cwd(path: str) -> bool:
    clean = (path or "").strip().rstrip("/") or "/"
    return bool(_GENERIC_CWD_RE.match(clean))


def _extract_pinned_session_id(dialogue_md: str) -> str:
    """Extract ``[logical_session:<id>]`` strictly from ``[User]`` turns (never assistant echoes)."""
    if not dialogue_md:
        return ""
    in_user = False
    for line in dialogue_md.splitlines():
        stripped = line.strip()
        if stripped == "[User]":
            in_user = True
            continue
        if stripped.startswith("[") and stripped.endswith("]") and stripped in ("[Assistant]", "[Tool]", "[System]"):
            in_user = False
            continue
        if in_user:
            m = _PINNED_SESSION_RE.search(line)
            if m:
                return m.group(1)
    return ""
_DISPOSITION_ALIASES = {
    "skip": "skip",
    "noop": "skip",
    "ignore": "skip",
    "update_session": "update_session",
    "update": "update_session",
    "new_session": "new_session",
    "new": "new_session",
    "create": "new_session",
    "create_session": "new_session",
}


def _strict_bool(val) -> bool:
    if isinstance(val, bool):
        return val
    if isinstance(val, str):
        return val.strip().lower() in ("true", "1", "yes")
    if isinstance(val, int):
        return val != 0
    return False


def _normalize_disposition(raw_val) -> str:
    clean = str(raw_val or "").strip().lower()
    mapped = _DISPOSITION_ALIASES.get(clean)
    if mapped is None:
        raise ValueError(f"invalid digest disposition {raw_val!r}; expected skip, update_session, or new_session")
    return mapped


def _unwrap_hub_task_result(raw: dict | None, *, worker_id: str, task_type: str) -> dict:
    """Unwrap ``HubClient.run_readonly_task`` task envelope (``{status, result, error}``)."""
    if not isinstance(raw, dict):
        raise RuntimeError(f"{task_type} returned non-object response")
    if "status" not in raw:
        return raw
    status = str(raw.get("status") or "").strip().lower()
    if status == "completed":
        inner = raw.get("result")
        return inner if isinstance(inner, dict) else {}
    err = str(raw.get("error") or "").strip()
    if status == "failed":
        raise RuntimeError(err or f"{task_type} failed on {worker_id}")
    raise RuntimeError(f"{task_type} not completed (status={status!r}{': ' + err if err else ''})")


def _get_path_thread_lock(store: WagtailCoreStore) -> threading.Lock:
    key = (
        f"db:{store.db_path.resolve()}"
        if store.state_dir is not None and str(store.db_path) != ":memory:"
        else f"mem:{id(store)}"
    )
    with _SYNC_LOCK_GUARD:
        lock = _PATH_SYNC_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _PATH_SYNC_LOCKS[key] = lock
        return lock


@contextmanager
def _acquire_sync_lock(store: WagtailCoreStore, *, blocking: bool):
    """Acquire both process-wide path lock and cross-process ``flock`` on ``state_dir``."""
    tlock = _get_path_thread_lock(store)
    if not tlock.acquire(blocking=blocking):
        yield False
        return
    lock_fd: int | None = None
    try:
        if fcntl is not None and store.state_dir is not None:
            lock_path = store.state_dir / ".session_sync.lock"
            lock_fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o600)
            flags = fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB)
            try:
                fcntl.flock(lock_fd, flags)
            except BlockingIOError:
                os.close(lock_fd)
                lock_fd = None
                yield False
                return
        yield True
    finally:
        if lock_fd is not None:
            try:
                if fcntl is not None:
                    fcntl.flock(lock_fd, fcntl.LOCK_UN)
            except OSError:
                pass
            try:
                os.close(lock_fd)
            except OSError:
                pass
        tlock.release()


def normalize_git_remote(url: str) -> str:
    """Normalize git SSH/HTTPS remote URLs to ``host/owner/repo`` lowercase."""
    raw = (url or "").strip()
    if not raw or "://" not in raw and "@" not in raw and "/" not in raw:
        return ""
    cleaned = _GIT_URL_CLEAN_RE.sub("", raw)
    # Convert scp-style host:owner/repo to host/owner/repo
    if ":" in cleaned and "/" in cleaned:
        first_colon = cleaned.find(":")
        first_slash = cleaned.find("/")
        if 0 < first_colon < first_slash:
            cleaned = cleaned[:first_colon] + "/" + cleaned[first_colon + 1 :]
    cleaned = cleaned.rstrip("/")
    if cleaned.endswith(".git"):
        cleaned = cleaned[:-4]
    return cleaned.lower()


def match_project_evidence(
    projects: list[dict],
    *,
    worker_id: str,
    cwd: str = "",
    git_root: str = "",
    git_remote_url: str = "",
    detected_repos: list[dict] | None = None,
) -> tuple[list[str], list[str], list[tuple[str, str]]]:
    """Return ``(strong_slugs, weak_cwd_slugs, learned_worker_paths)``.

    Strong evidence comes from files/repos actively touched in the transcript
    (``detected_repos``) or an explicit git remote URL. Startup ``cwd`` alone is
    treated as a weak hint so ad-hoc troubleshooting launched inside a repo dir
    does not force-bind into that project.
    """
    by_norm_remote: dict[str, str] = {}
    by_repo_basename: dict[str, list[str]] = {}
    for p in projects:
        slug = p["slug"]
        norm_r = normalize_git_remote(p.get("repo_url") or "")
        if norm_r:
            by_norm_remote[norm_r] = slug
            base = norm_r.rsplit("/", 1)[-1]
            if base:
                by_repo_basename.setdefault(base, []).append(slug)

    strong_scores: dict[str, int] = {}
    weak_scores: dict[str, int] = {}
    learned_paths: list[tuple[str, str]] = []

    repos_to_check: list[tuple[dict, bool]] = [(rep, True) for rep in (detected_repos or []) if isinstance(rep, dict)]
    if git_remote_url:
        repos_to_check.insert(
            0,
            (
                {
                    "root": git_root,
                    "remote_url": git_remote_url,
                    "hits": 5,
                },
                True,
            ),
        )
    elif git_root:
        # git_root without detected_repos or remote_url is only a startup-directory hint
        repos_to_check.append(({"root": git_root, "remote_url": "", "hits": 1}, False))

    for idx, (rep, is_strong) in enumerate(repos_to_check):
        target_scores = strong_scores if is_strong else weak_scores
        weight = max(1, 10 - idx * 2) + min(10, int(rep.get("hits") or 0))
        r_root = str(rep.get("root") or "").strip().rstrip("/")
        r_remote = normalize_git_remote(str(rep.get("remote_url") or ""))
        if r_remote and r_remote in by_norm_remote:
            slug = by_norm_remote[r_remote]
            strong_scores[slug] = strong_scores.get(slug, 0) + 100 + weight
            if worker_id and r_root:
                learned_paths.append((slug, f"{worker_id}:{r_root}"))
        elif r_remote:
            base = r_remote.rsplit("/", 1)[-1]
            for slug in by_repo_basename.get(base, []):
                strong_scores[slug] = strong_scores.get(slug, 0) + 40 + weight

        if r_root:
            root_base = pathlib.PurePosixPath(r_root).name.lower()
            for p in projects:
                slug = p["slug"]
                for lp in p.get("local_paths") or []:
                    lp_clean = str(lp).strip().rstrip("/")
                    if lp_clean in (r_root, f"{worker_id}:{r_root}") or (
                        lp_clean.startswith(f"{worker_id}:/")
                        and r_root.startswith(lp_clean.split(":", 1)[1] + "/")
                    ):
                        target_scores[slug] = target_scores.get(slug, 0) + 90 + weight
                if slug == root_base:
                    target_scores[slug] = target_scores.get(slug, 0) + 50 + weight

    clean_cwd = (cwd or "").strip().rstrip("/")
    if clean_cwd and not _is_generic_cwd(clean_cwd):
        cwd_base = pathlib.PurePosixPath(clean_cwd).name.lower()
        for p in projects:
            slug = p["slug"]
            for lp in p.get("local_paths") or []:
                lp_clean = str(lp).strip().rstrip("/")
                raw_lp = lp_clean.split(":", 1)[1] if ":" in lp_clean and lp_clean.split(":", 1)[1].startswith("/") else lp_clean
                if ":" in lp_clean and not lp_clean.startswith(f"{worker_id}:"):
                    continue
                if raw_lp and (clean_cwd == raw_lp or clean_cwd.startswith(raw_lp + "/")):
                    weak_scores[slug] = weak_scores.get(slug, 0) + 60
            if slug == cwd_base:
                weak_scores[slug] = weak_scores.get(slug, 0) + 25

    strong_ordered = [slug for slug, _ in sorted(strong_scores.items(), key=lambda kv: kv[1], reverse=True)][:6]
    strong_set = set(strong_ordered)
    weak_ordered = [
        slug for slug, _ in sorted(weak_scores.items(), key=lambda kv: kv[1], reverse=True) if slug not in strong_set
    ][:4]
    return strong_ordered, weak_ordered, learned_paths


def match_project_candidates(
    projects: list[dict],
    *,
    worker_id: str,
    cwd: str = "",
    git_root: str = "",
    git_remote_url: str = "",
    detected_repos: list[dict] | None = None,
) -> tuple[list[str], list[tuple[str, str]]]:
    """Return ``(ordered_candidate_slugs, learned_worker_paths)`` from repo/path signals."""
    strong, weak, learned_paths = match_project_evidence(
        projects,
        worker_id=worker_id,
        cwd=cwd,
        git_root=git_root,
        git_remote_url=git_remote_url,
        detected_repos=detected_repos,
    )
    return (strong + weak)[:6], learned_paths


def _build_digest_prompt(
    *,
    worker_id: str,
    delta: dict,
    prior_session_id: str,
    pinned_session_id: str = "",
    candidate_slugs: list[str],
    strong_candidate_slugs: list[str] | None = None,
    weak_cwd_slugs: list[str] | None = None,
    projects: list[dict],
    sessions: list[dict],
    episodes_by_session: dict[str, list[dict]],
) -> list[dict]:
    relevant_projects = []
    strong_list = list(strong_candidate_slugs) if strong_candidate_slugs is not None else list(candidate_slugs)
    weak_list = list(weak_cwd_slugs) if weak_cwd_slugs is not None else []
    cand_set = set(candidate_slugs) | set(strong_list) | set(weak_list)
    for p in projects:
        p_status = str(p.get("status") or "active")
        # Exclude cold/dormant/paused/archived projects unless explicitly matched by evidence
        if p_status in ("archived", "dormant", "paused") and p["slug"] not in cand_set:
            continue
        relevant_projects.append(
            {
                "slug": p["slug"],
                "name": p["name"],
                "status": p_status,
                "repo_url": p.get("repo_url") or "",
                "local_paths": (p.get("local_paths") or [])[:4],
            }
        )

    def _sess_priority(s: dict) -> tuple[int, str]:
        if s["session_id"] == prior_session_id:
            return (0, s["updated_at"])
        if s["project_slug"] in cand_set:
            return (1, s["updated_at"])
        if s["status"] == "active":
            return (2, s["updated_at"])
        return (3, s["updated_at"])

    sorted_sessions = sorted(sessions, key=_sess_priority)[:15]
    session_views = []
    for s in sorted_sessions:
        sid = s["session_id"]
        session_views.append(
            {
                "session_id": sid,
                "project_slug": s["project_slug"],
                "title": s["title"],
                "status": s["status"],
                "current_phase": s["current_phase"],
                "standing_context_md": s.get("standing_context_md") or "",
                "summary_md": s["summary_md"],
                "decisions": (s.get("decisions") or [])[:8],
                "next_actions": (s.get("next_actions") or [])[:5],
                "open_questions": (s.get("open_questions") or [])[:5],
                "recent_episodes": [
                    {"episode_id": ep["episode_id"], "title": ep["title"]}
                    for ep in (episodes_by_session.get(sid) or [])[:5]
                ],
            }
        )

    sanitized_repos = []
    for rep in delta.get("detected_repos") or []:
        if isinstance(rep, dict):
            sanitized_repos.append(
                {
                    **rep,
                    "remote_url": _sanitize_git_remote_url(str(rep.get("remote_url") or "")),
                }
            )

    payload = {
        "worker_id": worker_id,
        "agent_kind": delta.get("agent_kind"),
        "native_session_id": delta.get("native_session_id"),
        "cwd": delta.get("cwd"),
        "git_root": delta.get("git_root"),
        "git_branch": delta.get("git_branch"),
        "detected_repos": sanitized_repos,
        "prior_linked_session_id": prior_session_id,
        "pinned_session_id": pinned_session_id,
        "candidate_project_slugs": candidate_slugs,
        "strong_project_candidates": strong_list,
        "weak_cwd_hints": weak_list,
        "known_projects": relevant_projects[:30],
        "existing_sessions": session_views,
        "dialogue_delta": delta.get("dialogue_md") or "",
    }

    system = (
        "You are Wagtail's background Logical Session digestor maintaining Three-Layer LCM Zoom state. "
        "Analyze `dialogue_delta` (from a local CLI coding agent) and return STRICT JSON ONLY (no markdown prose outside JSON):\n"
        "{\n"
        '  "disposition": "skip" | "update_session" | "new_session",\n'
        '  "target_session_id": "existing session_id when disposition == update_session",\n'
        '  "close_session_id": "optional existing session_id to mark closed ONLY if explicitly superseded/finished",\n'
        '  "project_slug": "matching slug from known_projects (based on actual files/repos discussed, NOT blindly startup cwd), or empty string",\n'
        '  "title": "concise Chinese/English thread title (required for new_session; optional for update_session)",\n'
        '  "current_phase": "1-line current phase <= 120 chars",\n'
        f'  "standing_context_md": "Layer 1 durable consensus (<= {MAX_STANDING_CONTEXT_CHARS - 100} chars): overall roadmap order, '
        "settled AND rejected design options with brief WHY, and user's workflow/interaction preferences in this project. "
        'Preserve still-valid items from existing standing_context_md!",\n'
        f'  "summary_md": "Layer 2 high-res recent context (<= {MAX_SESSION_SUMMARY_CHARS - 200} chars): detailed, nuanced recap '
        'of recent discussions, trade-offs, touched files/PRs/branches, and immediate state",\n'
        '  "decisions": ["concrete decision or rejected option with brief reason (<= 8 items)"],\n'
        '  "next_actions": ["concrete next action (<= 5 items)"],\n'
        '  "open_questions": ["unresolved question if any (<= 5 items)"],\n'
        '  "episode": {\n'
        '    "fold": true | false,\n'
        '    "title": "1-line chapter title summarizing this work block",\n'
        '    "summary_md": "2-4 line outcome summary of this block"\n'
        "  },\n"
        '  "memory": {\n'
        '    "save": true | false,\n'
        '    "kind": "fact" | "incident" | "preference",\n'
        '    "scope": "project" | "global",\n'
        '    "title": "short title",\n'
        '    "content": "reusable technical gotcha or preference"\n'
        "  }\n"
        "}\n"
        "Rules:\n"
        "1. Default to 1 continuous main Logical Session per project (`update_session` if an active/paused session for that project/workstream already exists) — do NOT split a continuous project into separate sessions per PR!\n"
        "2. Set `episode.fold = true` ONLY when a distinct sub-milestone/PR just finished or the conversation clearly shifted to a new chapter within the session; set `episode.fold = false` (still providing `episode.title` & `episode.summary_md`) when continuing the same sub-topic.\n"
        "3. Use `new_session` ONLY when starting work on a project that has no matching session yet, OR a genuinely independent parallel workstream.\n"
        "4. Use `skip` for trivial one-off Q&A, quick config checks, or casual chat without ongoing tasks.\n"
        "5. Match the user's primary language (Chinese by default, keeping identifiers/paths/PR numbers verbatim).\n"
        "6. If `pinned_session_id` is non-empty, the user EXPLICITLY launched this window bound to that Logical Session — ALWAYS set `disposition=\"update_session\"` and `target_session_id=pinned_session_id` (unless `dialogue_delta` is purely empty/trivial).\n"
        "7. NEVER force-fit an unrelated or ad-hoc troubleshooting topic into a slug from `weak_cwd_hints` or `known_projects` merely because the terminal happened to start in that directory; set `project_slug` to `\"\"` (or `disposition=\"skip\"` for one-off checks) unless the dialogue actually works on that project's codebase/goals."
    )
    return [
        {"role": "system", "content": system},
        {"role": "user", "content": json.dumps(payload, ensure_ascii=False)},
    ]


def _resolve_digest_caller(
    chat_fn: Callable[[list[dict]], dict] | None,
    profile: LLMProfile | None,
    *,
    prefer_smart: bool = True,
) -> tuple[Callable[[list[dict]], dict] | None, str | None]:
    if chat_fn is not None:
        return chat_fn, "custom"
    eff = profile
    if eff is None and prefer_smart:
        eff = resolve_llm_profile("smart")
    if eff is None:
        eff = resolve_llm_profile("resident")
    if eff is None:
        return None, None
    client = OpenAICompatClient(eff)
    return (lambda msgs: client.chat(msgs, tools=None, temperature=0.1)), eff.model


def sync_logical_sessions(
    store: WagtailCoreStore,
    hub,
    *,
    chat_fn: Callable[[list[dict]], dict] | None = None,
    profile: LLMProfile | None = None,
    prefer_smart: bool = True,
    min_idle_s: int = 1200,
    lookback_hours: int = 48,
    max_files_per_worker: int = 5,
    max_batch_passes: int | None = None,
    max_chars_per_file: int = 12000,
    stale_days: int = 7,
    cool_project_days: int = 14,
    export_dir: str | pathlib.Path | None = None,
    blocking: bool = True,
    now_ts: float | None = None,
) -> dict:
    """Poll online dev workers, auto-pause 7d stale sessions, auto-cool idle projects, and digest deltas."""
    with _acquire_sync_lock(store, blocking=blocking) as acquired:
        if not acquired:
            return {
                "ok": True,
                "skipped": True,
                "reason": "sync_in_progress",
                "auto_paused": [],
                "auto_cooled_projects": [],
                "workers_scanned": [],
                "updated_sessions": [],
                "created_sessions": [],
                "closed_sessions": [],
                "episodes_recorded": [],
                "errors": [],
            }

        now_epoch = float(now_ts) if now_ts is not None else time.time()
        now_dt = datetime.fromtimestamp(now_epoch, tz=timezone.utc)
        now_iso = now_dt.strftime("%Y-%m-%dT%H:%M:%SZ")

        auto_paused: list[str] = []
        if stale_days > 0:
            stale_cutoff = (now_dt - timedelta(days=int(stale_days))).strftime("%Y-%m-%dT%H:%M:%SZ")
            auto_paused = store.auto_pause_stale_sessions(stale_cutoff, actor="session_sync")

        auto_cooled_projects: list[dict] = []
        if cool_project_days > 0:
            cool_cutoff = (now_dt - timedelta(days=int(cool_project_days))).strftime("%Y-%m-%dT%H:%M:%SZ")
            auto_cooled_projects = store.auto_cool_stale_projects(cool_cutoff, actor="session_sync")

        if hub is None:
            return {
                "ok": True,
                "skipped": True,
                "reason": "no_hub",
                "auto_paused": auto_paused,
                "auto_cooled_projects": auto_cooled_projects,
                "workers_scanned": [],
                "updated_sessions": [],
                "created_sessions": [],
                "closed_sessions": [],
                "episodes_recorded": [],
                "errors": [],
            }

        workers = hub.list_workers()
        eligible_workers = [
            w
            for w in workers
            if isinstance(w, dict)
            and w.get("online")
            and w.get("tier") != "tier0"
            and (
                "transcript_scan" in (w.get("capabilities") or [])
                or (not w.get("capabilities") and w.get("policy_mode") == "sandbox_exec")
            )
        ]

        if not eligible_workers:
            if auto_paused and export_dir:
                try:
                    store.export_markdown(export_dir)
                except Exception:
                    pass
            return {
                "ok": True,
                "skipped": False,
                "auto_paused": auto_paused,
                "workers_scanned": [],
                "updated_sessions": [],
                "created_sessions": [],
                "closed_sessions": [],
                "episodes_recorded": [],
                "errors": [],
            }

        since_mtime = max(0.0, now_epoch - float(lookback_hours) * 3600.0)
        eff_max_chars = max(500, min(32000, int(max_chars_per_file)))
        eff_max_passes = (
            max(1, min(10, int(max_batch_passes)))
            if max_batch_passes is not None
            else (3 if int(min_idle_s) == 0 else 2)
        )

        projects = store.list_projects()
        known_project_map = {p["slug"]: p for p in projects}
        errors: list[str] = []
        workers_scanned: list[str] = []
        updated_sessions: list[dict] = []
        created_sessions: list[dict] = []
        closed_sessions: list[str] = []
        episodes_recorded: list[dict] = []
        memories_added: list[str] = []
        skipped_deltas = 0
        live_tmux_by_worker: dict[str, list[dict]] = {}

        caller: Callable[[list[dict]], dict] | None = None
        llm_model: str | None = None
        caller_resolved = False
        pending_workers = list(eligible_workers)

        for pass_idx in range(eff_max_passes):
            if not pending_workers:
                break

            def _poll_one_worker(w_info: dict, *, fetch_tmux: bool = (pass_idx == 0)) -> tuple[str, dict | None, dict | None, str | None]:
                wid = str(w_info["worker_id"])
                w_caps = w_info.get("capabilities") or []
                existing_cursors = {
                    c["native_key"] if "native_key" in c else f"{c['agent_kind']}:{c['native_session_id']}": c["byte_offset"]
                    for c in store.list_transcript_cursors(worker_id=wid, limit=MAX_TRANSCRIPT_CURSORS)
                }
                scan_res = None
                tmux_res = None
                err_msg = None
                try:
                    raw_scan = hub.run_readonly_task(
                        wid,
                        "transcript_scan",
                        {
                            "cursors": existing_cursors,
                            "since_mtime": since_mtime,
                            "min_idle_s": int(min_idle_s),
                            "max_files": int(max_files_per_worker),
                            "max_chars_per_file": eff_max_chars,
                        },
                        wait_s=15.0,
                    )
                    scan_res = _unwrap_hub_task_result(raw_scan, worker_id=wid, task_type="transcript_scan")
                except Exception as exc:
                    err_msg = f"{wid}: transcript_scan failed: {exc}"
                if fetch_tmux and (not w_caps or "tmux_list" in w_caps):
                    try:
                        raw_tmux = hub.run_readonly_task(wid, "tmux_list", {}, wait_s=6.0)
                        tmux_res = _unwrap_hub_task_result(raw_tmux, worker_id=wid, task_type="tmux_list")
                    except Exception:
                        tmux_res = None
                return wid, scan_res, tmux_res, err_msg

            if len(pending_workers) > 1:
                with ThreadPoolExecutor(max_workers=min(4, len(pending_workers))) as pool:
                    polled = list(pool.map(_poll_one_worker, pending_workers))
            else:
                polled = [_poll_one_worker(pending_workers[0])]

            if pass_idx == 0:
                for wid, _, tmux_res, _ in polled:
                    if isinstance(tmux_res, dict):
                        panes = [
                            p
                            for p in (tmux_res.get("panes") or [])
                            if isinstance(p, dict) and p.get("agent") in ("agyp", "codexp", "agy", "codex")
                        ]
                        if panes:
                            live_tmux_by_worker[wid] = panes

            workers_with_more: set[str] = set()

            for wid, scan_res, _, err_msg in polled:
                if wid not in workers_scanned:
                    workers_scanned.append(wid)
                if err_msg:
                    errors.append(err_msg)
                if not isinstance(scan_res, dict):
                    continue

                for delta in scan_res.get("deltas") or []:
                    if not isinstance(delta, dict):
                        continue
                    agent_kind = str(delta.get("agent_kind") or "").strip()
                    native_id = str(delta.get("native_session_id") or "").strip()
                    raw_ckey = str(delta.get("cursor_key") or f"{agent_kind}:{native_id}").strip()
                    store_ckey = f"{wid}:{raw_ckey}"
                    new_offset = int(delta.get("new_offset") or 0)
                    has_more = bool(delta.get("has_more"))
                    file_mtime = float(delta.get("file_mtime") or 0.0)
                    dialogue_md = str(delta.get("dialogue_md") or "").strip()
                    cwd = str(delta.get("cwd") or "").strip()
                    git_root = str(delta.get("git_root") or "").strip()
                    git_branch = str(delta.get("git_branch") or "").strip()
                    git_remote = _sanitize_git_remote_url(str(delta.get("git_remote_url") or ""))
                    detected_repos = delta.get("detected_repos") or []

                    prior_cursor = store.get_transcript_cursor(store_ckey)
                    was_reset = bool(delta.get("reset"))
                    if (
                        not was_reset
                        and prior_cursor
                        and new_offset > 0
                        and int(prior_cursor["byte_offset"]) >= new_offset
                    ):
                        skipped_deltas += 1
                        continue

                    strong_slugs, weak_slugs, learned_paths = match_project_evidence(
                        list(known_project_map.values()),
                        worker_id=wid,
                        cwd=cwd,
                        git_root=git_root,
                        git_remote_url=git_remote,
                        detected_repos=detected_repos,
                    )
                    cand_slugs = (strong_slugs + weak_slugs)[:6]
                    for p_slug, w_path in learned_paths:
                        p_obj = known_project_map.get(p_slug)
                        if p_obj and w_path not in (p_obj.get("local_paths") or []):
                            updated_p = store.upsert_project(
                                p_slug,
                                local_paths=[*(p_obj.get("local_paths") or []), w_path],
                                actor="session_sync",
                            )
                            known_project_map[p_slug] = updated_p

                    # Fast-path 0-LLM cursor advance when new bytes contained zero dialogue text
                    if not dialogue_md:
                        store.upsert_transcript_cursor(
                            cursor_key=store_ckey,
                            worker_id=wid,
                            agent_kind=agent_kind,
                            native_session_id=native_id,
                            byte_offset=new_offset,
                            file_mtime=file_mtime,
                            cwd=git_root or cwd,
                        )
                        if has_more:
                            workers_with_more.add(wid)
                        skipped_deltas += 1
                        continue

                    if not caller_resolved:
                        caller, llm_model = _resolve_digest_caller(chat_fn, profile, prefer_smart=prefer_smart)
                        caller_resolved = True
                    if caller is None:
                        errors.append("no LLM profile available for session_sync digest")
                        break

                    prior_sid = prior_cursor["session_id"] if prior_cursor else ""
                    pinned_sid = _extract_pinned_session_id(dialogue_md)
                    if pinned_sid and store.get_session(pinned_sid) is not None:
                        prior_sid = pinned_sid
                    else:
                        pinned_sid = ""
                    if not cwd and prior_cursor and prior_cursor.get("cwd"):
                        cwd = prior_cursor["cwd"]
                        if not cand_slugs:
                            strong_slugs, weak_slugs, _ = match_project_evidence(
                                list(known_project_map.values()),
                                worker_id=wid,
                                cwd=cwd,
                            )
                            cand_slugs = (strong_slugs + weak_slugs)[:6]

                    # Reload live active/paused sessions so sequential deltas in one run see fresh state
                    live_sessions = [
                        *store.list_sessions(status="active", limit=30),
                        *store.list_sessions(status="paused", limit=20),
                    ]
                    seen_sids = {s["session_id"] for s in live_sessions}
                    if prior_sid and prior_sid not in seen_sids:
                        prior_sess = store.get_session(prior_sid)
                        if prior_sess is not None:
                            live_sessions.insert(0, prior_sess)

                    episodes_by_sid = {
                        s["session_id"]: store.list_episodes(session_id=s["session_id"], include_dialogue=False, limit=5)
                        for s in live_sessions[:15]
                    }

                    msgs = _build_digest_prompt(
                        worker_id=wid,
                        delta=delta,
                        prior_session_id=prior_sid,
                        pinned_session_id=pinned_sid,
                        candidate_slugs=cand_slugs,
                        strong_candidate_slugs=strong_slugs,
                        weak_cwd_slugs=weak_slugs,
                        projects=list(known_project_map.values()),
                        sessions=live_sessions,
                        episodes_by_session=episodes_by_sid,
                    )

                    try:
                        resp = caller(msgs)
                        raw_content = str((resp or {}).get("content") or "") if isinstance(resp, dict) else str(resp or "")
                        parsed = _extract_json_object(raw_content)
                        disp = _normalize_disposition(parsed.get("disposition", "skip"))
                    except Exception as exc:
                        # Do NOT advance transcript cursor on LLM or schema failure so next run retries losslessly
                        errors.append(f"{store_ckey}: digest failed: {exc}")
                        continue

                    # Resolve digest outside SQLite; commit the session, chapter and
                    # cursor together. The writer lock keeps archive finalization
                    # from racing the decision to append to a hot chapter.
                    with store.transcript_write_batch():
                        has_proj_key = "project_slug" in parsed
                        raw_proj = str(parsed.get("project_slug") or "").strip().lower()
                        if raw_proj in known_project_map:
                            eff_proj = raw_proj
                        elif has_proj_key and raw_proj == "":
                            # Respect explicit LLM decision that this is an unscoped/temporary conversation
                            # rather than force-binding to weak startup cwd hints.
                            eff_proj = ""
                        else:
                            # Only fall back to STRONG evidence (touched repos / git remote), never weak startup cwd
                            eff_proj = strong_slugs[0] if strong_slugs else ""

                        # Optional pull_only memory extraction (allowed even when disposition == 'skip')
                        mem_obj = parsed.get("memory")
                        if isinstance(mem_obj, dict) and _strict_bool(mem_obj.get("save")):
                            m_kind = str(mem_obj.get("kind") or "fact").strip().lower()
                            m_scope = str(mem_obj.get("scope") or ("project" if eff_proj else "global")).strip().lower()
                            m_title = str(mem_obj.get("title") or "").strip()
                            m_content = str(mem_obj.get("content") or "").strip()
                            if m_kind in VALID_MEMORY_KINDS and m_kind != "rule" and m_title and m_content:
                                if m_scope == "project" and not eff_proj:
                                    m_scope = "global"
                                added_m = store.add_memory(
                                    kind=m_kind,
                                    scope="project" if m_scope == "project" else "global",
                                    scope_id=eff_proj if m_scope == "project" else "",
                                    load_policy="pull_only",
                                    title=m_title[:160],
                                    content=m_content[:1200],
                                    source=f"session_sync:{wid}:{agent_kind}",
                                    actor="session_sync",
                                )
                                memories_added.append(added_m["id"])

                        if disp == "skip":
                            store.upsert_transcript_cursor(
                                cursor_key=store_ckey,
                                worker_id=wid,
                                agent_kind=agent_kind,
                                native_session_id=native_id,
                                byte_offset=new_offset,
                                file_mtime=file_mtime,
                                project_slug=eff_proj,
                                cwd=git_root or cwd,
                            )
                            if has_more:
                                workers_with_more.add(wid)
                            skipped_deltas += 1
                            continue

                        # Match optional live tmux target for this worker + repo/cwd
                        matched_tmux_target = ""
                        eff_dir = (git_root or cwd).rstrip("/")
                        for pane in live_tmux_by_worker.get(wid, []):
                            p_cwd = str(pane.get("cwd") or "").rstrip("/")
                            p_agent = str(pane.get("agent") or "")
                            if eff_dir and p_cwd and (p_cwd == eff_dir or p_cwd.startswith(eff_dir + "/") or eff_dir.startswith(p_cwd + "/")):
                                if not agent_kind or agent_kind.startswith(p_agent[:3]):
                                    matched_tmux_target = str(pane.get("target") or "")
                                    break

                        mtime_iso = (
                            datetime.fromtimestamp(file_mtime, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                            if file_mtime > 0
                            else now_iso
                        )
                        binding_entry = {
                            "worker_id": wid,
                            "agent": agent_kind,
                            "native_id": native_id,
                            "cwd": git_root or cwd,
                            "branch": git_branch,
                            "tmux_target": matched_tmux_target,
                            "last_active_at": mtime_iso,
                        }

                        close_sid = str(parsed.get("close_session_id") or "").strip()
                        if close_sid and store.get_session(close_sid) is not None:
                            store.update_session(
                                close_sid,
                                status="closed",
                                actor="session_sync",
                                action_name="session.auto_closed",
                            )
                            closed_sessions.append(close_sid)

                        target_sid = str(parsed.get("target_session_id") or "").strip()
                        if pinned_sid and disp != "skip":
                            disp = "update_session"
                            target_sid = pinned_sid
                        target_sess = store.get_session(target_sid) if target_sid else None
                        if disp == "update_session" and target_sess is None:
                            if prior_sid and store.get_session(prior_sid) is not None:
                                target_sid = prior_sid
                                target_sess = store.get_session(prior_sid)
                            else:
                                disp = "new_session"

                        p_title = str(parsed.get("title") or "").strip()
                        p_phase = str(parsed.get("current_phase") or "").strip()[:140]
                        p_standing = str(parsed.get("standing_context_md") or "").strip()
                        p_summary = str(parsed.get("summary_md") or "").strip()
                        p_decisions = [str(x).strip() for x in (parsed.get("decisions") or []) if str(x).strip()][:8]
                        p_next = [str(x).strip() for x in (parsed.get("next_actions") or []) if str(x).strip()][:5]
                        p_open = [str(x).strip() for x in (parsed.get("open_questions") or []) if str(x).strip()][:5]

                        if eff_proj and eff_proj in known_project_map and known_project_map[eff_proj].get("status") == "dormant":
                            warmed_p = store.upsert_project(eff_proj, status="active", actor="session_sync")
                            known_project_map[eff_proj] = warmed_p

                        if disp == "update_session" and target_sess is not None:
                            merged_workers = list(dict.fromkeys([*(target_sess.get("linked_workers") or []), wid]))
                            updated_sess = store.update_session(
                                target_sid,
                                project_slug=eff_proj if (eff_proj and not target_sess.get("project_slug")) else None,
                                title=p_title if (p_title and not target_sess.get("title")) else None,
                                status="active",
                                standing_context_md=p_standing if p_standing else None,
                                summary_md=p_summary if p_summary else None,
                                current_phase=p_phase if p_phase else None,
                                next_actions=p_next if p_next else None,
                                open_questions=p_open if "open_questions" in parsed else None,
                                decisions=p_decisions if p_decisions else None,
                                linked_workers=merged_workers,
                                upsert_bindings=[binding_entry],
                                source_client=agent_kind or target_sess.get("source_client"),
                                actor="session_sync",
                                action_name="session.synced",
                            )
                            final_sid = updated_sess["session_id"]
                            updated_sessions.append(
                                {
                                    "session_id": final_sid,
                                    "project_slug": updated_sess["project_slug"],
                                    "title": updated_sess["title"],
                                    "current_phase": updated_sess["current_phase"],
                                }
                            )
                        else:
                            eff_new_title = p_title or (
                                f"{eff_proj} 主线演进" if eff_proj else f"{agent_kind} 工作会话 ({native_id[:8]})"
                            )
                            created_sess = store.create_session(
                                project_slug=eff_proj,
                                title=eff_new_title[:160],
                                status="active",
                                standing_context_md=p_standing,
                                summary_md=p_summary,
                                current_phase=p_phase,
                                next_actions=p_next,
                                open_questions=p_open,
                                decisions=p_decisions,
                                linked_workers=[wid],
                                active_bindings=[binding_entry],
                                source_client=agent_kind,
                                actor="session_sync",
                            )
                            final_sid = created_sess["session_id"]
                            created_sessions.append(
                                {
                                    "session_id": final_sid,
                                    "project_slug": created_sess["project_slug"],
                                    "title": created_sess["title"],
                                    "current_phase": created_sess["current_phase"],
                                }
                            )

                        # Layer 3 Episode Persistence: rolling append on ongoing sub-topic, new chapter on fold
                        ep_raw = parsed.get("episode") if isinstance(parsed.get("episode"), dict) else {}
                        ep_fold = _strict_bool(ep_raw.get("fold"))
                        ep_title = str(ep_raw.get("title") or p_phase or f"{agent_kind} 增量推进").strip()[:180]
                        ep_summary = str(ep_raw.get("summary_md") or "").strip()

                        recent_eps = store.list_episodes(session_id=final_sid, include_dialogue=False, limit=1)
                        latest_ep = recent_eps[0] if recent_eps else None
                        same_native_ep = (
                            latest_ep
                            if (
                                latest_ep is not None
                                and not latest_ep.get("archive_uri")
                                and latest_ep.get("worker_id") == wid
                                and latest_ep.get("native_session_id") == native_id
                                and int(latest_ep.get("dialogue_chars") or 0) + len(dialogue_md) <= MAX_EPISODE_DIALOGUE_CHARS - 200
                            )
                            else None
                        )
                        if not ep_fold and same_native_ep is not None:
                            ep_saved = store.update_episode(
                                same_native_ep["episode_id"],
                                title=ep_title,
                                summary_md=ep_summary,
                                append_dialogue_md=dialogue_md,
                                git_branch=git_branch,
                                ended_at=mtime_iso,
                            )
                            episodes_recorded.append(
                                {"episode_id": ep_saved["episode_id"], "session_id": final_sid, "title": ep_saved["title"], "mode": "appended"}
                            )
                        else:
                            ep_saved = store.add_episode(
                                session_id=final_sid,
                                project_slug=eff_proj,
                                title=ep_title,
                                summary_md=ep_summary,
                                dialogue_md=dialogue_md,
                                worker_id=wid,
                                agent_kind=agent_kind,
                                native_session_id=native_id,
                                cwd=git_root or cwd,
                                git_branch=git_branch,
                                started_at=mtime_iso,
                                ended_at=mtime_iso,
                                actor="session_sync",
                            )
                            episodes_recorded.append(
                                {"episode_id": ep_saved["episode_id"], "session_id": final_sid, "title": ep_saved["title"], "mode": "created"}
                            )

                        # Commit cursor advance ONLY after session + episode writes succeeded
                        store.upsert_transcript_cursor(
                            cursor_key=store_ckey,
                            worker_id=wid,
                            agent_kind=agent_kind,
                            native_session_id=native_id,
                            byte_offset=new_offset,
                            file_mtime=file_mtime,
                            session_id=final_sid,
                            project_slug=eff_proj,
                            cwd=git_root or cwd,
                        )
                        if has_more:
                            workers_with_more.add(wid)

            pending_workers = [w for w in eligible_workers if str(w["worker_id"]) in workers_with_more]

        if export_dir and (
            auto_paused
            or auto_cooled_projects
            or updated_sessions
            or created_sessions
            or closed_sessions
            or episodes_recorded
            or memories_added
        ):
            try:
                store.export_markdown(export_dir)
            except Exception:
                pass

        return {
            "ok": True,
            "skipped": False,
            "llm_model": llm_model,
            "auto_paused": auto_paused,
            "auto_cooled_projects": auto_cooled_projects,
            "workers_scanned": workers_scanned,
            "skipped_deltas": skipped_deltas,
            "updated_sessions": updated_sessions,
            "created_sessions": created_sessions,
            "closed_sessions": closed_sessions,
            "episodes_recorded": episodes_recorded,
            "memories_added": memories_added,
            "errors": errors,
        }


def format_sync_report(res: dict) -> str:
    """Render a concise human-readable Telegram reply for ``/sync``."""
    if res.get("skipped"):
        reason = res.get("reason") or "无需同步"
        if reason == "sync_in_progress":
            return "⏳ 后台正在执行会话同步，请稍后再看 `/sessions`。"
        return f"未执行同步（{reason}）。"

    workers = res.get("workers_scanned") or []
    created = res.get("created_sessions") or []
    updated = res.get("updated_sessions") or []
    episodes = res.get("episodes_recorded") or []
    paused = res.get("auto_paused") or []
    cooled = res.get("auto_cooled_projects") or []
    errors = res.get("errors") or []

    lines = [
        f"🔄 **Logical Session 同步完成**（扫描机器：{', '.join(f'`{w}`' for w in workers) or '无在线开发机'}）"
    ]
    if not created and not updated and not paused and not cooled:
        lines.append("- 本次无新增实质对话增量（已是最新状态）。")
    for s in created:
        proj = f" (`{s['project_slug']}`)" if s.get("project_slug") else ""
        lines.append(f"- 🆕 新建 `{s['session_id']}`{proj}：{s['title']} — {s.get('current_phase') or '-'}")
    for s in updated:
        proj = f" (`{s['project_slug']}`)" if s.get("project_slug") else ""
        lines.append(f"- ✏️ 更新 `{s['session_id']}`{proj}：{s['title']} — {s.get('current_phase') or '-'}")
    if episodes:
        new_eps = [e for e in episodes if e.get("mode") == "created"]
        app_eps = [e for e in episodes if e.get("mode") == "appended"]
        lines.append(f"- 📚 历史章节：新增 {len(new_eps)} 章，续写 {len(app_eps)} 章")
    if paused:
        lines.append(f"- 💤 静默转暂停（>7天未动）：{', '.join(f'`{sid}`' for sid in paused)}")
    if cooled:
        cooled_str = ", ".join(f"`{c['slug']}`" for c in cooled)
        lines.append(f"- 🧊 项目自动变冷（dormant）：{cooled_str}")
    if errors:
        lines.append(f"- ⚠️ 告警：{'; '.join(errors[:2])}")
    return "\n".join(lines)

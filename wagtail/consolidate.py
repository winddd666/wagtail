"""Idempotent nightly memory consolidation and Project rollup for ``WagtailCoreStore``.

Key guarantees:
1. Skip when no work arrived since the last safe event checkpoint (unless ``force=True``).
2. Deterministic exact-duplicate suppression on ``pull_only`` items (keeping newest).
3. Schema-validated LLM synthesis (DeepSeek via ``model.chat`` or injected ``chat_fn``) that
   folds closed sessions into bounded ``Project.summary_md`` (<= 1500 chars) and supersedes
   overlapping ``pull_only`` facts — while NEVER creating or modifying ``always`` rules.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
import os
import pathlib
import re
import sys
import time
import uuid

from .core_state import (
    WagtailCoreStore,
    MAX_PROJECT_SUMMARY_CHARS,
    VALID_MEMORY_KINDS,
    VALID_MEMORY_SCOPES,
    utc_now,
)
from .llm import LLMProfile, OpenAICompatClient, resolve_llm_profile
from .memory_v2 import (
    DEFAULT_STALE_CONFIDENCE_THRESHOLD,
    archive_cold_episodes,
    sync_markdown_back,
)


_CODE_FENCE_RE = re.compile(r"^```(?:json)?\s*|\s*```$", re.IGNORECASE)


def _extract_json_object(raw_text: str) -> dict:
    cleaned = _CODE_FENCE_RE.sub("", (raw_text or "").strip()).strip()
    start = cleaned.find("{")
    end = cleaned.rfind("}")
    if start == -1 or end <= start:
        raise ValueError("LLM consolidation response did not contain a JSON object")
    data = json.loads(cleaned[start : end + 1])
    if not isinstance(data, dict):
        raise ValueError("LLM consolidation response root must be a JSON object")
    return data


def _find_exact_duplicates(memories: list[dict]) -> list[tuple[str, str]]:
    """Return ``(old_id, keep_id)`` pairs for exact duplicates among ``pull_only`` items.

    Assumes ``memories`` are already ordered newest-first (as returned by ``list_memories``).
    Preserve case, layout, and provenance; only tag order is immaterial.
    """
    seen: dict[tuple[str, str, str, str, str, tuple[str, ...], str, float], str] = {}
    dups: list[tuple[str, str]] = []
    for m in memories:
        if m["load_policy"] != "pull_only" or m["kind"] == "rule" or m["superseded_by"]:
            continue
        key = (
            m["kind"],
            m["scope"],
            m["scope_id"],
            m["title"],
            m["content"],
            tuple(sorted(m["tags"])),
            m["source"],
            m["confidence"],
        )
        if key in seen:
            dups.append((m["id"], seen[key]))
        else:
            seen[key] = m["id"]
    return dups


def _build_consolidation_prompt(projects: list[dict], sessions: list[dict], memories: list[dict]) -> list[dict]:
    payload = {
        "max_project_summary_chars": MAX_PROJECT_SUMMARY_CHARS,
        "projects": [
            {
                "slug": p["slug"],
                "name": p["name"],
                "status": p["status"],
                "summary_md": p["summary_md"],
            }
            for p in projects
        ],
        "sessions": [
            {
                "session_id": s["session_id"],
                "project_slug": s["project_slug"],
                "title": s["title"],
                "status": s["status"],
                "current_phase": s["current_phase"],
                "summary_md": s["summary_md"],
                "decisions": s["decisions"],
                "next_actions": s["next_actions"],
            }
            for s in sessions
            if s["status"] in ("closed", "active", "paused")
        ],
        "pull_only_memories": [
            {
                "id": m["id"],
                "kind": m["kind"],
                "scope": m["scope"],
                "scope_id": m["scope_id"],
                "title": m["title"],
                "content": m["content"],
                "effective_confidence": m.get("effective_confidence", m.get("confidence", 0.9)),
                "verify_count": m.get("verify_count", 1),
                "verified_at": m.get("verified_at", m["updated_at"]),
                "updated_at": m["updated_at"],
            }
            for m in memories
            if m["load_policy"] == "pull_only" and m["kind"] != "rule" and not m["superseded_by"]
        ],
    }
    system = (
        "You are Wagtail's nightly state consolidator. Return STRICT JSON only (no prose outside JSON) with keys:\n"
        '1. "project_summaries": [{"slug": str, "summary_md": str}] — concise project overviews strictly <= '
        f"{MAX_PROJECT_SUMMARY_CHARS} chars folding closed/active session outcomes without losing concrete identifiers.\n"
        '2. "supersede": [{"old_id": str, "replacement": {"kind": "fact|preference|incident|checkpoint", '
        '"scope": "global|project|session", "scope_id": str, "title": str, "content": str}}] — only when merging '
        "redundant pull_only items.\n"
        '3. "archive_ids": [str] — pull_only IDs clearly obsolete or decayed (low effective_confidence and superseded by newer project state).\n'
        "NEVER reference or touch rules/always policies. Omit fields that need no changes."
    )
    return [
        {"role": "system", "content": system},
        {"role": "user", "content": json.dumps(payload, ensure_ascii=False)},
    ]


def _safe_watermark(store, snapshot_seq: int, completion_seq: int, run_actor: str) -> int:
    """Advance through our writes, not through unseen events from another writer."""
    seen = snapshot_seq
    while seen < completion_seq:
        events = store.list_events(since_seq=seen, limit=100)
        if not events:
            break
        for event in events:
            if event["seq"] > completion_seq or event["actor"] != run_actor:
                return seen
            seen = event["seq"]
    return seen


def consolidate_store(
    store: WagtailCoreStore,
    *,
    chat_fn=None,
    profile: LLMProfile | None = None,
    export_dir: str | pathlib.Path | None = None,
    force: bool = False,
    dry_run: bool = False,
    cool_project_days: int = 14,
    archive_candidate_days: int = 30,
    stale_confidence_threshold: float = DEFAULT_STALE_CONFIDENCE_THRESHOLD,
    sync_markdown: bool = False,
    archive_cold_days: int | None = None,
    archive_dir: str | pathlib.Path | None = None,
    rclone_remote: str | None = None,
    now_ts: float | None = None,
) -> dict:
    """Run deterministic deduplication, lifecycle cooling, optional Markdown sync/cold archival, and LLM rollup."""
    now_epoch = float(now_ts) if now_ts is not None else time.time()
    now_dt = datetime.fromtimestamp(now_epoch, tz=timezone.utc)

    markdown_sync_res = None
    if sync_markdown:
        md_dir = export_dir if export_dir is not None else (store.state_dir / "markdown-view" if store.state_dir else None)
        if md_dir is not None:
            markdown_sync_res = sync_markdown_back(store, md_dir, actor="consolidate", dry_run=dry_run)

    latest = store.latest_event_id()
    last = int(store.get_meta("last_consolidation_event_id", "0") or 0)

    # Project cooling & stale diagnostics run even when no new events arrived if force or lifecycle maintenance applies
    cooled_projects: list[dict] = []
    if cool_project_days > 0 and not dry_run:
        cool_cutoff = (now_dt - timedelta(days=int(cool_project_days))).strftime("%Y-%m-%dT%H:%M:%SZ")
        cooled_projects = store.auto_cool_stale_projects(cool_cutoff, actor="consolidate")

    archive_cutoff = (now_dt - timedelta(days=max(1, int(archive_candidate_days)))).strftime("%Y-%m-%dT%H:%M:%SZ")
    archive_candidates = store.list_archive_candidate_projects(archive_cutoff)
    stale_memories = store.list_stale_memories(threshold=stale_confidence_threshold, now_ts=now_epoch, limit=50)

    cold_archive_res = None
    if archive_cold_days is not None and int(archive_cold_days) > 0:
        cold_archive_res = archive_cold_episodes(
            store,
            older_than_days=int(archive_cold_days),
            archive_dir=archive_dir,
            rclone_remote=rclone_remote,
            dry_run=dry_run,
            actor="consolidate",
            now_ts=now_epoch,
        )

    latest_after_maint = store.latest_event_id()
    if not force and latest_after_maint <= last and not cooled_projects:
        return {
            "ok": True,
            "skipped": True,
            "reason": "no_new_events",
            "latest_event_id": latest,
            "last_consolidation_event_id": last,
            "llm_used": False,
            "cooled_projects": cooled_projects,
            "archive_candidates": archive_candidates,
            "stale_memories": [{"id": m["id"], "title": m["title"], "effective_confidence": m["effective_confidence"]} for m in stale_memories],
            "markdown_sync": markdown_sync_res,
            "cold_archive": cold_archive_res,
        }

    run_actor = f"consolidate:{uuid.uuid4().hex}"
    memories = store.list_memories(load_policy="pull_only", include_archived=False, include_superseded=False, limit=500)
    dups = _find_exact_duplicates(memories)
    duplicate_ids = {old_id for old_id, _ in dups}
    # Both preview and live runs plan from the post-dedup view. Backfill
    # older entries when duplicates leave room in the model's 500-item cap.
    candidates = memories
    if duplicate_ids and len(memories) == 500:
        candidates = store.list_memories(
            load_policy="pull_only", include_archived=False,
            include_superseded=False, limit=500 + len(duplicate_ids),
        )
    active_pull = [m for m in candidates if m["id"] not in duplicate_ids][:500]
    superseded_ids: list[dict] = []
    for old_id, keep_id in dups:
        if not dry_run:
            store.supersede_memory(old_id, keep_id, actor=run_actor)
        superseded_ids.append({"old_id": old_id, "superseded_by": keep_id, "reason": "exact_duplicate"})

    projects = store.list_projects()
    sessions = store.list_sessions(limit=200)

    llm_used = False
    llm_reason = "skipped"
    llm_model = None
    updated_projects: list[str] = []
    archived_ids: list[str] = []
    merged_replacements: list[str] = []

    has_work = bool(projects or sessions or len(active_pull) > 1)
    eff_profile = None
    caller = chat_fn
    if caller is None and has_work:
        eff_profile = profile or resolve_llm_profile("resident")
        if eff_profile is not None:
            client = OpenAICompatClient(eff_profile)
            caller = lambda msgs: client.chat(msgs, tools=None, temperature=0.0)
            llm_model = eff_profile.model

    if has_work and caller is not None:
        msgs = _build_consolidation_prompt(projects, sessions, active_pull)
        resp = caller(msgs)
        content = ""
        if isinstance(resp, dict):
            content = str(resp.get("content") or "")
        parsed = _extract_json_object(content)
        llm_used = True
        llm_reason = "applied" if not dry_run else "dry_run"

        known_projects = {p["slug"] for p in projects}
        by_id = {m["id"]: m for m in active_pull}

        for item in parsed.get("project_summaries") or []:
            if not isinstance(item, dict):
                continue
            slug = str(item.get("slug") or "").strip()
            summary = str(item.get("summary_md") or "").strip()
            if not slug or slug not in known_projects or not summary:
                continue
            if len(summary) > MAX_PROJECT_SUMMARY_CHARS:
                summary = summary[: MAX_PROJECT_SUMMARY_CHARS - 3].rstrip() + "..."
            updated_projects.append(slug)
            if not dry_run:
                store.upsert_project(slug, summary_md=summary, actor=run_actor)

        for sup in parsed.get("supersede") or []:
            if not isinstance(sup, dict):
                continue
            old_id = str(sup.get("old_id") or "").strip()
            repl = sup.get("replacement")
            old_mem = by_id.get(old_id)
            if not old_mem or old_mem["load_policy"] != "pull_only" or old_mem["kind"] == "rule":
                continue
            if not isinstance(repl, dict):
                continue
            r_kind = str(repl.get("kind") or old_mem["kind"]).strip()
            r_scope = str(repl.get("scope") or old_mem["scope"]).strip()
            r_scope_id = str(repl.get("scope_id") if repl.get("scope_id") is not None else old_mem["scope_id"]).strip()
            r_title = str(repl.get("title") or "").strip()
            r_content = str(repl.get("content") or "").strip()
            if (
                r_kind not in VALID_MEMORY_KINDS
                or r_kind == "rule"
                or r_scope not in VALID_MEMORY_SCOPES
                or not r_title
                or not r_content
            ):
                continue
            merged_replacements.append(old_id)
            if not dry_run:
                store.add_memory(
                    kind=r_kind,
                    scope=r_scope,
                    scope_id=r_scope_id,
                    load_policy="pull_only",
                    title=r_title,
                    content=r_content,
                    source="consolidate",
                    supersede_ids=[old_id],
                    actor=run_actor,
                )

        for aid in parsed.get("archive_ids") or []:
            mid = str(aid or "").strip()
            target = by_id.get(mid)
            if not target or target["load_policy"] != "pull_only" or target["kind"] == "rule":
                continue
            archived_ids.append(mid)
            if not dry_run:
                store.forget_memory(
                    mid,
                    user_explicit_confirm=True,
                    reason="nightly consolidation archive",
                    actor=run_actor,
                )
    elif not has_work:
        llm_reason = "no_candidate_items"
    else:
        llm_reason = "no_api_key"

    exported_path = None
    if not dry_run:
        completion_seq = store.record_event(
            run_actor,
            "consolidate.completed",
            "meta",
            "last_consolidation_event_id",
            {
                "duplicates": len(superseded_ids),
                "updated_projects": updated_projects,
                "merged": merged_replacements,
                "archived": archived_ids,
                "llm_used": llm_used,
            },
        )
        new_watermark = _safe_watermark(store, latest_after_maint, completion_seq, run_actor)
        store.set_meta("last_consolidation_event_id", str(new_watermark))
        store.set_meta("last_consolidation_ts", utc_now())
        if export_dir is not None or store.state_dir is not None:
            exported_path = str(store.export_markdown(export_dir))

    return {
        "ok": True,
        "skipped": False,
        "dry_run": bool(dry_run),
        "llm_used": llm_used,
        "llm_reason": llm_reason,
        "llm_model": llm_model,
        "duplicates_superseded": superseded_ids,
        "updated_projects": updated_projects,
        "cooled_projects": cooled_projects,
        "archive_candidates": archive_candidates,
        "stale_memories": [
            {"id": m["id"], "title": m["title"], "effective_confidence": m["effective_confidence"]}
            for m in stale_memories
        ],
        "merged_superseded": merged_replacements,
        "archived_ids": archived_ids,
        "markdown_sync": markdown_sync_res,
        "cold_archive": cold_archive_res,
        "exported_to": exported_path,
        "last_consolidation_event_id": int(store.get_meta("last_consolidation_event_id", "0") or 0),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Wagtail Core Nightly Consolidator")
    parser.add_argument(
        "--state-dir",
        default=os.environ.get("WAGTAIL_CORE_STATE_DIR") or "/opt/wagtail/state",
    )
    parser.add_argument("--export-dir", default=None)
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--cool-project-days", type=int, default=14)
    parser.add_argument("--sync-markdown", action="store_true")
    parser.add_argument("--archive-days", type=int, default=None)
    parser.add_argument("--archive-dir", default=None)
    parser.add_argument("--rclone-remote", default=None)
    args = parser.parse_args(argv)

    store = WagtailCoreStore(args.state_dir)
    try:
        res = consolidate_store(
            store,
            export_dir=args.export_dir,
            force=bool(args.force),
            dry_run=bool(args.dry_run),
            cool_project_days=int(args.cool_project_days),
            sync_markdown=bool(args.sync_markdown),
            archive_cold_days=args.archive_days,
            archive_dir=args.archive_dir,
            rclone_remote=args.rclone_remote,
        )
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0
    except Exception as exc:
        print(json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 1
    finally:
        store.close()


if __name__ == "__main__":
    raise SystemExit(main())

"""Agent/MCP tool wrappers around ``WagtailCoreStore`` (4 focused tools).

Exposes:
1. ``context_index`` — zero-prose metadata listing of projects, logical sessions, and pull-only memory titles
2. ``session_manage`` — list/create/resume/pause/close/archive Logical Sessions (with 2s Hub probe on resume)
3. ``plan_manage`` — update structured ``current_phase``, ``next_actions``, ``open_questions``, ``decisions``, ``linked_workers``/``linked_jobs``
4. ``memory_manage`` — search/list/remember/forget scoped memories & upsert project metadata, enforcing anti-nagging ``SILENT_FRAMING`` and confirmation gates
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout
import json
import pathlib
from typing import Callable

from tool_registry import Parameter, Tool

from .core_state import WagtailCoreStore, SILENT_FRAMING
from .session_sync import sync_logical_sessions


def _probe_hub_snapshot(hub, linked_workers: list[str], linked_jobs: list[str]) -> dict:
    """Best-effort live Hub query used during ``session_manage(resume)``."""
    workers = hub.list_workers()
    by_id = {w.get("worker_id"): w for w in workers if isinstance(w, dict)}
    worker_states = {}
    for wid in linked_workers:
        w = by_id.get(wid)
        if w is None:
            worker_states[wid] = {"present": False}
        else:
            worker_states[wid] = {
                "present": True,
                "online": bool(w.get("online")),
                "status": w.get("status"),
                "role": w.get("role", ""),
                "capabilities": w.get("capabilities", []),
            }
    job_states = {}
    if linked_jobs and linked_workers:
        # Query job_status only on online linked workers; stop after first hit per job
        remaining = list(linked_jobs)
        for wid in linked_workers:
            w = by_id.get(wid)
            if not w or not w.get("online"):
                continue
            for job_id in list(remaining):
                try:
                    res = hub.run_readonly_task(wid, "job_status", {"job_id": job_id}, wait_s=1.5)
                    job_states[job_id] = {"worker_id": wid, "result": res}
                    remaining.remove(job_id)
                except Exception as exc:
                    job_states[job_id] = {"worker_id": wid, "error": str(exc)}
    return {
        "ok": True,
        "workers": worker_states,
        "jobs": job_states,
    }


def _bounded_probe(fn: Callable[[], dict], timeout_s: float = 2.0) -> dict:
    """Run ``fn`` in a short-lived worker thread without holding store locks."""
    pool = ThreadPoolExecutor(max_workers=1)
    fut = pool.submit(fn)
    try:
        return fut.result(timeout=timeout_s)
    except FutureTimeout:
        return {"ok": False, "error": f"hub probe timed out after {timeout_s:.1f}s"}
    except Exception as exc:
        return {"ok": False, "error": str(exc)}
    finally:
        pool.shutdown(wait=False, cancel_futures=True)


class CoreStateTools:
    """Provides the 4 Wagtail Core State tools backed by ``WagtailCoreStore``."""

    def __init__(
        self,
        store: WagtailCoreStore,
        *,
        hub=None,
        actor: str = "agent",
        export_dir: str | pathlib.Path | None = None,
        hub_probe_timeout_s: float = 2.0,
        hub_probe_fn: Callable[[list[str], list[str]], dict] | None = None,
        sync_chat_fn: Callable[[list[dict]], dict] | None = None,
    ):
        self.store = store
        self.hub = hub
        self.actor = actor
        self.export_dir = pathlib.Path(export_dir) if export_dir else None
        self.hub_probe_timeout_s = float(hub_probe_timeout_s)
        self.hub_probe_fn = hub_probe_fn
        self.sync_chat_fn = sync_chat_fn

    def _maybe_export(self) -> None:
        if self.export_dir is not None:
            try:
                self.store.export_markdown(self.export_dir)
            except Exception:
                pass

    def _run_json(self, fn) -> str:
        try:
            res = fn()
        except Exception as exc:
            return json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False, indent=2)
        return json.dumps(res, ensure_ascii=False, indent=2)

    def _handle_context_index(
        self,
        project_slug: str | None = None,
        status: str | None = None,
    ) -> str:
        return self._run_json(
            lambda: {
                "ok": True,
                **self.store.context_index(project_slug=project_slug, status=status),
            }
        )

    def _handle_session_manage(
        self,
        action: str,
        session_id: str | None = None,
        project_slug: str | None = None,
        title: str | None = None,
        status: str | None = None,
        current_phase: str | None = None,
        standing_context_md: str | None = None,
        summary_md: str | None = None,
        source_client: str | None = None,
        linked_workers: list[str] | None = None,
        linked_jobs: list[str] | None = None,
        expected_version: int | None = None,
        query: str | None = None,
        episode_id: str | None = None,
    ) -> str:
        act = (action or "").strip().lower()

        def _op() -> dict:
            if act == "list":
                if query:
                    items = self.store.search_sessions(query, project_slug=project_slug, status=status, limit=20)
                else:
                    items = self.store.list_sessions(project_slug=project_slug, status=status, limit=20)
                return {"ok": True, "sessions": items}

            if act == "create":
                if not title:
                    raise ValueError("title is required when action='create'")
                sess = self.store.create_session(
                    session_id=session_id,
                    project_slug=project_slug or "",
                    title=title,
                    status=status or "active",
                    standing_context_md=standing_context_md or "",
                    summary_md=summary_md or "",
                    current_phase=current_phase or "",
                    linked_workers=linked_workers,
                    linked_jobs=linked_jobs,
                    source_client=source_client or "",
                    actor=self.actor,
                )
                self.store.mark_session_activities_folded(session_id)
                self._maybe_export()
                return {"ok": True, "session": sess}

            if act == "resume":
                if not session_id:
                    raise ValueError("session_id is required when action='resume'")
                sess = self.store.get_session(session_id)
                if sess is None:
                    raise KeyError(f"unknown logical session: {session_id}")
                if status and status != sess["status"]:
                    sess = self.store.update_session(
                        session_id,
                        status=status,
                        source_client=source_client,
                        expected_version=expected_version,
                        actor=self.actor,
                        action_name="session.resumed",
                    )
                else:
                    self.store.record_event(
                        self.actor,
                        "session.resumed",
                        "logical_session",
                        session_id,
                        {"source_client": source_client or ""},
                    )
                project = self.store.get_project(sess["project_slug"]) if sess["project_slug"] else None
                episodes_toc = self.store.list_episodes(
                    session_id=session_id, include_dialogue=False, limit=15
                )
                sess_mems = self.store.list_memories(
                    scope="session", scope_id=session_id, include_archived=False, limit=6
                )
                proj_mems = (
                    self.store.list_memories(
                        scope="project", scope_id=sess["project_slug"], include_archived=False, limit=6
                    )
                    if sess["project_slug"]
                    else []
                )
                # Bounded live Hub probe performed OUTSIDE any store lock
                live_probe = None
                workers = sess.get("linked_workers") or []
                jobs = sess.get("linked_jobs") or []
                if workers or jobs:
                    if self.hub_probe_fn is not None:
                        live_probe = _bounded_probe(
                            lambda: self.hub_probe_fn(workers, jobs),
                            timeout_s=self.hub_probe_timeout_s,
                        )
                    elif self.hub is not None:
                        live_probe = _bounded_probe(
                            lambda: _probe_hub_snapshot(self.hub, workers, jobs),
                            timeout_s=self.hub_probe_timeout_s,
                        )
                recent_activities = self.store.list_session_activities(
                    session_id, only_unfolded=True, limit=25
                )
                return {
                    "ok": True,
                    "framing": SILENT_FRAMING,
                    "session": sess,
                    "project": project,
                    "episodes_toc": episodes_toc,
                    "recent_unfolded_activities": recent_activities,
                    "recent_session_memories": sess_mems,
                    "recent_project_memories": proj_mems,
                    "live_hub_probe": live_probe,
                }

            if act == "fork":
                if not session_id:
                    raise ValueError("session_id is required when action='fork'")
                src = self.store.get_session(session_id)
                if src is None:
                    raise KeyError(f"unknown logical session: {session_id}")
                fork_title = (title or "").strip() or f"{src['title']} (支线)"
                fork_proj = (project_slug if project_slug is not None else src.get("project_slug")) or ""
                src_standing = (src.get("standing_context_md") or "").strip()
                fork_standing = (standing_context_md if standing_context_md is not None else src_standing) or ""
                src_summary = (src.get("summary_md") or "").strip()
                fork_header = f"[Forked from {src['session_id']}: {src['title']}]"
                default_summary = f"{fork_header}\n\n{src_summary}".strip() if src_summary else fork_header
                fork_summary = (summary_md if summary_md is not None else default_summary) or ""
                src_phase = (src.get("current_phase") or "").strip()
                default_phase = f"Fork自 {src['session_id']}: {src_phase}" if src_phase else f"Fork自 {src['session_id']}"
                fork_phase = ((current_phase or "").strip() or default_phase)[:140]
                fork_workers = linked_workers if linked_workers is not None else list(src.get("linked_workers") or [])
                forked = self.store.create_session(
                    project_slug=fork_proj,
                    title=fork_title[:160],
                    status=status or "active",
                    standing_context_md=fork_standing,
                    summary_md=fork_summary,
                    current_phase=fork_phase,
                    decisions=list(src.get("decisions") or []),
                    linked_workers=fork_workers,
                    linked_jobs=linked_jobs,
                    source_client=source_client or src.get("source_client") or "",
                    actor=self.actor,
                )
                self.store.record_event(
                    self.actor,
                    "session.forked",
                    "logical_session",
                    forked["session_id"],
                    {"parent_session_id": src["session_id"], "project_slug": fork_proj},
                )
                self._maybe_export()
                return {"ok": True, "forked_from": src["session_id"], "session": forked}

            if act == "expand":
                if episode_id:
                    ep = self.store.get_episode(episode_id, include_dialogue=True)
                    if ep is None:
                        raise KeyError(f"unknown episode_id: {episode_id}")
                    return {"ok": True, "framing": SILENT_FRAMING, "episode": ep}
                items = self.store.search_episodes(
                    query or "",
                    session_id=session_id,
                    project_slug=project_slug,
                    include_dialogue=True,
                    limit=5,
                )
                return {"ok": True, "framing": SILENT_FRAMING, "episodes": items}

            if act == "sync":
                return sync_logical_sessions(
                    self.store,
                    self.hub,
                    chat_fn=self.sync_chat_fn,
                    min_idle_s=0,
                    export_dir=self.export_dir,
                    blocking=True,
                )

            if act == "rebind":
                if not session_id:
                    raise ValueError("session_id is required when action='rebind'")
                sess = self.store.rebind_session_project(
                    session_id,
                    project_slug or "",
                    expected_version=expected_version,
                    actor=self.actor,
                )
                self._maybe_export()
                return {"ok": True, "session": sess}

            if act in ("pause", "close", "archive"):
                if not session_id:
                    raise ValueError(f"session_id is required when action={act!r}")
                target_status = {"pause": "paused", "close": "closed", "archive": "archived"}[act]
                sess = self.store.update_session(
                    session_id,
                    status=target_status,
                    current_phase=current_phase,
                    standing_context_md=standing_context_md,
                    summary_md=summary_md,
                    source_client=source_client,
                    expected_version=expected_version,
                    actor=self.actor,
                    action_name=f"session.{target_status}",
                )
                self.store.mark_session_activities_folded(session_id)
                self._maybe_export()
                return {"ok": True, "session": sess}

            raise ValueError(
                f"unknown action {action!r}; expected one of list, create, resume, fork, expand, sync, rebind, pause, close, archive"
            )

        return self._run_json(_op)

    def _handle_plan_manage(
        self,
        session_id: str,
        current_phase: str | None = None,
        standing_context_md: str | None = None,
        summary_md: str | None = None,
        next_actions: list[str] | None = None,
        open_questions: list[str] | None = None,
        decisions: list[str] | None = None,
        append_decisions: list[str] | None = None,
        linked_workers: list[str] | None = None,
        linked_jobs: list[str] | None = None,
        expected_version: int | None = None,
    ) -> str:
        def _op() -> dict:
            sess = self.store.update_session(
                session_id,
                current_phase=current_phase,
                standing_context_md=standing_context_md,
                summary_md=summary_md,
                next_actions=next_actions,
                open_questions=open_questions,
                decisions=decisions,
                append_decisions=append_decisions,
                linked_workers=linked_workers,
                linked_jobs=linked_jobs,
                expected_version=expected_version,
                actor=self.actor,
                action_name="plan.updated",
            )
            self.store.mark_session_activities_folded(session_id)
            self._maybe_export()
            return {"ok": True, "session": sess}

        return self._run_json(_op)

    def _handle_memory_manage(
        self,
        action: str,
        query: str | None = None,
        kind: str | None = None,
        scope: str | None = None,
        scope_id: str | None = None,
        load_policy: str | None = None,
        title: str | None = None,
        content: str | None = None,
        tags: list[str] | None = None,
        source: str | None = None,
        memory_id: str | None = None,
        supersede_ids: list[str] | None = None,
        reason: str | None = None,
        user_explicit_confirm: bool = False,
        project_slug: str | None = None,
        project_name: str | None = None,
        project_status: str | None = None,
        summary_md: str | None = None,
        primary_machine: str | None = None,
        repo_url: str | None = None,
        local_paths: list[str] | None = None,
        limit: int = 10,
    ) -> str:
        act = (action or "").strip().lower()

        def _op() -> dict:
            if act == "search":
                items = self.store.search_memories(
                    query or "",
                    scope=scope,
                    scope_id=scope_id,
                    kind=kind,
                    limit=limit or 10,
                )
                return {"ok": True, "framing": SILENT_FRAMING, "memories": items}

            if act == "list":
                items = self.store.list_memories(
                    kind=kind,
                    scope=scope,
                    scope_id=scope_id,
                    load_policy=load_policy,
                    limit=limit or 25,
                )
                return {"ok": True, "framing": SILENT_FRAMING, "memories": items}

            if act == "remember":
                mem = self.store.add_memory(
                    memory_id=memory_id,
                    kind=kind or "fact",
                    scope=scope or "global",
                    scope_id=scope_id or "",
                    load_policy=load_policy or "pull_only",
                    title=title or "",
                    content=content or "",
                    tags=tags,
                    source=source or self.actor,
                    user_explicit_confirm=bool(user_explicit_confirm),
                    supersede_ids=supersede_ids,
                    actor=self.actor,
                )
                self._maybe_export()
                return {"ok": True, "memory": mem}

            if act == "forget":
                if not memory_id:
                    raise ValueError("memory_id is required when action='forget'")
                mem = self.store.forget_memory(
                    memory_id,
                    user_explicit_confirm=bool(user_explicit_confirm),
                    reason=reason or "",
                    actor=self.actor,
                )
                self._maybe_export()
                return {"ok": True, "memory": mem}

            if act == "verify":
                if not memory_id:
                    raise ValueError("memory_id is required when action='verify'")
                mem = self.store.verify_memory(memory_id, actor=self.actor)
                self._maybe_export()
                return {"ok": True, "memory": mem}

            if act == "project_health":
                from datetime import datetime, timedelta, timezone

                cutoff = (datetime.now(timezone.utc) - timedelta(days=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
                projects = self.store.list_projects()
                by_status: dict[str, list[str]] = {}
                for p in projects:
                    by_status.setdefault(p["status"], []).append(p["slug"])
                return {
                    "ok": True,
                    "projects_by_status": by_status,
                    "archive_candidates": self.store.list_archive_candidate_projects(cutoff),
                    "stale_memories": self.store.list_stale_memories(limit=limit or 20),
                }

            if act == "sync_markdown":
                from .memory_v2 import sync_markdown_back

                md_dir = self.export_dir or (self.store.state_dir / "markdown-view" if self.store.state_dir else None)
                if md_dir is None:
                    raise ValueError("no markdown export directory configured")
                res = sync_markdown_back(self.store, md_dir, actor=self.actor)
                if res.get("updated"):
                    self._maybe_export()
                return res

            if act == "upsert_project":
                slug = project_slug or scope_id
                if not slug:
                    raise ValueError("project_slug is required when action='upsert_project'")
                proj = self.store.upsert_project(
                    slug,
                    name=project_name or title,
                    status=project_status,
                    summary_md=summary_md if summary_md is not None else content,
                    repo_url=repo_url,
                    primary_machine=primary_machine,
                    local_paths=local_paths,
                    tags=tags,
                    actor=self.actor,
                )
                self._maybe_export()
                return {"ok": True, "project": proj}

            raise ValueError(
                f"unknown action {action!r}; expected one of search, list, remember, forget, verify, project_health, sync_markdown, upsert_project"
            )

        return self._run_json(_op)

    def tools(self) -> list[Tool]:
        return [
            Tool(
                name="context_index",
                description=(
                    "Inspect lightweight metadata ONLY (project slugs, active/paused logical session titles & phases, "
                    "always-rule count, pull-only memory titles) with ZERO prose. Call this before resuming a session "
                    "or pulling background memories."
                ),
                parameters={
                    "project_slug": Parameter("Optional project slug filter.", required=False),
                    "status": Parameter("Optional session status filter (active/paused/closed/archived).", required=False),
                },
                handler=self._handle_context_index,
                concurrency="shared",
            ),
            Tool(
                name="session_manage",
                description=(
                    "Manage Logical Sessions across clients (action: list, create, resume, fork, expand, sync, rebind, pause, close, archive). "
                    "'resume' loads Layer-1 standing consensus + Layer-2 recent context + Layer-3 collapsed episodes_toc "
                    "(with silent framing) and a 2s bounded live Hub probe. 'fork' clones an existing session's Layer-1/2 context "
                    "into a new parallel session under the same project without overwriting the parent track. 'rebind' fixes a session's "
                    "project_slug (pass '' to unbind an ad-hoc/temporary session). 'expand' retrieves full "
                    "denoised dialogue of a collapsed historical chapter by episode_id or query. 'sync' pulls fresh agyp/codexp deltas from online dev hosts."
                ),
                parameters={
                    "action": Parameter("Action: list, create, resume, fork, expand, sync, rebind, pause, close, archive.", required=True),
                    "session_id": Parameter("Logical session ID.", required=False),
                    "episode_id": Parameter("Historical episode ID for action='expand'.", required=False),
                    "project_slug": Parameter("Project slug (e.g. wagtail, qqbot).", required=False),
                    "title": Parameter("Short session title (required for create).", required=False),
                    "status": Parameter("Target or filter status (active, paused, closed, archived).", required=False),
                    "current_phase": Parameter("Short label for current execution phase.", required=False),
                    "standing_context_md": Parameter("Layer-1 durable roadmap order, preferences, and settled/rejected reasons.", required=False),
                    "summary_md": Parameter("Layer-2 high-res recent session summary in markdown.", required=False),
                    "source_client": Parameter("Calling client identifier (e.g. gemini-web, chatgpt-web, agyp, codexp).", required=False),
                    "linked_workers": Parameter("Linked Hub worker IDs.", kind="string_array", required=False),
                    "linked_jobs": Parameter("Linked Hub job IDs.", kind="string_array", required=False),
                    "expected_version": Parameter("Optional optimistic lock version integer.", kind="integer", required=False),
                    "query": Parameter("Search filter used with action='list' or action='expand'.", required=False),
                },
                handler=self._handle_session_manage,
                concurrency="exclusive",
            ),
            Tool(
                name="plan_manage",
                description=(
                    "Update structured plan state inside an existing Logical Session: current_phase, standing_context_md, "
                    "summary_md, next_actions, open_questions, decisions (or append_decisions), and linked_workers/linked_jobs. "
                    "Supports optimistic locking via expected_version."
                ),
                parameters={
                    "session_id": Parameter("Target logical session ID.", required=True),
                    "current_phase": Parameter("Updated phase label.", required=False),
                    "standing_context_md": Parameter("Updated Layer-1 standing consensus & workflow preferences.", required=False),
                    "summary_md": Parameter("Updated concise handoff summary.", required=False),
                    "next_actions": Parameter("Replacement list of next concrete actions.", kind="string_array", required=False),
                    "open_questions": Parameter("Replacement list of unresolved questions.", kind="string_array", required=False),
                    "decisions": Parameter("Replacement list of recorded decisions.", kind="string_array", required=False),
                    "append_decisions": Parameter("Append decisions without overwriting existing ones.", kind="string_array", required=False),
                    "linked_workers": Parameter("Replacement list of linked worker IDs.", kind="string_array", required=False),
                    "linked_jobs": Parameter("Replacement list of linked job IDs.", kind="string_array", required=False),
                    "expected_version": Parameter("Optional optimistic lock version integer.", kind="integer", required=False),
                },
                handler=self._handle_plan_manage,
                concurrency="exclusive",
            ),
            Tool(
                name="memory_manage",
                description=(
                    "Search, list, store, verify, forget memories, check project lifecycle health, sync Markdown edits, or upsert project metadata "
                    "(action: search, list, remember, verify, forget, project_health, sync_markdown, upsert_project). "
                    "Facts/preferences/incidents/checkpoints default to pull_only. Modifying 'always' rules or "
                    "calling 'forget' requires user_explicit_confirm=True."
                ),
                parameters={
                    "action": Parameter("Action: search, list, remember, verify, forget, project_health, sync_markdown, upsert_project.", required=True),
                    "query": Parameter("Search query for action='search'.", required=False),
                    "kind": Parameter("Memory kind: rule, preference, fact, incident, checkpoint.", required=False),
                    "scope": Parameter("Memory scope: global, project, session.", required=False),
                    "scope_id": Parameter("Project slug or session_id when scope is project/session.", required=False),
                    "load_policy": Parameter("Load policy: pull_only (default), always (global rules only), archived.", required=False),
                    "title": Parameter("Short memory title (or project name).", required=False),
                    "content": Parameter("Memory content (or project summary_md).", required=False),
                    "tags": Parameter("Optional tags.", kind="string_array", required=False),
                    "source": Parameter("Source attribution (e.g. user, agent, napcat-probe).", required=False),
                    "memory_id": Parameter("Memory ID (required for forget; optional explicit ID for remember).", required=False),
                    "supersede_ids": Parameter("Old memory IDs replaced by this new memory.", kind="string_array", required=False),
                    "reason": Parameter("Audit reason when forgetting.", required=False),
                    "user_explicit_confirm": Parameter("Explicit user confirmation flag required for always-rules or forget.", kind="boolean", required=False),
                    "project_slug": Parameter("Project slug for action='upsert_project'.", required=False),
                    "project_name": Parameter("Project display name for action='upsert_project'.", required=False),
                    "project_status": Parameter("Project status: active, paused, dormant, archived.", required=False),
                    "summary_md": Parameter("Project summary_md (<= 1500 chars) for action='upsert_project'.", required=False),
                    "primary_machine": Parameter("Primary worker ID for action='upsert_project'.", required=False),
                    "repo_url": Parameter("Repo URL or path for action='upsert_project'.", required=False),
                    "local_paths": Parameter("Worker path mappings (e.g. 'worker:/abs/path') for action='upsert_project'.", kind="string_array", required=False),
                    "limit": Parameter("Max items returned for search/list.", kind="integer", required=False),
                },
                handler=self._handle_memory_manage,
                concurrency="exclusive",
            ),
        ]

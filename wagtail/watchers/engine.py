"""UnifiedWatcher orchestration engine, dispatch planning, and scheduled briefs."""
from __future__ import annotations

import datetime as dt
import threading
from typing import Any, Callable
from zoneinfo import ZoneInfo

from .extra_scanners import ExtraWatchersMixin
from .github_scanners import GitHubWatchersMixin
from .http_utils import (
    DEFAULT_BRIEF_TIME,
    DEFAULT_EVENING_TIME,
    DEFAULT_MIDDAY_MIN_SCORE,
    DEFAULT_MIDDAY_TIME,
    DEFAULT_QUIET_END,
    DEFAULT_QUIET_START,
    DEFAULT_TZ,
    _default_http_get,
    _default_http_get_ex,
    _now_ts,
    _parse_hhmm,
    is_quiet_hours,
)
from .source_scanners import SourceWatchersMixin
from .store import WatchStore


class UnifiedWatcher(GitHubWatchersMixin, SourceWatchersMixin, ExtraWatchersMixin):
    """Runs passive 0-LLM watchers, applies anti-nagging policy, and builds morning briefs."""

    def __init__(
        self,
        store: WatchStore,
        *,
        hub=None,
        core_store=None,
        http_get: Callable[[str, dict[str, str] | None, float], tuple[int, str]] | None = None,
        tz_name: str = DEFAULT_TZ,
        quiet_start: str = DEFAULT_QUIET_START,
        quiet_end: str = DEFAULT_QUIET_END,
        brief_time: str = DEFAULT_BRIEF_TIME,
        midday_time: str | None = DEFAULT_MIDDAY_TIME,
        evening_time: str | None = DEFAULT_EVENING_TIME,
        midday_min_score: int = DEFAULT_MIDDAY_MIN_SCORE,
        brief_grace_minutes: int = 90,
    ):
        self.store = store
        self.hub = hub
        self.core_store = core_store
        self._http_get = http_get or _default_http_get
        self._http_get_ex = _default_http_get_ex if http_get is None else None
        self.tz_name = tz_name
        self.quiet_start = quiet_start
        self.quiet_end = quiet_end
        self.brief_time = brief_time
        self.midday_time = midday_time
        self.evening_time = evening_time
        self.midday_min_score = int(midday_min_score)
        self.brief_grace_minutes = max(5, int(brief_grace_minutes))
        self._rule_locks_guard = threading.Lock()
        self._rule_locks: dict[str, threading.Lock] = {}

    def _get_rule_lock(self, rule_id: str) -> threading.Lock:
        with self._rule_locks_guard:
            lock = self._rule_locks.get(rule_id)
            if lock is None:
                lock = threading.Lock()
                self._rule_locks[rule_id] = lock
            return lock

    def _fetch(
        self,
        url: str,
        headers: dict[str, str] | None = None,
        timeout_s: float = 15.0,
    ) -> tuple[int, str, dict[str, str]]:
        if self._http_get_ex is not None:
            return self._http_get_ex(url, headers, timeout_s)
        status, body = self._http_get(url, headers, timeout_s)
        return status, body, {}


    def run_rule(
        self,
        rule: dict[str, Any],
        *,
        now_ts: float | None = None,
        now_dt: dt.datetime | None = None,
    ) -> dict[str, Any]:
        rule_id = rule["id"]
        with self._get_rule_lock(rule_id):
            fresh = self.store.get_rule(rule_id)
            if fresh is not None:
                rule = fresh
            ts = _now_ts() if now_ts is None else now_ts
            kind = rule["kind"]
            try:
                if kind == "github_issues":
                    new_state, raw_events = self._scan_github_issues(rule)
                elif kind == "github_prs":
                    new_state, raw_events = self._scan_github_prs(rule)
                elif kind == "github_commits":
                    new_state, raw_events = self._scan_github_commits(rule)
                elif kind == "cluster_workers":
                    new_state, raw_events = self._scan_cluster_workers(rule)
                elif kind == "rss":
                    new_state, raw_events = self._scan_rss(rule)
                elif kind == "webpage":
                    new_state, raw_events = self._scan_webpage(rule)
                elif kind == "aihot_resets":
                    new_state, raw_events = self._scan_aihot_resets(rule)
                elif kind == "aihot_items":
                    new_state, raw_events = self._scan_aihot_items(rule)
                elif kind == "lore_list":
                    new_state, raw_events = self._scan_lore_list(rule)
                elif kind == "gitlab_mrs":
                    new_state, raw_events = self._scan_gitlab_mrs(rule)
                elif kind == "gitlab_issues":
                    new_state, raw_events = self._scan_gitlab_issues(rule)
                elif kind == "script":
                    new_state, raw_events = self._scan_script(rule)
                else:
                    raise ValueError(f"unsupported watcher kind: {kind!r}")
            except Exception as exc:
                self.store.update_rule_scan(rule["id"], state=None, checked_at=ts, error=str(exc))
                return {"rule_id": rule["id"], "ok": False, "error": str(exc), "immediate": [], "queued": []}

            quiet = is_quiet_hours(now_dt, tz_name=self.tz_name, quiet_start=self.quiet_start, quiet_end=self.quiet_end)
            last_alerted = float(rule["last_alerted_at"] or 0.0)
            in_cooldown = last_alerted > 0.0 and (ts - last_alerted) < int(rule["cooldown_s"])
            prio = rule["priority"]

            immediate: list[dict[str, Any]] = []
            queued: list[dict[str, Any]] = []
            alerted_ts: float | None = None

            for ev in raw_events:
                if prio == "digest_only":
                    dstatus = "queued_digest"
                elif prio == "urgent":
                    dstatus = "pending_immediate"
                else:
                    dstatus = "queued_digest" if (quiet or in_cooldown) else "pending_immediate"

                saved = self.store.record_event(
                    rule_id=rule["id"],
                    dedup_key=ev["dedup_key"],
                    priority=prio,
                    title=ev["title"],
                    summary=ev["summary"],
                    url=ev.get("url"),
                    payload=ev.get("payload") or {},
                    delivery_status=dstatus,
                )
                if saved is None:
                    continue
                if dstatus == "pending_immediate":
                    immediate.append(saved)
                    alerted_ts = ts
                else:
                    queued.append(saved)

            self.store.update_rule_scan(rule["id"], state=new_state, checked_at=ts, alerted_at=alerted_ts)
            return {
                "rule_id": rule["id"],
                "ok": True,
                "baseline_initialized": rule.get("state") is None,
                "immediate": immediate,
                "queued": queued,
            }

    def poll_due(
        self,
        *,
        force: bool = False,
        rule_id: str | None = None,
        now_ts: float | None = None,
        now_dt: dt.datetime | None = None,
    ) -> dict[str, Any]:
        ts = _now_ts() if now_ts is None else now_ts
        if rule_id:
            rule = self.store.get_rule(rule_id)
            if rule is None:
                raise KeyError(f"watch rule not found: {rule_id}")
            rules = [rule]
        else:
            rules = self.store.list_rules(enabled_only=True)

        results: list[dict[str, Any]] = []
        immediate_all: list[dict[str, Any]] = []
        queued_all: list[dict[str, Any]] = []

        for rule in rules:
            last_checked = float(rule["last_checked_at"] or 0.0)
            if not force and last_checked > 0 and (ts - last_checked) < int(rule["interval_s"]):
                continue
            res = self.run_rule(rule, now_ts=ts, now_dt=now_dt)
            results.append(res)
            immediate_all.extend(res.get("immediate") or [])
            queued_all.extend(res.get("queued") or [])

        return {
            "checked": len(results),
            "results": results,
            "immediate": immediate_all,
            "queued": queued_all,
        }

    def format_immediate_alert(self, events: list[dict[str, Any]]) -> str:
        if not events:
            return ""
        lines = ["**Wagtail 雷达动态**"]
        for ev in events:
            tag = "🔴" if ev["priority"] == "urgent" else "🔔"
            line = f"{tag} **{ev['title']}**\n{ev['summary']}"
            if ev.get("url"):
                line += f"\n{ev['url']}"
            lines.append(line)
        return "\n\n".join(lines)

    _BOT_LOOP_AUTHORS = frozenset({"qbot-worker", "qbot-worker[bot]", "dot-workerr", "dot-workerr[bot]"})

    def plan_auto_dispatches(
        self,
        events: list[dict[str, Any]],
        *,
        now_dt: dt.datetime | None = None,
    ) -> list[dict[str, Any]]:
        """Evaluate captured events against each rule's optional `auto_dispatch` hook with idempotency & daily cap."""
        if not events:
            return []
        tz = ZoneInfo(self.tz_name)
        today = (now_dt.astimezone(tz) if now_dt is not None else dt.datetime.now(tz)).strftime("%Y-%m-%d")
        plans: list[dict[str, Any]] = []
        rule_cache: dict[str, dict[str, Any] | None] = {}
        day_counts: dict[str, int] = {}

        for ev in events:
            rid = str(ev.get("rule_id") or "")
            if not rid:
                continue
            if rid not in rule_cache:
                rule_cache[rid] = self.store.get_rule(rid)
            rule = rule_cache[rid]
            if not rule:
                continue
            ad = (rule.get("config") or {}).get("auto_dispatch")
            if not isinstance(ad, dict) or not ad.get("workers"):
                continue

            payload = ev.get("payload") if isinstance(ev.get("payload"), dict) else {}
            ev_type = str(payload.get("event_type") or payload.get("source_kind") or "event")
            # Hard loop guard: never auto-dispatch on review/comment chatter
            if ev_type in ("pr_review", "pr_comment", "pr_open_draft"):
                continue
            on_events = [str(x) for x in (ad.get("on_events") or ["pr_open", "pr_ready", "pr_review_cmd"])]
            if on_events and ev_type not in on_events:
                continue

            author = str(payload.get("author") or "").lower()
            if author in self._BOT_LOOP_AUTHORS and not ad.get("allow_bot_prs"):
                continue

            configured_workers = [str(w).strip().lower() for w in (ad.get("workers") or []) if str(w).strip().lower() in ("qbot", "dot")]
            if ev_type == "pr_review_cmd" and payload.get("requested_workers"):
                req_set = {str(w).lower() for w in payload["requested_workers"]}
                target_workers = [w for w in configured_workers if w in req_set]
            else:
                target_workers = configured_workers
            if not target_workers:
                continue

            raw_mode = ad.get("mode")
            if raw_mode is None or not str(raw_mode).strip():
                mode = "auto"
            else:
                mode = str(raw_mode).strip().lower()
                if mode not in ("auto", "confirm"):
                    # Fail closed on unrecognized mode typo (never silently escalate to immediate auto dispatch)
                    mode = "confirm"
            max_daily = max(1, int(ad.get("max_daily") or 4))
            day_key = f"auto_disp_day:{rid}:{today}"
            if day_key not in day_counts:
                try:
                    day_counts[day_key] = int(self.store.get_meta(day_key, "0") or "0")
                except ValueError:
                    day_counts[day_key] = 0

            repo = str(payload.get("repo") or (rule.get("config") or {}).get("repo") or "").strip()
            pr_num = payload.get("pr_number")
            head_sha = str(payload.get("head_sha") or "")
            if pr_num is None or not repo:
                continue

            dedup_scope = f"cmd:{payload.get('comment_id')}" if ev_type == "pr_review_cmd" else f"pr:{pr_num}:{head_sha}"
            eligible_workers: list[str] = []
            for w in target_workers:
                dmeta = f"auto_disp:{rid}:{dedup_scope}:{w}"
                if self.store.get_meta(dmeta, ""):
                    continue
                eligible_workers.append(w)
            if not eligible_workers:
                continue
            if day_counts[day_key] >= max_daily:
                continue
            day_counts[day_key] += 1

            is_incremental = ev_type == "pr_review_cmd"
            review_round = "incremental" if is_incremental else "initial"
            trigger_comment_id = payload.get("comment_id") if is_incremental else None
            trigger_desc = "显式 /review 复审指令" if is_incremental else ("PR 转为 Ready" if ev_type == "pr_ready" else "新 PR 开启")
            if is_incremental:
                disp_msg = (
                    f"由 Wagtail Watcher 自动触发（{trigger_desc}）：请按 Worker Bus v4 增量复审 {repo} PR #{int(pr_num)}"
                    f"（HEAD {head_sha or 'latest'}）。请给 /review 评论点 👀 或删旧重建 PR 👀 静默 ACK（勿发文字 ACK 评论）；"
                    "仅用测试/探针核验上轮 P0/P1 是否已修复，并只检查新增 commit diff 是否引入新回归；"
                    "统一以 COMMENT 提交 Review（禁用 REQUEST_CHANGES），行级仅挂已复现的 P0/P1（<=4 条），"
                    "严禁将 PR 描述中的 Known trade-offs 或已关联 Issue 项翻旧账升级。"
                )
            else:
                disp_msg = (
                    f"由 Wagtail Watcher 自动触发（{trigger_desc}）：请按 Worker Bus v4 首轮盲审 {repo} PR #{int(pr_num)}"
                    f"（HEAD {head_sha or 'latest'}）。请点 PR 👀 静默 ACK（勿发文字 ACK 评论）；"
                    "本地运行测试与复现探针完成 5 维核查，统一以 COMMENT 提交 Review（禁用 REQUEST_CHANGES），"
                    "仅将本地实测复现的 P0/P1 挂行级评论（<=4 条，P2 折叠在摘要 <=3 条或省略），严格尊重 Known trade-offs。"
                )
            plans.append({
                "rule_id": rid,
                "mode": mode,
                "repo": repo,
                "pr_number": int(pr_num),
                "head_sha": head_sha,
                "event_type": ev_type,
                "review_round": review_round,
                "trigger_comment_id": trigger_comment_id,
                "trigger_desc": trigger_desc,
                "workers": eligible_workers,
                "dedup_scope": dedup_scope,
                "day_meta_key": day_key,
                "day_count_next": day_counts[day_key],
                "message": disp_msg,
            })
        return plans

    def due_brief_slots(self, now_dt: dt.datetime | None = None) -> list[tuple[str, str]]:
        """Return at most the latest due (slot_name, YYYY-MM-DD) within grace window, respecting quiet hours."""
        tz = ZoneInfo(self.tz_name)
        cur = now_dt.astimezone(tz) if now_dt is not None else dt.datetime.now(tz)
        if is_quiet_hours(cur, tz_name=self.tz_name, quiet_start=self.quiet_start, quiet_end=self.quiet_end):
            return []
        today = cur.strftime("%Y-%m-%d")
        cur_min = cur.hour * 60 + cur.minute
        slots: list[tuple[str, str | None, str]] = [
            ("morning", self.brief_time, "last_morning_brief_date"),
            ("midday", self.midday_time, "last_midday_brief_date"),
            ("evening", self.evening_time, "last_evening_brief_date"),
        ]
        in_window: list[tuple[str, str]] = []
        for slot_name, hhmm, meta_key in slots:
            if not hhmm:
                continue
            if self.store.get_meta(meta_key, "") == today:
                continue
            sh, sm = _parse_hhmm(hhmm)
            delay_min = cur_min - (sh * 60 + sm)
            if delay_min < 0:
                continue
            if delay_min > self.brief_grace_minutes:
                # Stale missed slot after restart/downtime: mark skipped so it never bursts later.
                self.store.set_meta(meta_key, today)
                continue
            in_window.append((slot_name, today))
        # Only return the latest due slot in window to avoid multi-brief bursts.
        return in_window[-1:] if in_window else []

    def mark_brief_sent(self, slot: str, date_str: str) -> None:
        self.store.set_meta(f"last_{slot}_brief_date", date_str)

    def should_send_morning_brief(self, now_dt: dt.datetime | None = None) -> tuple[bool, str]:
        tz = ZoneInfo(self.tz_name)
        cur = now_dt.astimezone(tz) if now_dt is not None else dt.datetime.now(tz)
        today = cur.strftime("%Y-%m-%d")
        due = self.due_brief_slots(now_dt=cur)
        return any(s == "morning" for s, _ in due), today

    def build_brief(
        self,
        slot: str = "morning",
        *,
        now_dt: dt.datetime | None = None,
        calendar_summary: str | None = None,
    ) -> tuple[str | None, list[str]]:
        """Build a brief for 'morning' (always sends) or 'midday'/'evening' (silent None when empty)."""
        if slot == "morning":
            return self.build_morning_brief(now_dt=now_dt, calendar_summary=calendar_summary)

        tz = ZoneInfo(self.tz_name)
        cur = now_dt.astimezone(tz) if now_dt is not None else dt.datetime.now(tz)
        weekday_cn = ("周一", "周二", "周三", "周四", "周五", "周六", "周日")[cur.weekday()]
        date_str = f"{cur.strftime('%Y-%m-%d')} {weekday_cn}"
        slot_label = "午报" if slot == "midday" else "晚报"
        slot_time = self.midday_time if slot == "midday" else self.evening_time

        queued = self.store.list_events(status="queued_digest", limit=50)
        selected: list[dict[str, Any]] = []
        aihot_kept: list[dict[str, Any]] = []
        other_kept: list[dict[str, Any]] = []

        for ev in reversed(queued):
            payload = ev.get("payload") if isinstance(ev.get("payload"), dict) else {}
            if payload.get("source_kind") == "aihot_items":
                if int(payload.get("score") or 0) >= self.midday_min_score:
                    aihot_kept.append(ev)
            else:
                other_kept.append(ev)

        aihot_kept.sort(key=lambda e: -int((e.get("payload") or {}).get("score") or 0))
        aihot_top = aihot_kept[:3]
        selected = [*other_kept, *aihot_top]
        if not selected:
            return None, []

        lines = [f"**Wagtail {slot_label}（{date_str} {slot_time or ''}）**".strip()]
        if other_kept:
            o_lines = []
            for ev in other_kept:
                item = f"- **{ev['title']}**：{ev['summary']}"
                if ev.get("url"):
                    item += f" ({ev['url']})"
                o_lines.append(item)
            lines.append("**动态提醒**\n" + "\n".join(o_lines))
        if aihot_top:
            a_lines = []
            for ev in aihot_top:
                item = f"- **{ev['title']}**：{ev['summary']}"
                if ev.get("url"):
                    item += f" ({ev['url']})"
                a_lines.append(item)
            lines.append(f"**高分精选（score ≥ {self.midday_min_score}）**\n" + "\n".join(a_lines))

        return "\n\n".join(lines), [ev["id"] for ev in selected]

    def build_morning_brief(
        self,
        *,
        now_dt: dt.datetime | None = None,
        calendar_summary: str | None = None,
    ) -> tuple[str, list[str]]:
        tz = ZoneInfo(self.tz_name)
        cur = now_dt.astimezone(tz) if now_dt is not None else dt.datetime.now(tz)
        weekday_cn = ("周一", "周二", "周三", "周四", "周五", "周六", "周日")[cur.weekday()]
        date_str = f"{cur.strftime('%Y-%m-%d')} {weekday_cn}"
        queued = self.store.list_events(status="queued_digest", limit=50)
        aihot_evs = [ev for ev in queued if (ev.get("payload") or {}).get("source_kind") == "aihot_items"]
        other_evs = [ev for ev in queued if (ev.get("payload") or {}).get("source_kind") != "aihot_items"]
        aihot_evs.sort(key=lambda e: -int((e.get("payload") or {}).get("score") or 0))
        aihot_shown = aihot_evs[:5]
        # Mark all queued items as consumed by the morning brief so stale low-score items don't pile up
        event_ids = [ev["id"] for ev in queued]

        sections = [f"**Wagtail 早报（{date_str} {self.brief_time}）**"]

        if calendar_summary:
            sections.append(f"**今日日程**\n{calendar_summary.strip()}")

        if other_evs:
            ev_lines = []
            for ev in reversed(other_evs):
                item = f"- **{ev['title']}**：{ev['summary']}"
                if ev.get("url"):
                    item += f" ({ev['url']})"
                ev_lines.append(item)
            sections.append("**雷达汇总**\n" + "\n".join(ev_lines))
        else:
            sections.append("**雷达汇总**\n- 昨夜至今无新增待处理动态。")

        if aihot_shown:
            a_lines = []
            for ev in aihot_shown:
                item = f"- **{ev['title']}**：{ev['summary']}"
                if ev.get("url"):
                    item += f" ({ev['url']})"
                a_lines.append(item)
            sections.append("**AI 精选**\n" + "\n".join(a_lines))

        if self.core_store is not None:
            try:
                idx = self.core_store.context_index()
                raw_sessions = idx.get("sessions") if "sessions" in idx else idx.get("logical_sessions")
                active_sessions = [
                    s for s in (raw_sessions or []) if s.get("status") == "active"
                ]
                if active_sessions:
                    s_lines = [
                        f"- `{s.get('session_id') or s.get('slug', '')}`"
                        + (f" (`{s['project_slug']}`)" if s.get("project_slug") else "")
                        + f"：{s.get('title', '')}（阶段：{s.get('current_phase') or '未标注'}）"
                        for s in active_sessions[:6]
                    ]
                    sections.append("**进行中的项目会话**\n" + "\n".join(s_lines))
            except Exception:
                pass

        if self.hub is not None:
            try:
                workers = self.hub.list_workers()
                online = [w["worker_id"] for w in workers if isinstance(w, dict) and w.get("online")]
                offline = [w["worker_id"] for w in workers if isinstance(w, dict) and not w.get("online")]
                sections.append(
                    f"**集群状态**\n- 在线（{len(online)}）：{', '.join(online) or '无'}\n- 离线（{len(offline)}）：{', '.join(offline) or '无'}"
                )
            except Exception:
                pass

        return "\n\n".join(sections), event_ids

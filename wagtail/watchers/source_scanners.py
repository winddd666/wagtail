"""Cluster workers, RSS, webpage, Lore list, and GitLab scanner mixin for UnifiedWatcher."""
from __future__ import annotations

import hashlib
import json
import os
import pathlib
import re
import urllib.parse
import uuid
import xml.etree.ElementTree as ET
from typing import Any

from .http_utils import _now_ts, _parse_feed_entries, denoise_html


class SourceWatchersMixin:
    """Scanners for cluster_workers, rss, webpage, lore_list, gitlab_mrs, and gitlab_issues."""

    def _scan_cluster_workers(
        self, rule: dict[str, Any]
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        if self.hub is None:
            raise RuntimeError("cluster_workers watcher requires hub client")
        cfg = rule["config"]
        ignored = set(str(w) for w in (cfg.get("ignore_workers") or []))
        workers = self.hub.list_workers()
        current: dict[str, dict[str, Any]] = {}
        for w in workers:
            if not isinstance(w, dict):
                continue
            wid = str(w.get("worker_id") or "")
            if not wid or wid in ignored:
                continue
            jobs = sorted(
                jid
                for j in (w.get("active_jobs") or [])
                for jid in (
                    [str(j.get("job_id") or "").strip()] if isinstance(j, dict) else [str(j or "").strip()]
                )
                if jid
            )
            current[wid] = {
                "online": bool(w.get("online")),
                "active_jobs": jobs,
            }

        prev = (rule.get("state") or {}).get("workers") if isinstance(rule.get("state"), dict) else None
        prev_streaks = dict((rule.get("state") or {}).get("offline_streaks") or {}) if isinstance(rule.get("state"), dict) else {}
        confirm_n = max(1, int(rule.get("confirm_failures") or 1))
        if prev is None:
            # Pre-seed offline_streaks for already-offline workers so baseline-offline does not alert on next tick.
            init_streaks = {wid: confirm_n for wid, info in current.items() if not info.get("online")}
            return {"workers": current, "offline_streaks": init_streaks}, []

        new_streaks: dict[str, int] = {}
        next_workers: dict[str, dict[str, Any]] = {}
        events: list[dict[str, Any]] = []
        all_ids = sorted(set(prev.keys()) | set(current.keys()))
        for wid in all_ids:
            old = prev.get(wid) or {}
            old_online = bool(old.get("online"))
            old_jobs = list(old.get("active_jobs") or [])
            cur_present = wid in current
            cur = current.get(wid) or {"online": False, "active_jobs": old_jobs}
            cur_online = bool(cur.get("online")) if cur_present else False
            prev_streak = int(prev_streaks.get(wid) or 0)

            if not cur_online:
                streak = prev_streak + 1
                new_streaks[wid] = streak
                # Preserve last known active_jobs while offline/missing so transient drops never forge job_done.
                next_workers[wid] = {"online": False, "active_jobs": old_jobs}
                if prev_streak < confirm_n <= streak:
                    events.append(
                        {
                            "dedup_key": f"worker:{wid}:offline:{int(_now_ts() // 300)}",
                            "title": f"[集群] 节点 {wid} 连续 {streak} 轮离线",
                            "summary": f"worker={wid} 已连续 {streak} 次探测离线（阈值 {confirm_n}）",
                            "url": None,
                            "payload": {
                                "worker_id": wid,
                                "online": False,
                                "consecutive_failures": streak,
                                "investigate": bool(rule.get("investigate_on_alert")),
                            },
                        }
                    )
            else:
                next_workers[wid] = {"online": True, "active_jobs": list(cur.get("active_jobs") or [])}
                if prev_streak >= confirm_n or (confirm_n == 1 and old and not old_online):
                    events.append(
                        {
                            "dedup_key": f"worker:{wid}:online:{int(_now_ts() // 300)}",
                            "title": f"[集群] 节点 {wid} 恢复上线",
                            "summary": f"worker={wid} 已恢复在线（此前连续离线 {prev_streak} 轮）",
                            "url": None,
                            "payload": {"worker_id": wid, "online": True},
                        }
                    )
            # Report job completion with 0-LLM terminal status inspection to prevent alert storms:
            # - User/agent-cancelled jobs (`status == "cancelled"`) are silent by default;
            # - Short interactive `shell:` jobs that succeeded (< min_job_notify_s) are silent;
            # - Normal `succeeded` jobs never trigger dual-model ops investigation.
            if cur_online and old_jobs:
                cur_jobs_set = set(cur.get("active_jobs") or [])
                finished = sorted(set(old_jobs) - cur_jobs_set)
                notify_cancelled = bool(cfg.get("notify_cancelled_jobs", False))
                min_shell_notify_s = float(cfg.get("min_shell_job_notify_s", 120.0))
                for jid in finished:
                    job_status = ""
                    job_label = ""
                    job_elapsed_s: float | None = None
                    job_exit_code = None
                    job_reason = ""
                    if hasattr(self.hub, "run_readonly_task"):
                        try:
                            resp = self.hub.run_readonly_task(wid, "job_status", {"job_id": jid}, wait_s=5.0)
                            if isinstance(resp, dict) and resp.get("status") == "completed":
                                info = resp.get("result") or {}
                                if isinstance(info, dict):
                                    job_status = str(info.get("status") or "").strip().lower()
                                    job_label = str(info.get("label") or "").strip()
                                    job_reason = str(info.get("reason") or "").strip().lower()
                                    job_exit_code = info.get("exit_code")
                                    if info.get("elapsed_s") is not None:
                                        try:
                                            job_elapsed_s = float(info["elapsed_s"])
                                        except (TypeError, ValueError):
                                            job_elapsed_s = None
                        except Exception:
                            pass

                    if job_status == "cancelled" and not notify_cancelled:
                        continue
                    if (
                        job_status == "succeeded"
                        and job_label.startswith("shell:")
                        and job_elapsed_s is not None
                        and job_elapsed_s < min_shell_notify_s
                    ):
                        continue

                    is_failure = job_status in ("failed", "timed_out", "error") or (
                        job_status not in ("succeeded", "cancelled", "")
                    )
                    should_investigate = bool(rule.get("investigate_on_alert")) and (
                        is_failure or not job_status
                    )
                    if job_status == "succeeded":
                        title = f"[集群] {wid} 后台任务已完成"
                        elapsed_note = f"（耗时 {int(job_elapsed_s)}s）" if job_elapsed_s is not None else ""
                        summary = f"任务 {jid} 已正常完成{elapsed_note}"
                    elif is_failure:
                        title = f"[集群] {wid} 后台任务异常结束（{job_status}）"
                        summary = f"任务 {jid} 终态={job_status} exit_code={job_exit_code} reason={job_reason or '-'}"
                    elif old_online:
                        title = f"[集群] {wid} 后台任务结束"
                        summary = f"任务 {jid} 已从 active_jobs 结束（可用 remote_job_status 查终态）"
                    else:
                        title = f"[集群] {wid} 恢复后原任务已结束"
                        summary = f"节点恢复上线后，原任务 {jid} 已不在 active_jobs（可能于离线期间结束，可用 remote_job_status 核实终态）"
                    events.append(
                        {
                            "dedup_key": f"worker:{wid}:job_done:{jid}",
                            "title": title,
                            "summary": summary,
                            "url": None,
                            "payload": {
                                "worker_id": wid,
                                "job_id": jid,
                                "job_status": job_status,
                                "recovered_from_offline": not old_online,
                                "investigate": should_investigate,
                            },
                        }
                    )
        return {"workers": next_workers, "offline_streaks": new_streaks}, events

    def _scan_rss(self, rule: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        cfg = rule["config"]
        url = str(cfg.get("url") or "").strip()
        if not url:
            raise ValueError("rss requires config.url")
        max_items = int(cfg.get("max_items") or 15)
        status, body = self._http_get(url, None, 15.0)
        if not (200 <= status < 300):
            raise RuntimeError(f"RSS HTTP {status}: {body[:160]}")
        entries = _parse_feed_entries(body, max_items=max_items)
        seen_ids = [e["id"] for e in entries]
        prev = (rule.get("state") or {}).get("seen_ids") if isinstance(rule.get("state"), dict) else None
        if prev is None:
            return {"seen_ids": seen_ids}, []

        prev_set = set(prev)
        events: list[dict[str, Any]] = []
        for entry in entries:
            if entry["id"] not in prev_set:
                events.append(
                    {
                        "dedup_key": f"rss:{entry['id']}",
                        "title": f"[{rule['name']}] {entry['title']}",
                        "summary": entry["title"],
                        "url": entry["url"] or url,
                        "payload": entry,
                    }
                )
        merged = list(dict.fromkeys([*seen_ids, *prev]))[:200]
        return {"seen_ids": merged}, events

    def _scan_webpage(self, rule: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        cfg = rule["config"]
        url = str(cfg.get("url") or "").strip()
        if not url:
            raise ValueError("webpage requires config.url")
        strip_numbers = bool(cfg.get("strip_numbers", False))
        include_regex = str(cfg.get("include_regex") or "").strip()
        start_marker = str(cfg.get("start_marker") or "").strip()
        end_marker = str(cfg.get("end_marker") or "").strip()
        diff_lines = bool(cfg.get("diff_lines", True))
        ignore_patterns = [str(p) for p in (cfg.get("ignore_patterns") or []) if str(p)]
        status, body, _ = self._fetch(url, None, 15.0)
        if not (200 <= status < 300):
            raise RuntimeError(f"Webpage HTTP {status}: {body[:160]}")
        if start_marker and start_marker in body:
            body = body.split(start_marker, 1)[1]
        if end_marker and end_marker in body:
            body = body.split(end_marker, 1)[0]
        if include_regex:
            m = re.search(include_regex, body, flags=re.DOTALL | re.IGNORECASE)
            body = m.group(0) if m else ""

        raw_lines = [
            re.sub(r"\s+", " ", denoise_html(chunk, strip_numbers=strip_numbers)).strip()
            for chunk in re.split(r"(?:</(?:p|div|li|tr|h[1-6]|br)>|\n)+", body, flags=re.IGNORECASE)
        ]
        lines = [ln for ln in raw_lines if len(ln) >= 4][:400]
        clean_text = denoise_html(body, strip_numbers=strip_numbers)
        for pat in ignore_patterns:
            clean_text = re.sub(pat, " ", clean_text, flags=re.IGNORECASE)
            lines = [re.sub(pat, " ", ln, flags=re.IGNORECASE).strip() for ln in lines]
        lines = [ln for ln in lines if len(ln) >= 4]
        clean_text = re.sub(r"\s+", " ", clean_text).strip()
        digest = hashlib.sha256(clean_text.encode("utf-8")).hexdigest()[:16]
        excerpt = clean_text[:220]

        prev = rule.get("state") if isinstance(rule.get("state"), dict) else None
        new_state: dict[str, Any] = {
            "sha256": digest,
            "excerpt": excerpt,
            "length": len(clean_text),
            "lines": lines[:300] if diff_lines else [],
        }
        if prev is None or not prev.get("sha256"):
            # A newly configured rule starts a fresh observation history.
            new_state["observation_id"] = uuid.uuid4().hex
            return new_state, []

        if prev.get("sha256") == digest:
            return prev, []

        # Deduplicate a *transition*, not the destination forever. A
        # deterministic ID derived from the last persisted observation
        # also survives a crash between event insert and baseline commit.
        predecessor = prev.get("observation_id") or f"legacy:{rule['id']}:{prev['sha256']}"
        observation_id = hashlib.sha256(
            f"{predecessor}:{digest}".encode("utf-8")
        ).hexdigest()[:32]
        new_state["observation_id"] = observation_id

        added: list[str] = []
        if diff_lines and isinstance(prev.get("lines"), list):
            old_set = set(prev.get("lines") or [])
            added = [ln for ln in lines if ln not in old_set][:5]

        if added:
            diff_preview = " | ".join(a[:80] for a in added)
            summary = f"新增内容：{diff_preview}"
        else:
            summary = f"哈希 {prev.get('sha256')}→{digest}（{len(clean_text)} 字符）：{excerpt}"

        event = {
            "dedup_key": f"web:v2:{observation_id}",
            "title": f"[{rule['name']}] 网页正文变动",
            "summary": summary[:400],
            "url": url,
            "payload": {
                "old_sha256": prev.get("sha256"),
                "new_sha256": digest,
                "length": len(clean_text),
                "added_lines": added,
            },
        }
        return new_state, [event]

    @staticmethod
    def _normalize_lore_thread(subject: str) -> str:
        s = re.sub(r"^(?:re:\s*)+", "", (subject or "").strip(), flags=re.IGNORECASE)
        s = re.sub(r"^\[[^\]]*patch[^\]]*\]\s*", "", s, flags=re.IGNORECASE)
        return re.sub(r"\s+", " ", s).strip().lower()

    def _scan_lore_list(self, rule: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        """Monitor Linux kernel mailing lists on lore.kernel.org via Atom feed with thread dedup."""
        cfg = rule["config"]
        mlist = str(cfg.get("list") or "all").strip().strip("/")
        query = str(cfg.get("query") or "").strip()
        base_url = str(cfg.get("base_url") or "https://lore.kernel.org").rstrip("/")
        url = f"{base_url}/{mlist}/?q={urllib.parse.quote(query)}&x=A" if query else f"{base_url}/{mlist}/new.atom"
        max_items = max(1, min(60, int(cfg.get("max_items") or 25)))
        authors = [str(a).strip().lower() for a in (cfg.get("authors") or []) if str(a).strip()]
        keywords = [str(k).strip().lower() for k in (cfg.get("keywords") or []) if str(k).strip()]
        dedup_threads = bool(cfg.get("dedup_threads", True))

        prev = rule.get("state") if isinstance(rule.get("state"), dict) else None
        req_headers: dict[str, str] = {}
        if prev and prev.get("etag"):
            req_headers["If-None-Match"] = str(prev["etag"])
        status, body, resp_headers = self._fetch(url, req_headers or None, 20.0)
        if status == 304 and prev is not None:
            return prev, []
        if not (200 <= status < 300):
            raise RuntimeError(f"lore.kernel.org HTTP {status}: {body[:160]}")

        root = ET.fromstring(body.strip())
        entries: list[dict[str, str]] = []
        for elem in root:
            if elem.tag.split("}", 1)[-1].lower() != "entry":
                continue
            eid = title = link = author_name = author_email = updated = ""
            for child in elem:
                tag = child.tag.split("}", 1)[-1].lower()
                if tag == "id" and child.text:
                    eid = child.text.strip()
                elif tag == "title" and child.text:
                    title = child.text.strip()
                elif tag == "updated" and child.text:
                    updated = child.text.strip()
                elif tag == "link" and child.attrib.get("href"):
                    link = child.attrib["href"].strip()
                elif tag == "author":
                    for sub in child:
                        stag = sub.tag.split("}", 1)[-1].lower()
                        if stag == "name" and sub.text:
                            author_name = sub.text.strip()
                        elif stag == "email" and sub.text:
                            author_email = sub.text.strip()
            if eid or link or title:
                entries.append({
                    "id": eid or link or title,
                    "title": title or "(no subject)",
                    "url": link,
                    "author": author_name or author_email or "?",
                    "email": author_email,
                    "updated": updated,
                    "thread": self._normalize_lore_thread(title),
                })
            if len(entries) >= max_items:
                break

        new_etag = resp_headers.get("etag") or (prev.get("etag") if prev else None)
        seen_ids = [e["id"] for e in entries]
        seen_threads = [e["thread"] for e in entries if e["thread"]]
        if prev is None or prev.get("seen_ids") is None:
            return {"seen_ids": seen_ids, "seen_threads": list(dict.fromkeys(seen_threads))[:200], "etag": new_etag}, []

        prev_ids = set(prev.get("seen_ids") or [])
        prev_threads = set(prev.get("seen_threads") or [])
        events: list[dict[str, Any]] = []
        for e in entries:
            if e["id"] in prev_ids:
                continue
            author_blob = f"{e['author']} {e['email']}".lower()
            title_lower = e["title"].lower()
            author_hit = any(a in author_blob for a in authors) if authors else False
            if authors and not author_hit and not keywords:
                continue
            if keywords and not any(k in title_lower for k in keywords) and not author_hit:
                continue
            if dedup_threads and e["thread"] and e["thread"] in prev_threads and not author_hit:
                continue
            if e["thread"]:
                prev_threads.add(e["thread"])
            events.append(
                {
                    "dedup_key": f"lore:{hashlib.sha256(e['id'].encode('utf-8')).hexdigest()[:16]}",
                    "title": f"[lore/{mlist}] {e['title']}",
                    "summary": f"发件人：{e['author']}" + (f" <{e['email']}>" if e["email"] else ""),
                    "url": e["url"] or url,
                    "payload": {"source_kind": "lore_list", "list": mlist, **e},
                }
            )
        merged_ids = list(dict.fromkeys([*seen_ids, *(prev.get("seen_ids") or [])]))[:300]
        merged_threads = list(dict.fromkeys([*seen_threads, *(prev.get("seen_threads") or [])]))[:300]
        return {"seen_ids": merged_ids, "seen_threads": merged_threads, "etag": new_etag}, events

    def _gitlab_headers(self, cfg: dict[str, Any]) -> dict[str, str]:
        hdrs = {"Accept": "application/json"}
        tok = ""
        token_env = str(cfg.get("token_env") or "").strip()
        if token_env:
            tok = os.environ.get(token_env, "").strip()
        token_file = str(cfg.get("token_file") or "").strip()
        if not tok and token_file:
            p = pathlib.Path(token_file).expanduser()
            if p.is_file():
                tok = p.read_text(encoding="utf-8").strip()
        if tok:
            hdrs["PRIVATE-TOKEN"] = tok
        return hdrs

    def _scan_gitlab_mrs(self, rule: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        cfg = rule["config"]
        project = str(cfg.get("project") or "").strip()
        if not project:
            raise ValueError("gitlab_mrs requires config.project (e.g. 'group/repo' or numeric project id)")
        base_url = str(cfg.get("base_url") or "https://gitlab.com").rstrip("/")
        state_filter = str(cfg.get("state") or "opened").strip()
        proj_enc = urllib.parse.quote(project, safe="")
        watch_iids = [int(x) for x in (cfg.get("iids") or ([cfg["iid"]] if cfg.get("iid") is not None else [])) if str(x).strip().isdigit()]
        prev_state = rule.get("state") if isinstance(rule.get("state"), dict) else None
        prev = prev_state.get("mrs") if isinstance(prev_state, dict) else None
        gl_hdrs = self._gitlab_headers(cfg)

        raw_items: list[dict[str, Any]] = []
        if watch_iids:
            for iid_i in watch_iids:
                url = f"{base_url}/api/v4/projects/{proj_enc}/merge_requests/{iid_i}"
                status, body, _ = self._fetch(url, gl_hdrs, 15.0)
                if not (200 <= status < 300):
                    raise RuntimeError(f"GitLab MR !{iid_i} HTTP {status}: {body[:160]}")
                mr_obj = json.loads(body)
                if isinstance(mr_obj, dict):
                    raw_items.append(mr_obj)
        else:
            url = f"{base_url}/api/v4/projects/{proj_enc}/merge_requests?state={state_filter}&per_page=20"
            status, body, _ = self._fetch(url, gl_hdrs, 15.0)
            if not (200 <= status < 300):
                raise RuntimeError(f"GitLab MRs HTTP {status}: {body[:160]}")
            parsed = json.loads(body)
            if not isinstance(parsed, list):
                raise RuntimeError("Unexpected GitLab MRs payload")
            raw_items = parsed

        current: dict[str, dict[str, Any]] = {}
        for mr in raw_items:
            iid = str(mr["iid"])
            current[iid] = {
                "title": str(mr.get("title") or ""),
                "author": str((mr.get("author") or {}).get("username") or ""),
                "state": str(mr.get("state") or "opened"),
                "draft": bool(mr.get("draft") or mr.get("work_in_progress")),
                "sha": str(mr.get("sha") or "")[:10],
                "notes": int(mr.get("user_notes_count") or 0),
                "updated_at": str(mr.get("updated_at") or ""),
                "url": str(mr.get("web_url") or ""),
            }
        if prev is None:
            return {"mrs": current}, []

        events: list[dict[str, Any]] = []
        for iid, info in current.items():
            old = prev.get(iid)
            if old is None:
                events.append({
                    "dedup_key": f"glmr:{iid}:open:{info['sha']}",
                    "title": f"[GitLab {project}] 新 MR !{iid} ({info['author']})",
                    "summary": info["title"],
                    "url": info["url"],
                    "payload": {"source_kind": "gitlab_mrs", "project": project, "iid": int(iid), **info},
                })
            elif (
                old.get("sha") != info["sha"]
                or old.get("draft") != info["draft"]
                or int(old.get("notes", 0)) < info["notes"]
                or (old.get("state") and info.get("state") and old.get("state") != info.get("state"))
            ):
                parts = []
                if old.get("state") and info.get("state") and old.get("state") != info.get("state"):
                    parts.append(f"状态 {old.get('state')}→{info.get('state')}")
                if old.get("sha") != info["sha"]:
                    parts.append(f"新提交 {info['sha']}")
                if old.get("draft") and not info["draft"]:
                    parts.append("转为 Ready")
                if info["notes"] > int(old.get("notes", 0)):
                    parts.append(f"评论 {old.get('notes', 0)}→{info['notes']}")
                events.append({
                    "dedup_key": f"glmr:{iid}:upd:{info.get('state')}:{info['sha']}:{info['draft']}:{info['notes']}",
                    "title": f"[GitLab {project}] MR !{iid} 更新",
                    "summary": f"{info['title']}（{'；'.join(parts) or '有更新'}）",
                    "url": info["url"],
                    "payload": {"source_kind": "gitlab_mrs", "project": project, "iid": int(iid), **info},
                })
        return {"mrs": current}, events

    def _scan_gitlab_issues(self, rule: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        cfg = rule["config"]
        project = str(cfg.get("project") or "").strip()
        if not project:
            raise ValueError("gitlab_issues requires config.project")
        base_url = str(cfg.get("base_url") or "https://gitlab.com").rstrip("/")
        state_filter = str(cfg.get("state") or "opened").strip()
        labels = [str(lb).strip() for lb in (cfg.get("labels") or []) if str(lb).strip()]
        proj_enc = urllib.parse.quote(project, safe="")
        url = f"{base_url}/api/v4/projects/{proj_enc}/issues?state={state_filter}&per_page=20"
        if labels:
            url += "&labels=" + urllib.parse.quote(",".join(labels))
        status, body, _ = self._fetch(url, self._gitlab_headers(cfg), 15.0)
        if not (200 <= status < 300):
            raise RuntimeError(f"GitLab Issues HTTP {status}: {body[:160]}")
        raw_items = json.loads(body)
        if not isinstance(raw_items, list):
            raise RuntimeError("Unexpected GitLab Issues payload")

        current: dict[str, dict[str, Any]] = {}
        for it in raw_items:
            iid = str(it["iid"])
            current[iid] = {
                "title": str(it.get("title") or ""),
                "labels": sorted(str(x) for x in (it.get("labels") or [])),
                "notes": int(it.get("user_notes_count") or 0),
                "updated_at": str(it.get("updated_at") or ""),
                "url": str(it.get("web_url") or ""),
            }
        prev = (rule.get("state") or {}).get("issues") if isinstance(rule.get("state"), dict) else None
        if prev is None:
            return {"issues": current}, []

        events: list[dict[str, Any]] = []
        for iid, info in current.items():
            old = prev.get(iid)
            if old is None:
                events.append({
                    "dedup_key": f"glissue:{iid}:new:{info['updated_at']}",
                    "title": f"[GitLab {project}] 新 Issue #{iid}",
                    "summary": info["title"],
                    "url": info["url"],
                    "payload": {"source_kind": "gitlab_issues", "project": project, "iid": int(iid), **info},
                })
            elif old.get("labels") != info["labels"] or int(old.get("notes", 0)) < info["notes"]:
                parts = []
                if old.get("labels") != info["labels"]:
                    parts.append(f"标签: {', '.join(info['labels']) or '无'}")
                if info["notes"] > int(old.get("notes", 0)):
                    parts.append(f"评论 {old.get('notes', 0)}→{info['notes']}")
                events.append({
                    "dedup_key": f"glissue:{iid}:upd:{info['notes']}:{','.join(info['labels'])}",
                    "title": f"[GitLab {project}] Issue #{iid} 更新",
                    "summary": f"{info['title']}（{'；'.join(parts)}）",
                    "url": info["url"],
                    "payload": {"source_kind": "gitlab_issues", "project": project, "iid": int(iid), **info},
                })
        return {"issues": current}, events


"""Script and AIHot scanner mixin for UnifiedWatcher."""
from __future__ import annotations

import datetime as dt
import json
import os
import re
import subprocess
import sys
from typing import Any
from zoneinfo import ZoneInfo


class ExtraWatchersMixin:
    """Scanners for script, aihot_resets, and aihot_items."""

    def _scan_script(self, rule: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        """Run an allowlisted probe script from <state_dir>/watchers/<script> (supports webchanges & auth_expired)."""
        cfg = rule["config"]
        if cfg.get("passive_ingest"):
            return (rule.get("state") or {}), []
        script_name = str(cfg.get("script") or "").strip()
        if not script_name or not re.fullmatch(r"[A-Za-z0-9._-]+", script_name) or script_name in (".", ".."):
            raise ValueError("script requires a safe filename in <state_dir>/watchers/ (no path separators)")
        watchers_dir = (self.store.state_dir / "watchers").resolve()
        target = (watchers_dir / script_name).resolve()
        if target.parent != watchers_dir or not target.is_file():
            raise FileNotFoundError(f"watcher script not found in allowlisted dir: {target}")

        timeout_s = max(5, min(120, int(cfg.get("timeout_s") or 30)))
        cmd = [sys.executable, str(target)] if target.suffix == ".py" else [str(target)]
        # Minimal allowlisted env: never leak bot tokens / API keys into external probe scripts
        safe_env_keys = {"PATH", "HOME", "LANG", "LC_ALL", "TZ", "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "no_proxy"}
        extra_pass = {str(k).strip() for k in (cfg.get("pass_env") or []) if str(k).strip()}
        env = {k: v for k, v in os.environ.items() if k in safe_env_keys or k in extra_pass}
        env["WAGTAIL_RULE_ID"] = rule["id"]
        env["WAGTAIL_RULE_CONFIG_JSON"] = json.dumps(cfg, ensure_ascii=False)
        proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=timeout_s, env=env, check=False)
        if proc.returncode != 0:
            raise RuntimeError(f"script {script_name} exited {proc.returncode}: {(proc.stderr or proc.stdout).strip()[:200]}")
        if len(proc.stdout.encode("utf-8")) > 1024 * 1024:
            raise RuntimeError(f"script {script_name} stdout exceeded 1 MiB limit")

        data = json.loads(proc.stdout.strip() or "{}")
        if not isinstance(data, dict):
            raise RuntimeError(f"script {script_name} must output a JSON object")

        prev = rule.get("state") if isinstance(rule.get("state"), dict) else None
        prev_ids = list((prev or {}).get("seen_ids") or [])

        if data.get("auth_expired"):
            day_tag = dt.datetime.now(ZoneInfo(self.tz_name)).strftime("%Y-%m-%d")
            msg = str(data.get("message") or f"{rule['name']} 登录态已过期，请刷新 Cookie/会话").strip()
            ev = {
                "dedup_key": f"auth_expired:{day_tag}",
                "title": f"🔑 [{rule['name']}] 登录态已过期",
                "summary": msg[:300],
                "url": str(data.get("url") or cfg.get("url") or "") or None,
                "payload": {"source_kind": "script", "auth_expired": True, "script": script_name},
            }
            return {"seen_ids": prev_ids, "auth_expired": True}, [ev]

        raw_items = data.get("items")
        if not isinstance(raw_items, list):
            raise RuntimeError(f"script {script_name} JSON missing 'items' list")
        items = [it for it in raw_items if isinstance(it, dict) and str(it.get("id") or "").strip()]
        seen_ids = [str(it["id"]).strip() for it in items]
        if prev is None or prev.get("seen_ids") is None:
            return {"seen_ids": seen_ids}, []

        prev_set = set(prev_ids)
        events: list[dict[str, Any]] = []
        for it in items:
            iid = str(it["id"]).strip()
            if iid in prev_set:
                continue
            title = str(it.get("title") or iid).strip()[:220]
            summary = str(it.get("summary") or title).strip()[:400]
            events.append({
                "dedup_key": f"script:{iid}",
                "title": f"[{rule['name']}] {title}",
                "summary": summary,
                "url": str(it.get("url") or cfg.get("url") or "") or None,
                "payload": {"source_kind": "script", "script": script_name, **it},
            })
        merged = list(dict.fromkeys([*seen_ids, *prev_ids]))[:300]
        return {"seen_ids": merged, "auth_expired": False}, events

    def _scan_aihot_resets(self, rule: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        """Monitor aihot.news quota reset announcements (antigravity/codex/claude/grok-bot)."""
        cfg = rule["config"]
        products = cfg.get("products")
        if not products:
            single = str(cfg.get("product") or "").strip()
            products = [single] if single else ["antigravity", "codex", "claude"]
        products = [str(p).strip().lower() for p in products if str(p).strip()]
        base_url = str(cfg.get("base_url") or "https://aihot.news").rstrip("/")

        prev = rule.get("state") if isinstance(rule.get("state"), dict) else None
        prev_seen = dict((prev or {}).get("seen") or {})
        prev_etags = dict((prev or {}).get("etags") or {})
        is_baseline = prev is None

        new_seen = dict(prev_seen)
        new_etags = dict(prev_etags)
        events: list[dict[str, Any]] = []

        for prod in products:
            url = f"{base_url}/api/v1/{prod}-resets/recent"
            hdrs: dict[str, str] = {}
            if prev_etags.get(prod):
                hdrs["If-None-Match"] = prev_etags[prod]
            status, body, resp_hdrs = self._fetch(url, hdrs, 15.0)
            if status == 304:
                continue
            if not (200 <= status < 300):
                raise RuntimeError(f"aihot {prod}-resets HTTP {status}: {body[:160]}")
            if resp_hdrs.get("etag"):
                new_etags[prod] = resp_hdrs["etag"]
            parsed = json.loads(body)
            ev_list = parsed.get("events") if isinstance(parsed, dict) else []
            if not isinstance(ev_list, list):
                continue
            for item in ev_list:
                if not isinstance(item, dict):
                    continue
                eid = str(item.get("id") or "").strip()
                if not eid:
                    continue
                ev_status = str(item.get("status") or "").strip()
                key = f"{prod}:{eid}"
                old_status = prev_seen.get(key)
                new_seen[key] = ev_status
                if is_baseline:
                    continue
                if old_status == ev_status:
                    continue
                title = str(item.get("title") or f"{prod} 额度重置更新").strip()
                pres = item.get("presentation") if isinstance(item.get("presentation"), dict) else {}
                audience = str(pres.get("audienceZh") or "").strip()
                products_zh = str(pres.get("productsZh") or "").strip()
                posts = item.get("posts") if isinstance(item.get("posts"), list) else []
                first_text = str((posts[0] or {}).get("text") or "").strip() if posts else ""
                summary_parts = [p for p in (first_text, f"对象：{audience}" if audience else "", f"产品：{products_zh}" if products_zh else "") if p]
                events.append(
                    {
                        "dedup_key": f"reset:{key}:{ev_status}",
                        "title": f"[额度重置/{prod}] {title}",
                        "summary": "；".join(summary_parts) or title,
                        "url": str(item.get("url") or f"{base_url}/{prod}-reset"),
                        "payload": {"product": prod, "event_id": eid, "status": ev_status},
                    }
                )

        # Keep recent 200 seen reset IDs
        if len(new_seen) > 200:
            new_seen = dict(list(new_seen.items())[-200:])
        return {"seen": new_seen, "etags": new_etags}, events

    def _scan_aihot_items(self, rule: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        """Monitor aihot.news selected items filtered by minimum score (for morning/midday/evening briefs)."""
        cfg = rule["config"]
        base_url = str(cfg.get("base_url") or "https://aihot.news").rstrip("/")
        min_score = int(cfg.get("min_score") if cfg.get("min_score") is not None else 78)
        limit = max(5, min(50, int(cfg.get("limit") or 30)))
        category = str(cfg.get("category") or "").strip()

        url = f"{base_url}/api/v1/items?limit={limit}"
        if category:
            url += f"&category={category}"

        prev = rule.get("state") if isinstance(rule.get("state"), dict) else None
        hdrs: dict[str, str] = {}
        if prev and prev.get("etag"):
            hdrs["If-None-Match"] = str(prev["etag"])

        status, body, resp_hdrs = self._fetch(url, hdrs, 15.0)
        if status == 304 and prev is not None:
            return prev, []
        if not (200 <= status < 300):
            raise RuntimeError(f"aihot items HTTP {status}: {body[:160]}")

        parsed = json.loads(body)
        items = parsed.get("items") if isinstance(parsed, dict) else []
        if not isinstance(items, list):
            raise RuntimeError("Unexpected aihot items payload")

        seen_ids = [str(it.get("id") or "") for it in items if isinstance(it, dict) and it.get("id")]
        new_etag = resp_hdrs.get("etag") or (prev.get("etag") if prev else None)
        if prev is None:
            return {"seen_ids": seen_ids, "etag": new_etag}, []

        prev_set = set(prev.get("seen_ids") or [])
        events: list[dict[str, Any]] = []
        for it in items:
            if not isinstance(it, dict):
                continue
            iid = str(it.get("id") or "").strip()
            if not iid or iid in prev_set:
                continue
            score = int(it.get("score") or 0)
            if score < min_score:
                continue
            title = str(it.get("title") or "").strip()
            reason = str(it.get("reason") or it.get("summary") or "").strip()
            links = it.get("links") if isinstance(it.get("links"), dict) else {}
            item_url = str(links.get("original") or links.get("aihot") or "")
            events.append(
                {
                    "dedup_key": f"aihot:{iid}",
                    "title": f"[{score}] {title}",
                    "summary": reason[:200] or title,
                    "url": item_url or None,
                    "payload": {
                        "source_kind": "aihot_items",
                        "item_id": iid,
                        "score": score,
                        "category": str(it.get("category") or ""),
                        "publishedAt": str(it.get("publishedAt") or ""),
                    },
                }
            )

        merged_ids = list(dict.fromkeys([*seen_ids, *(prev.get("seen_ids") or [])]))[:300]
        return {"seen_ids": merged_ids, "etag": new_etag}, events


"""Standalone Wagtail Core daemon (Brain + SQLite State + Unified Watcher + Channel Bridge).

Decouples the core agent/watcher runtime from thin channel adapters (Telegram, WeChat)
so restarting a channel adapter never interrupts Watcher polling, scheduled briefs,
or sibling channel traffic.
"""
from __future__ import annotations

import argparse
import json
import os
import pathlib
import sys
import threading
import time
import uuid
from typing import Any

from .brain import WagtailBrain
from .event_bus import EventBus, event_from_watcher
from .hub_tools import DEFAULT_CLUSTER_DIR, HubClient
from .llm import LLMProfile, resolve_llm_profile
from .protocol import load_token_file
from .weixin_channel_api import (
    ChannelBridgeServer,
    WeixinChannelBridgeHandler,
    WeixinOutboxRelay,
    make_brain_turn_handler,
    parse_bridge_listen,
)


class WagtailCoreDaemon:
    """Hosts WagtailBrain, UnifiedWatcher tick loop, and authenticated Channel Bridge + Outbox API."""

    def __init__(
        self,
        brain: WagtailBrain,
        *,
        bridge_token: str,
        listen_host: str = "127.0.0.1",
        listen_port: int = 18782,
        tls_cert: str | None = None,
        tls_key: str | None = None,
        enable_watcher: bool = True,
        watcher_tick_s: float = 60.0,
        polish_notifications: bool = True,
        owner_session_ids: list[str] | None = None,
    ):
        self.brain = brain
        self.enable_watcher = bool(enable_watcher)
        self.watcher_tick_s = max(1.0, float(watcher_tick_s))
        self.polish_notifications = bool(polish_notifications)
        if owner_session_ids is not None:
            self.owner_session_ids = [s.strip() for s in owner_session_ids if s.strip()]
        else:
            raw_uids = os.environ.get("WAGTAIL_TG_ALLOWED_USER_IDS", "")
            self.owner_session_ids = [f"tg-{u.strip()}" for u in raw_uids.split(",") if u.strip()]
        self._tick_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._watcher_thread: threading.Thread | None = None

        self._bridge_handler = WeixinChannelBridgeHandler(
            bridge_token,
            make_brain_turn_handler(self.brain),
        )
        self.weixin_outbox_relay = WeixinOutboxRelay(
            bridge_token,
            queue_dir=self.brain.state_dir / "weixin_relay_outbox",
        )
        self.autonomous_scheduler = self.brain.make_autonomous_scheduler(
            notify_fn=self._deliver_autonomous_notification,
        )
        self.event_bus = EventBus(scheduler=self.autonomous_scheduler)
        self._server = ChannelBridgeServer(
            self._bridge_handler,
            host=listen_host,
            port=listen_port,
            tls_cert=tls_cert,
            tls_key=tls_key,
            extra_get_handlers={
                "/api/v1/outbox/pending": self._handle_outbox_pending,
            },
            extra_post_handlers={
                "/api/v1/outbox/ack": self._handle_outbox_ack,
                "/api/v1/channel/outbox/pull": self.weixin_outbox_relay.handle_http_pull,
            },
        )

    @property
    def base_url(self) -> str:
        return self._server.base_url

    @property
    def port(self) -> int:
        return self._server.port

    def _handle_outbox_pending(self, authorization_header: str | None) -> tuple[int, dict[str, Any]]:
        if not self._bridge_handler.verify_bearer(authorization_header):
            return 401, {"ok": False, "error": "unauthorized"}
        pending = self.brain.watch_store.list_pending_immediate(limit=50)
        items: list[dict[str, Any]] = []
        for ev in pending:
            raw_text = self.brain.watcher.format_immediate_alert([ev])
            text = raw_text
            if self.polish_notifications:
                try:
                    text = self.brain.polish_notification(raw_text, kind="alert") or raw_text
                except Exception:
                    text = raw_text
            items.append(
                {
                    "event_id": ev.get("id") or ev.get("event_id") or "",
                    "rule_id": ev.get("rule_id", ""),
                    "priority": ev.get("priority", "normal"),
                    "text": text,
                }
            )
        return 200, {"ok": True, "items": items}

    def _record_outbound_notice_to_owners(self, batch_key: str, text: str) -> None:
        clean = (text or "").strip()
        if not clean or not self.owner_session_ids or not hasattr(self.brain, "sessions"):
            return
        snippet = clean[:2000] + ("..." if len(clean) > 2000 else "")

        def _append_notice(st: dict) -> None:
            turns = list(st.get("recent_turns") or [])
            turns.append({"role": "assistant", "content": f"[后台监控/通知推送] {snippet}"})
            if len(turns) > 24:
                turns = turns[-24:]
            st["recent_turns"] = turns

        for sid in self.owner_session_ids:
            try:
                if hasattr(self.brain.sessions, "mutate"):
                    self.brain.sessions.mutate(sid, _append_notice)
                else:
                    st = self.brain.sessions.load(sid)
                    _append_notice(st)
                    self.brain.sessions.save(st)
                if hasattr(self.brain.sessions, "append_raw_event"):
                    self.brain.sessions.append_raw_event(
                        sid,
                        "assistant",
                        {"content": snippet, "source": "proactive_notice", "batch_key": batch_key},
                    )
            except Exception:
                continue

    def _deliver_autonomous_notification(
        self,
        channel: str,
        text: str,
        priority: str = "normal",
        *,
        pending_approval: dict | None = None,
    ) -> None:
        clean_chan = (channel or "telegram").strip().lower()
        clean_text = (text or "").strip()
        if not clean_text and not pending_approval:
            return
        prefix = "🚨 " if priority == "urgent" else ""
        wants_wx = clean_chan in ("weixin", "both", "all")
        wants_tg = clean_chan in ("telegram", "both", "all")
        if wants_wx and clean_text:
            try:
                self.weixin_outbox_relay.enqueue(f"{prefix}{clean_text}", priority=priority)
            except Exception:
                if not wants_tg:
                    raise
        if not wants_tg:
            return
        if pending_approval is not None:
            for sid in self.owner_session_ids:
                try:
                    def _stage_pending(st: dict) -> None:
                        if not st.get("pending_approval"):
                            st["pending_approval"] = pending_approval

                    if hasattr(self.brain.sessions, "mutate"):
                        self.brain.sessions.mutate(sid, _stage_pending)
                    else:
                        st = self.brain.sessions.load(sid)
                        _stage_pending(st)
                        self.brain.sessions.save(st)
                except Exception:
                    continue
        dedup = f"auto:{uuid.uuid4().hex[:12]}"
        eff_prio = priority if priority in ("urgent", "normal", "low") else "normal"
        self.brain.watch_store.record_event(
            rule_id="autonomous:notify",
            dedup_key=dedup,
            priority=eff_prio,
            title="Autonomous Task Notification",
            summary=f"{prefix}{clean_text or '待确认操作'}",
            url=None,
            payload={"source": "autonomous", "pending_approval": pending_approval},
            delivery_status="pending_immediate",
        )

    def _handle_outbox_ack(self, authorization_header: str | None, raw_body: bytes) -> tuple[int, dict[str, Any]]:
        if not self._bridge_handler.verify_bearer(authorization_header):
            return 401, {"ok": False, "error": "unauthorized"}
        try:
            payload = json.loads(raw_body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            return 400, {"ok": False, "error": f"invalid JSON: {exc}"}
        if not isinstance(payload, dict) or not isinstance(payload.get("event_ids"), list):
            return 400, {"ok": False, "error": "event_ids must be a list"}
        ids = [str(x).strip() for x in payload["event_ids"] if str(x).strip()]
        if ids:
            # Also consume any underlying queued_digest event IDs bundled inside brief outbox entries
            extra_ids: list[str] = []
            acked_notices: list[tuple[str, str]] = []
            id_set = set(ids)
            for pending_ev in self.brain.watch_store.list_pending_immediate(limit=200):
                ev_id = str(pending_ev.get("id") or pending_ev.get("event_id") or "")
                if ev_id in id_set:
                    summary_txt = str(pending_ev.get("summary") or pending_ev.get("title") or "").strip()
                    if summary_txt:
                        acked_notices.append((f"outbox:{ev_id}", summary_txt))
                    ev_payload = pending_ev.get("payload")
                    if isinstance(ev_payload, dict):
                        for did in ev_payload.get("digest_event_ids") or []:
                            did_s = str(did).strip()
                            if did_s:
                                extra_ids.append(did_s)
            all_ids = list(dict.fromkeys([*ids, *extra_ids]))
            self.brain.watch_store.mark_events_sent(all_ids)
            for b_key, notice_txt in acked_notices:
                self._record_outbound_notice_to_owners(b_key, notice_txt)
        return 200, {"ok": True, "acked": len(ids)}

    _RETRY_META_KEY = "core_daemon:auto_dispatch_retry"

    def _load_retry_events(self) -> list[dict[str, Any]]:
        raw = self.brain.watch_store.get_meta(self._RETRY_META_KEY, "")
        if not raw:
            return []
        try:
            data = json.loads(raw)
            return [x for x in data if isinstance(x, dict)] if isinstance(data, list) else []
        except Exception:
            return []

    def _save_retry_events(self, events: list[dict[str, Any]]) -> None:
        self.brain.watch_store.set_meta(
            self._RETRY_META_KEY,
            json.dumps(events[-50:], ensure_ascii=False, separators=(",", ":")),
        )

    def _run_auto_dispatches(self, events: list[dict[str, Any]], *, now_dt=None) -> list[dict[str, Any]]:
        """Execute or enqueue confirmation notices for watcher events matching auto_dispatch."""
        watcher = self.brain.watcher
        plans = watcher.plan_auto_dispatches(events, now_dt=now_dt)
        if not plans:
            # Clear retry entries that no longer produce any eligible plans (e.g. already dispatched)
            if self._load_retry_events():
                self._save_retry_events([])
            return []
        # Map (rule_id, pr_number) -> source event so transient failures can persist independently of outbox ACK
        ev_by_key: dict[tuple[str, int], dict[str, Any]] = {}
        for ev in events:
            p = ev.get("payload") if isinstance(ev.get("payload"), dict) else {}
            if p.get("pr_number") is not None:
                ev_by_key[(str(ev.get("rule_id") or ""), int(p["pr_number"]))] = ev

        executed: list[dict[str, Any]] = []
        next_retry: dict[str, dict[str, Any]] = {}
        wt = self.brain._worker_tools_factory()
        for plan in plans:
            rid = plan["rule_id"]
            dedup_scope = plan["dedup_scope"]
            day_key = plan["day_meta_key"]
            repo = plan["repo"]
            pr_num = int(plan["pr_number"])
            pr_url = f"https://github.com/{repo}/pull/{pr_num}"
            workers = list(plan["workers"])

            if plan["mode"] == "auto":
                dispatched: list[tuple[str, str]] = []
                failed: list[tuple[str, str]] = []
                for w in workers:
                    try:
                        dres = wt.execute_dispatch(
                            {
                                "worker": w,
                                "dispatch_repo": repo,
                                "target_repo": repo,
                                "pr_number": pr_num,
                                "task_type": "review",
                                "review_round": plan.get("review_round"),
                                "head_sha": plan.get("head_sha"),
                                "trigger_comment_id": plan.get("trigger_comment_id"),
                                "message": plan["message"],
                            }
                        )
                    except Exception as exc:
                        dres = {"ok": False, "error": str(exc)}
                    if dres.get("ok"):
                        tid = str(dres.get("task_id") or "1")
                        watcher.store.set_meta(f"auto_disp:{rid}:{dedup_scope}:{w}", tid)
                        dispatched.append((w, tid))
                    else:
                        err = str(dres.get("error") or dres.get("body") or f"HTTP {dres.get('status')}")[:180]
                        failed.append((w, err))
                if failed:
                    src_ev = ev_by_key.get((rid, pr_num))
                    if src_ev is not None:
                        next_retry[f"{rid}:{dedup_scope}"] = src_ev
                if dispatched:
                    try:
                        cur_cnt = int(watcher.store.get_meta(day_key, "0") or "0")
                    except ValueError:
                        cur_cnt = 0
                    watcher.store.set_meta(day_key, str(cur_cnt + 1))
                lines = [
                    f"🤖 Wagtail 自动派发审查（{plan['trigger_desc']}）",
                    f"- 对象：{repo} PR #{pr_num}",
                    f"- 链接：{pr_url}",
                ]
                if dispatched:
                    lines.append("- 已唤醒：" + "；".join(f"{w} ({tid})" for w, tid in dispatched))
                if failed:
                    lines.append("- 唤醒失败：" + "；".join(f"{w} ({err})" for w, err in failed))
                self.brain.watch_store.record_event(
                    rule_id=f"autodisp:{rid}",
                    dedup_key=f"autodisp:{rid}:{dedup_scope}:{'ok' if not failed else 'partial'}",
                    priority="normal",
                    title=f"Auto-dispatch {repo} PR #{pr_num}",
                    summary="\n".join(lines),
                    url=pr_url,
                    payload={"mode": "auto", "dispatched": dispatched, "failed": failed},
                    delivery_status="pending_immediate",
                )
                executed.append(
                    {
                        "mode": "auto",
                        "rule_id": rid,
                        "repo": repo,
                        "pr_number": pr_num,
                        "dispatched": dispatched,
                        "failed": failed,
                    }
                )
            else:
                # Require explicit owner_session_ids (shared with channel adapter); never stage into a phantom fallback session
                if not self.owner_session_ids:
                    print(
                        f"[wagtail-core] skipping confirm-mode auto_dispatch for {repo} PR #{pr_num}: "
                        "no owner_session_ids configured (--allowed-user-ids / WAGTAIL_TG_ALLOWED_USER_IDS)",
                        file=sys.stderr,
                    )
                    continue
                staged_sessions: list[str] = []
                aid = "wdisp-" + uuid.uuid4().hex[:12]
                staged_ok = False
                for sid in self.owner_session_ids:
                    try:
                        st = self.brain.sessions.load(sid)
                        if st.get("pending_approval"):
                            continue
                        st["pending_approval"] = {
                            "approval_id": aid,
                            "kind": "worker_dispatch",
                            "params": {
                                "worker": workers[0] if len(workers) == 1 else ",".join(workers),
                                "workers": workers,
                                "dispatch_repo": repo,
                                "target_repo": repo,
                                "pr_number": pr_num,
                                "task_type": "review",
                                "review_round": plan.get("review_round"),
                                "head_sha": plan.get("head_sha"),
                                "trigger_comment_id": plan.get("trigger_comment_id"),
                                "message": plan["message"],
                                "reason": f"Watcher confirm-mode dispatch ({plan['trigger_desc']})",
                            },
                        }
                        self.brain.sessions.save(st)
                        staged_sessions.append(sid)
                        staged_ok = True
                    except Exception:
                        continue
                if staged_ok:
                    for w in workers:
                        watcher.store.set_meta(f"auto_disp:{rid}:{dedup_scope}:{w}", f"confirm:{aid}")
                    self.brain.watch_store.record_event(
                        rule_id=f"autodisp:{rid}",
                        dedup_key=f"autodisp-confirm:{rid}:{dedup_scope}",
                        priority="normal",
                        title=f"待确认审查派单：{repo} PR #{pr_num}",
                        summary=(
                            f"检测到 {plan['trigger_desc']}，待派发 workers={','.join(workers)}（{pr_url}）。\n"
                            f"approval_id={aid}，回复 ok 批准执行，或回复 取消 放弃。"
                        ),
                        url=pr_url,
                        payload={
                            "mode": "confirm",
                            "approval_id": aid,
                            "workers": workers,
                            "pr_number": pr_num,
                            "sessions": staged_sessions,
                        },
                        delivery_status="pending_immediate",
                    )
                    executed.append(
                        {
                            "mode": "confirm",
                            "approval_id": aid,
                            "rule_id": rid,
                            "repo": repo,
                            "pr_number": pr_num,
                            "workers": workers,
                            "sessions": staged_sessions,
                        }
                    )
        self._save_retry_events(list(next_retry.values()))
        return executed

    def tick_watcher_once(self, *, now_dt=None) -> dict[str, Any]:
        """Run one synchronous UnifiedWatcher poll_due + auto_dispatch + due brief slot check."""
        with self._tick_lock:
            poll_res = self.brain.watcher.poll_due(now_dt=now_dt)
            new_events = list(poll_res.get("immediate") or []) + list(poll_res.get("queued") or [])
            seen_ids = {str(ev.get("id") or "") for ev in new_events if ev.get("id")}
            retry_events = [
                ev
                for ev in self._load_retry_events()
                if str(ev.get("id") or "") not in seen_ids
            ]
            for ev in retry_events:
                if ev.get("id"):
                    seen_ids.add(str(ev["id"]))
            pending_events = [
                ev
                for ev in self.brain.watch_store.list_pending_immediate(limit=50)
                if str(ev.get("id") or "") not in seen_ids
            ]
            dispatches = self._run_auto_dispatches([*new_events, *retry_events, *pending_events], now_dt=now_dt)
            brief_slots: list[str] = []
            for slot, date_str in self.brain.watcher.due_brief_slots(now_dt=now_dt):
                brief_text, digest_event_ids = self.brain.watcher.build_brief(slot=slot, now_dt=now_dt)
                if brief_text:
                    self.brain.watch_store.record_event(
                        rule_id=f"brief:{slot}",
                        dedup_key=f"brief:{slot}:{date_str}",
                        priority="urgent",
                        title=f"{slot} brief ({date_str})",
                        summary=brief_text,
                        url=None,
                        payload={
                            "slot": slot,
                            "date": date_str,
                            "digest_event_ids": list(digest_event_ids),
                        },
                        delivery_status="pending_immediate",
                    )
                    self.brain.watcher.mark_brief_sent(slot, date_str)
                    brief_slots.append(slot)
                    if self.polish_notifications:
                        try:
                            wx_brief = self.brain.polish_notification(brief_text, kind=slot) or brief_text
                        except Exception:
                            wx_brief = brief_text
                    else:
                        wx_brief = brief_text
                    try:
                        self.weixin_outbox_relay.enqueue(wx_brief, priority="normal")
                    except Exception:
                        pass

            eff_now_ts = now_dt.timestamp() if now_dt is not None and hasattr(now_dt, "timestamp") else time.time()
            trigger_dispatched = 0
            rule_kind_cache: dict[str, str | None] = {}
            for ev in new_events:
                try:
                    rid = str(ev.get("rule_id") or "").strip()
                    if rid and rid not in rule_kind_cache:
                        rule_obj = self.brain.watcher.store.get_rule(rid)
                        rule_kind_cache[rid] = (
                            str(rule_obj.get("kind") or "").strip() if isinstance(rule_obj, dict) else None
                        )
                    trig_res = self.event_bus.publish(
                        event_from_watcher(ev, rule_kind=rule_kind_cache.get(rid), now_ts=eff_now_ts),
                        now_ts=eff_now_ts,
                    )
                    trigger_dispatched += sum(1 for r in trig_res if r.get("outcome") in ("succeeded", "failed"))
                except Exception as exc:
                    print(f"[wagtail-core] event_bus publish error: {exc}", file=sys.stderr)

            auto_results: list[dict[str, Any]] = []
            try:
                auto_results = self.autonomous_scheduler.tick(now_ts=eff_now_ts)
            except Exception as exc:
                print(f"[wagtail-core] autonomous scheduler tick error: {exc}", file=sys.stderr)

            return {
                "checked": int(poll_res.get("checked") or 0),
                "immediate_queued": len(poll_res.get("immediate") or []),
                "dispatched": len(dispatches),
                "brief_slots": brief_slots,
                "trigger_dispatched": trigger_dispatched,
                "autonomous_tasks": len(auto_results),
            }

    def _watcher_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                self.tick_watcher_once()
            except Exception as exc:
                print(f"[wagtail-core] watcher tick error: {exc}", file=sys.stderr)
            self._stop_event.wait(self.watcher_tick_s)

    def start(self) -> None:
        self._stop_event.clear()
        self._server.start()
        if self.enable_watcher:
            try:
                self.autonomous_scheduler.recover()
            except Exception as exc:
                print(f"[wagtail-core] autonomous recover error: {exc}", file=sys.stderr)
        if self.enable_watcher and (self._watcher_thread is None or not self._watcher_thread.is_alive()):
            self._watcher_thread = threading.Thread(
                target=self._watcher_loop,
                name="wagtail-core-watcher",
                daemon=True,
            )
            self._watcher_thread.start()

    def close(self) -> None:
        self._stop_event.set()
        self._server.close()
        if self._watcher_thread is not None:
            self._watcher_thread.join(timeout=3.0)
        self.brain.close()

    def serve_forever(self) -> None:
        self.start()
        print(
            f"[wagtail-core] listening on {self.base_url} watcher={self.enable_watcher}",
            file=sys.stderr,
        )
        try:
            while not self._stop_event.is_set():
                time.sleep(0.5)
        except KeyboardInterrupt:
            pass
        finally:
            self.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Wagtail Core Daemon (Brain + State + Watcher + Channel Bridge)")
    parser.add_argument("--state-dir", default=os.environ.get("WAGTAIL_CORE_STATE_DIR", "/opt/wagtail/state"))
    parser.add_argument("--cluster-dir", default=str(DEFAULT_CLUSTER_DIR))
    parser.add_argument("--hub-urls", default=os.environ.get("WAGTAIL_HUB_URLS", ""))
    parser.add_argument("--admin-token-file", default=None)
    parser.add_argument("--ca-cert", default=None)
    parser.add_argument(
        "--allowed-user-ids",
        default=os.environ.get("WAGTAIL_TG_ALLOWED_USER_IDS", ""),
        help="Comma-separated owner numeric Telegram user IDs for confirm-mode approval routing",
    )
    parser.add_argument("--listen", default=os.environ.get("WAGTAIL_CORE_LISTEN", "127.0.0.1:18782"))
    parser.add_argument(
        "--bridge-token-file",
        default=os.environ.get("WAGTAIL_CHANNEL_BRIDGE_TOKEN_FILE", ""),
        help="File containing Bearer token for Channel Bridge & Outbox API (0600)",
    )
    parser.add_argument("--tls-cert", default=os.environ.get("WAGTAIL_CHANNEL_BRIDGE_TLS_CERT", ""))
    parser.add_argument("--tls-key", default=os.environ.get("WAGTAIL_CHANNEL_BRIDGE_TLS_KEY", ""))
    parser.add_argument("--llm-base-url", default=None)
    parser.add_argument("--llm-model", default=None)
    parser.add_argument("--max-calls", type=int, default=16)
    parser.add_argument("--disable-watcher", action="store_true")
    parser.add_argument("--watcher-tick-s", type=float, default=60.0)
    parser.add_argument("--no-llm-polish", action="store_true")
    args = parser.parse_args(argv)

    if not args.bridge_token_file:
        raise ValueError("Provide --bridge-token-file or WAGTAIL_CHANNEL_BRIDGE_TOKEN_FILE")
    bridge_token = load_token_file(args.bridge_token_file)
    has_tls = bool(args.tls_cert and args.tls_key)
    host, port = parse_bridge_listen(args.listen, has_tls=has_tls)

    urls = [u.strip() for u in args.hub_urls.split(",") if u.strip()] if args.hub_urls else None
    if args.admin_token_file:
        if not urls:
            raise ValueError("--hub-urls must be provided with --admin-token-file")
        hub = HubClient(urls, load_token_file(args.admin_token_file), ca_cert=args.ca_cert)
    else:
        hub = HubClient.from_cluster_dir(args.cluster_dir, hub_urls=urls)

    llm_profile = None
    if args.llm_base_url or args.llm_model:
        base_prof = resolve_llm_profile("resident")
        llm_profile = LLMProfile(
            base_url=args.llm_base_url or (base_prof.base_url if base_prof else "http://127.0.0.1:3425/v1"),
            model=args.llm_model or (base_prof.model if base_prof else "qoder-team/qfmodel"),
            api_key=(base_prof.api_key if base_prof else "magpie-local"),
            role="resident",
        )

    brain = WagtailBrain(
        hub=hub,
        state_dir=pathlib.Path(args.state_dir),
        llm_profile=llm_profile,
        max_calls=args.max_calls,
    )
    owner_sessions = [f"tg-{u.strip()}" for u in args.allowed_user_ids.split(",") if u.strip()]
    daemon = WagtailCoreDaemon(
        brain,
        bridge_token=bridge_token,
        listen_host=host,
        listen_port=port,
        tls_cert=args.tls_cert or None,
        tls_key=args.tls_key or None,
        enable_watcher=not args.disable_watcher,
        watcher_tick_s=args.watcher_tick_s,
        polish_notifications=not args.no_llm_polish,
        owner_session_ids=owner_sessions,
    )
    daemon.serve_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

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
from typing import Any

from .brain import WagtailBrain
from .hub_tools import DEFAULT_CLUSTER_DIR, HubClient
from .llm import LLMProfile, resolve_llm_profile
from .protocol import load_token_file
from .weixin_channel_api import (
    ChannelBridgeServer,
    WeixinChannelBridgeHandler,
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
    ):
        self.brain = brain
        self.enable_watcher = bool(enable_watcher)
        self.watcher_tick_s = max(1.0, float(watcher_tick_s))
        self.polish_notifications = bool(polish_notifications)
        self._tick_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._watcher_thread: threading.Thread | None = None

        self._bridge_handler = WeixinChannelBridgeHandler(
            bridge_token,
            make_brain_turn_handler(self.brain),
        )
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
            self.brain.watch_store.mark_events_sent(ids)
        return 200, {"ok": True, "acked": len(ids)}

    def tick_watcher_once(self) -> dict[str, Any]:
        """Run one synchronous UnifiedWatcher poll_due + due brief slot check."""
        with self._tick_lock:
            poll_res = self.brain.watcher.poll_due()
            brief_slots: list[str] = []
            for slot, date_str in self.brain.watcher.due_brief_slots():
                brief_text = self.brain.watcher.build_brief(slot=slot)
                if brief_text:
                    self.brain.watch_store.record_event(
                        rule_id=f"brief:{slot}",
                        dedup_key=f"brief:{slot}:{date_str}",
                        priority="urgent",
                        title=f"{slot} brief ({date_str})",
                        summary=brief_text,
                        url=None,
                        payload={"slot": slot, "date": date_str},
                        delivery_status="pending_immediate",
                    )
                    self.brain.watcher.mark_brief_sent(slot, date_str)
                    brief_slots.append(slot)
            return {
                "scanned": len(poll_res.get("scanned", [])),
                "immediate_queued": len(poll_res.get("immediate", [])),
                "brief_slots": brief_slots,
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
    )
    daemon.serve_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

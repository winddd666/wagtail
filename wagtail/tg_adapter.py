"""Thin Telegram channel adapter talking exclusively to wagtail-core over Channel Bridge.

Contains zero Brain, SQLite, or Watcher logic: restarting this process never interrupts
background Watcher polling, scheduled briefs, or sibling channels (e.g. WeChat).
"""
from __future__ import annotations

import argparse
import json
import os
import ssl
import sys
import threading
import time
import urllib.error
import urllib.request
from typing import Any

from .protocol import load_token_file
from .tg_api import TelegramAPI
from .tg_format import chunk_telegram_text, markdown_to_telegram_html


class CoreBridgeClient:
    """Stdlib HTTP/HTTPS client for wagtail-core Channel Bridge & Outbox endpoints."""

    def __init__(
        self,
        base_url: str,
        auth_token: str,
        *,
        ca_cert: str | None = None,
        timeout_s: float = 120.0,
    ):
        self.base_url = base_url.rstrip("/")
        self._auth_token = (auth_token or "").strip()
        if not self._auth_token:
            raise ValueError("CoreBridgeClient requires a non-empty auth_token")
        self.timeout_s = max(5.0, float(timeout_s))
        self._ssl_ctx: ssl.SSLContext | None = None
        if ca_cert:
            self._ssl_ctx = ssl.create_default_context(cafile=ca_cert)

    def _request(self, method: str, path: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8") if payload is not None else None
        req = urllib.request.Request(
            f"{self.base_url}{path}",
            data=data,
            method=method,
            headers={
                "Authorization": f"Bearer {self._auth_token}",
                "Content-Type": "application/json",
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout_s, context=self._ssl_ctx) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")[:200]
            raise RuntimeError(f"wagtail-core HTTP {exc.code}: {body}") from None

    def send_turn(self, *, session_id: str, sender_id: str, text: str) -> str:
        res = self._request(
            "POST",
            "/api/v1/channel/turn",
            {
                "channel": "telegram",
                "session_id": session_id,
                "sender_id": sender_id,
                "text": text,
            },
        )
        if not res.get("ok"):
            raise RuntimeError(str(res.get("error") or "channel turn failed"))
        return str(res.get("reply") or "").strip() or "(空回复)"

    def pull_outbox(self) -> list[dict[str, Any]]:
        res = self._request("GET", "/api/v1/outbox/pending")
        if not res.get("ok"):
            return []
        items = res.get("items")
        return items if isinstance(items, list) else []

    def ack_outbox(self, event_ids: list[str]) -> int:
        if not event_ids:
            return 0
        res = self._request("POST", "/api/v1/outbox/ack", {"event_ids": event_ids})
        return int(res.get("acked") or 0)


class WagtailTelegramAdapter:
    """Thin Telegram frontend delegating turns and outbox delivery to wagtail-core."""

    def __init__(
        self,
        api: TelegramAPI,
        core_client: CoreBridgeClient,
        allowed_user_ids: set[int],
        *,
        outbox_poll_s: float = 15.0,
    ):
        if not allowed_user_ids:
            raise ValueError("allowed_user_ids must not be empty")
        self.api = api
        self.core = core_client
        self.allowed_user_ids = {int(uid) for uid in allowed_user_ids}
        self.outbox_poll_s = max(1.0, float(outbox_poll_s))
        self._offset = 0
        self._stop_event = threading.Event()

    def _send_rendered(self, chat_id: int, text: str) -> None:
        for chunk in chunk_telegram_text(text):
            try:
                self.api.send_message(chat_id, markdown_to_telegram_html(chunk), parse_mode="HTML")
            except Exception:
                self.api.send_message(chat_id, chunk)

    def handle_update(self, update: dict[str, Any]) -> bool:
        msg = update.get("message")
        if not isinstance(msg, dict):
            return False
        sender = msg.get("from") or {}
        user_id = int(sender.get("id") or 0)
        if user_id not in self.allowed_user_ids:
            return False
        chat_id = int((msg.get("chat") or {}).get("id") or 0)
        text = str(msg.get("text") or "").strip()
        if not chat_id or not text:
            return False
        try:
            self.api.send_chat_action(chat_id, "typing")
        except Exception:
            pass
        try:
            reply = self.core.send_turn(
                session_id=f"tg-{chat_id}",
                sender_id=str(user_id),
                text=text,
            )
        except Exception as exc:
            reply = f"⚠️ 核心服务暂不可用：{str(exc)[:180]}"
        self._send_rendered(chat_id, reply)
        return True

    def poll_outbox_once(self) -> int:
        """Fetch pending outbox items from wagtail-core, deliver to owners, and ack delivered IDs."""
        items = self.core.pull_outbox()
        if not items:
            return 0
        delivered_ids: list[str] = []
        for item in items:
            ev_id = str(item.get("event_id") or "").strip()
            text = str(item.get("text") or "").strip()
            if not ev_id or not text:
                continue
            all_ok = True
            for uid in sorted(self.allowed_user_ids):
                try:
                    self._send_rendered(uid, text)
                except Exception as exc:
                    all_ok = False
                    print(f"[wagtail-tg-adapter] outbox delivery error uid={uid}: {exc}", file=sys.stderr)
            if all_ok:
                delivered_ids.append(ev_id)
        if delivered_ids:
            self.core.ack_outbox(delivered_ids)
        return len(delivered_ids)

    def _outbox_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                self.poll_outbox_once()
            except Exception as exc:
                print(f"[wagtail-tg-adapter] outbox poll error: {exc}", file=sys.stderr)
            self._stop_event.wait(self.outbox_poll_s)

    def stop(self) -> None:
        self._stop_event.set()

    def run_forever(self, *, poll_timeout_s: int = 25) -> None:
        self._stop_event.clear()
        outbox_thread = threading.Thread(
            target=self._outbox_loop,
            name="wagtail-tg-adapter-outbox",
            daemon=True,
        )
        outbox_thread.start()
        try:
            while not self._stop_event.is_set():
                try:
                    updates = self.api.get_updates(offset=self._offset, timeout_s=poll_timeout_s)
                    for upd in updates:
                        uid = int(upd.get("update_id") or 0)
                        if uid >= self._offset:
                            self._offset = uid + 1
                        self.handle_update(upd)
                except Exception as exc:
                    print(f"[wagtail-tg-adapter] poll error: {exc}", file=sys.stderr)
                    time.sleep(3.0)
        except KeyboardInterrupt:
            pass
        finally:
            self.stop()
            outbox_thread.join(timeout=2.0)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Wagtail Thin Telegram Adapter (talks to wagtail-core)")
    parser.add_argument("--bot-token-file", help="Path to Telegram Bot token file (0600)")
    parser.add_argument(
        "--allowed-user-ids",
        default=os.environ.get("WAGTAIL_TG_ALLOWED_USER_IDS", ""),
        help="Comma-separated Telegram owner numeric user IDs",
    )
    parser.add_argument(
        "--core-url",
        default=os.environ.get("WAGTAIL_CORE_URL", "http://127.0.0.1:18782"),
        help="Base URL of wagtail-core Channel Bridge",
    )
    parser.add_argument(
        "--bridge-token-file",
        default=os.environ.get("WAGTAIL_CHANNEL_BRIDGE_TOKEN_FILE", ""),
        help="File containing Bearer token for wagtail-core",
    )
    parser.add_argument("--ca-cert", default=None)
    parser.add_argument("--outbox-poll-s", type=float, default=15.0)
    args = parser.parse_args(argv)

    token = (
        load_token_file(args.bot_token_file)
        if args.bot_token_file
        else os.environ.get("WAGTAIL_TG_BOT_TOKEN", "").strip()
    )
    if not token:
        raise ValueError("Provide --bot-token-file or WAGTAIL_TG_BOT_TOKEN")
    if not args.bridge_token_file:
        raise ValueError("Provide --bridge-token-file or WAGTAIL_CHANNEL_BRIDGE_TOKEN_FILE")
    allowed = {int(x.strip()) for x in args.allowed_user_ids.split(",") if x.strip()}
    if not allowed:
        raise ValueError("Provide --allowed-user-ids or WAGTAIL_TG_ALLOWED_USER_IDS")

    api = TelegramAPI(token)
    core = CoreBridgeClient(args.core_url, load_token_file(args.bridge_token_file), ca_cert=args.ca_cert)
    adapter = WagtailTelegramAdapter(api, core, allowed, outbox_poll_s=args.outbox_poll_s)
    adapter.run_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

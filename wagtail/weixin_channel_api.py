"""Authenticated HTTP bridge contract for edge channel daemons -> central WagtailBrain.

Kept intentionally standalone (pure Python stdlib) so the central control plane
can mount ``WeixinChannelBridgeHandler.handle_http_turn`` on ``/api/v1/channel/turn``
with a single route registration, while edge daemons and offline integration tests
can exercise the exact same authenticated HTTP contract via ``ChannelBridgeServer``.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import hmac
import http.server
import json
import ssl
import threading
import time
from typing import Callable


MAX_CHANNEL_TURN_BODY_BYTES = 64 * 1024
ALLOWED_CHANNELS = frozenset({"weixin", "telegram", "qq"})


@dataclass(frozen=True)
class ChannelTurnRequest:
    channel: str
    session_id: str
    sender_id: str
    text: str
    attachments: list[dict] = field(default_factory=list)


class WeixinChannelBridgeHandler:
    """Validates, authenticates, serializes, and dispatches ``/api/v1/channel/turn``."""

    def __init__(
        self,
        auth_token: str,
        turn_fn: Callable[[ChannelTurnRequest], str],
        *,
        max_body_bytes: int = MAX_CHANNEL_TURN_BODY_BYTES,
    ):
        clean_tok = (auth_token or "").strip()
        if not clean_tok:
            raise ValueError("WeixinChannelBridgeHandler requires a non-empty auth_token")
        self._auth_token = clean_tok
        self._turn_fn = turn_fn
        self.max_body_bytes = max(1024, int(max_body_bytes))
        self._locks_guard = threading.Lock()
        self._session_locks: dict[str, threading.Lock] = {}

    def verify_bearer(self, authorization_header: str | None) -> bool:
        raw = (authorization_header or "").strip()
        if not raw.lower().startswith("bearer "):
            return False
        presented = raw[7:].strip()
        return bool(presented) and hmac.compare_digest(presented, self._auth_token)

    def _get_session_lock(self, session_id: str) -> threading.Lock:
        with self._locks_guard:
            lock = self._session_locks.get(session_id)
            if lock is None:
                lock = threading.Lock()
                self._session_locks[session_id] = lock
            return lock

    def parse_request(self, raw_body: bytes) -> ChannelTurnRequest:
        if len(raw_body) > self.max_body_bytes:
            raise OverflowError(f"channel turn payload exceeds {self.max_body_bytes} bytes")
        try:
            data = json.loads(raw_body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError(f"invalid JSON body: {exc}") from None
        if not isinstance(data, dict):
            raise ValueError("JSON body must be an object")

        channel = str(data.get("channel") or "").strip().lower()
        if channel not in ALLOWED_CHANNELS:
            raise ValueError(f"unsupported channel: {channel!r}")
        session_id = str(data.get("session_id") or "").strip()
        sender_id = str(data.get("sender_id") or "").strip()
        text = str(data.get("text") or "").strip()
        if not session_id or len(session_id) > 128:
            raise ValueError("session_id must be 1..128 chars")
        if not sender_id or len(sender_id) > 256:
            raise ValueError("sender_id must be 1..256 chars")

        raw_att = data.get("attachments") or []
        if not isinstance(raw_att, list) or len(raw_att) > 16:
            raise ValueError("attachments must be a list of at most 16 items")
        clean_att: list[dict] = []
        for item in raw_att:
            if not isinstance(item, dict):
                raise ValueError("each attachment must be a JSON object")
            clean_att.append(
                {
                    "name": str(item.get("name") or "")[:160],
                    "path": str(item.get("path") or "")[:512],
                    "size": int(item.get("size") or 0),
                    "sha256": str(item.get("sha256") or "")[:64],
                }
            )
        if not text and not clean_att:
            raise ValueError("either text or attachments must be non-empty")

        return ChannelTurnRequest(
            channel=channel,
            session_id=session_id,
            sender_id=sender_id,
            text=text,
            attachments=clean_att,
        )

    def handle_http_turn(
        self,
        authorization_header: str | None,
        raw_body: bytes,
    ) -> tuple[int, dict]:
        if not self.verify_bearer(authorization_header):
            return 401, {"ok": False, "error": "unauthorized"}
        try:
            req = self.parse_request(raw_body)
        except OverflowError as exc:
            return 413, {"ok": False, "error": str(exc)}
        except ValueError as exc:
            return 400, {"ok": False, "error": str(exc)}

        started = time.monotonic()
        sess_lock = self._get_session_lock(req.session_id)
        with sess_lock:
            try:
                reply = str(self._turn_fn(req) or "").strip() or "(空回复)"
            except Exception as exc:
                safe_err = str(exc).replace(self._auth_token, "<REDACTED>")[:240]
                return 500, {"ok": False, "error": f"turn_failed: {safe_err}"}
        elapsed_ms = int((time.monotonic() - started) * 1000)
        return 200, {
            "ok": True,
            "channel": req.channel,
            "session_id": req.session_id,
            "reply": reply,
            "elapsed_ms": elapsed_ms,
        }


class ChannelBridgeServer:
    """Lightweight stdlib ThreadingHTTPServer exposing ``POST /api/v1/channel/turn``."""

    def __init__(
        self,
        handler: WeixinChannelBridgeHandler,
        *,
        host: str = "127.0.0.1",
        port: int = 0,
        tls_cert: str | None = None,
        tls_key: str | None = None,
    ):
        self.bridge = handler
        outer = self

        class _RequestHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, fmt: str, *args) -> None:  # noqa: D401
                return

            def _write_json(self, code: int, obj: dict) -> None:
                raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self) -> None:  # noqa: N802
                if self.path == "/healthz":
                    self._write_json(200, {"ok": True, "service": "wagtail-channel-bridge"})
                    return
                self._write_json(404, {"ok": False, "error": "not_found"})

            def do_POST(self) -> None:  # noqa: N802
                if self.path != "/api/v1/channel/turn":
                    self._write_json(404, {"ok": False, "error": "not_found"})
                    return
                try:
                    length = int(self.headers.get("Content-Length") or 0)
                except ValueError:
                    self._write_json(400, {"ok": False, "error": "invalid Content-Length"})
                    return
                if length < 0 or length > outer.bridge.max_body_bytes:
                    self._write_json(413, {"ok": False, "error": "payload too large"})
                    return
                body = self.rfile.read(length) if length > 0 else b""
                code, resp = outer.bridge.handle_http_turn(self.headers.get("Authorization"), body)
                self._write_json(code, resp)

        self._httpd = http.server.ThreadingHTTPServer((host, int(port)), _RequestHandler)
        self.scheme = "http"
        if tls_cert and tls_key:
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ctx.minimum_version = ssl.TLSVersion.TLSv1_2
            ctx.load_cert_chain(certfile=tls_cert, keyfile=tls_key)
            self._httpd.socket = ctx.wrap_socket(self._httpd.socket, server_side=True)
            self.scheme = "https"
        self.host, self.port = self._httpd.server_address[:2]
        self.base_url = f"{self.scheme}://{self.host}:{self.port}"
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)
        self._thread.start()

    def close(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()
        if self._thread is not None:
            self._thread.join(timeout=3.0)

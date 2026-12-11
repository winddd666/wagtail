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
        extra_get_handlers: dict[str, Callable[[str | None], tuple[int, dict]]] | None = None,
        extra_post_handlers: dict[str, Callable[[str | None, bytes], tuple[int, dict]]] | None = None,
    ):
        self.bridge = handler
        self._extra_get = dict(extra_get_handlers or {})
        self._extra_post = dict(extra_post_handlers or {})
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
                extra = outer._extra_get.get(self.path.split("?", 1)[0])
                if extra is not None:
                    code, resp = extra(self.headers.get("Authorization"))
                    self._write_json(code, resp)
                    return
                self._write_json(404, {"ok": False, "error": "not_found"})

            def do_POST(self) -> None:  # noqa: N802
                clean_path = self.path.split("?", 1)[0]
                if clean_path != "/api/v1/channel/turn" and clean_path not in outer._extra_post:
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
                if clean_path == "/api/v1/channel/turn":
                    code, resp = outer.bridge.handle_http_turn(self.headers.get("Authorization"), body)
                else:
                    code, resp = outer._extra_post[clean_path](self.headers.get("Authorization"), body)
                self._write_json(code, resp)

        ssl_ctx: ssl.SSLContext | None = None
        self.scheme = "http"
        if tls_cert and tls_key:
            ssl_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ssl_ctx.minimum_version = ssl.TLSVersion.TLSv1_2
            ssl_ctx.load_cert_chain(certfile=tls_cert, keyfile=tls_key)
            self.scheme = "https"

        class _ChannelHTTPServer(http.server.ThreadingHTTPServer):
            daemon_threads = True

            def __init__(self, server_address, RequestHandlerClass):
                super().__init__(server_address, RequestHandlerClass)
                self._ssl_ctx = ssl_ctx
                self._handshake_timeout_s = 10.0

            def process_request_thread(self, request, client_address) -> None:
                if self._ssl_ctx is not None:
                    try:
                        request.settimeout(self._handshake_timeout_s)
                        request = self._ssl_ctx.wrap_socket(request, server_side=True)
                        request.settimeout(None)
                    except (ssl.SSLError, TimeoutError, OSError):
                        self.shutdown_request(request)
                        return
                super().process_request_thread(request, client_address)

        self._httpd = _ChannelHTTPServer((host, int(port)), _RequestHandler)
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


_APPROVE_WORDS = frozenset({"ok", "y", "yes", "批准", "同意", "确认"})
_CANCEL_WORDS = frozenset({"no", "n", "cancel", "取消", "拒绝"})


def parse_bridge_listen(listen_addr: str, *, has_tls: bool) -> tuple[str, int]:
    """Parse ``host:port`` for ``ChannelBridgeServer`` and forbid plaintext non-loopback binds."""
    raw = (listen_addr or "").strip()
    if ":" not in raw:
        raise ValueError(f"invalid --channel-bridge-listen (expected host:port): {listen_addr!r}")
    host, port_s = raw.rsplit(":", 1)
    host = host.strip().strip("[]")
    port = int(port_s.strip())
    if not host or port < 1 or port > 65535:
        raise ValueError(f"invalid --channel-bridge-listen host/port: {listen_addr!r}")
    if not has_tls and host not in ("127.0.0.1", "localhost", "::1"):
        raise ValueError("ChannelBridgeServer refuses non-loopback bind without --channel-bridge-tls-cert and --channel-bridge-tls-key")
    return host, port


def make_brain_turn_handler(brain) -> Callable[[ChannelTurnRequest], str]:
    """Adapt a resident ``WagtailBrain`` instance to ``WeixinChannelBridgeHandler``."""

    def _handle(req: ChannelTurnRequest) -> str:
        clean = (req.text or "").strip()
        lower = clean.lower()

        if lower == "/new":
            if hasattr(brain, "sessions") and hasattr(brain.sessions, "reset"):
                brain.sessions.reset(req.session_id)
            return "已清空当前渠道短对话上下文（长期记忆与 Logical Session 不受影响）。"

        # Check pending HITL approval resolution via plain-text reply ("ok" / "批准" / "取消")
        if hasattr(brain, "sessions") and hasattr(brain, "resolve_approval"):
            try:
                state = brain.sessions.load(req.session_id)
                has_pending = bool(isinstance(state, dict) and state.get("pending_approval"))
            except Exception:
                has_pending = False
            if has_pending and lower in _APPROVE_WORDS:
                res = brain.resolve_approval(req.session_id, True)
                return str(getattr(res, "text", res) or "(已批准执行)")
            if has_pending and lower in _CANCEL_WORDS:
                res = brain.resolve_approval(req.session_id, False)
                return str(getattr(res, "text", res) or "(已取消待审批操作)")

        eff_text = clean
        if req.attachments:
            att_lines = [
                f"- {a.get('name', 'file')} ({a.get('size', 0)}B, sha256={str(a.get('sha256', ''))[:12]}, edge_path={a.get('path', '')})"
                for a in req.attachments
            ]
            att_block = "[渠道附件已解密落盘于边缘节点]\n" + "\n".join(att_lines)
            eff_text = f"{eff_text}\n\n{att_block}".strip() if eff_text else att_block

        reply = brain.turn(req.session_id, eff_text)
        reply_text = str(getattr(reply, "text", reply) or "").strip() or "(空回复)"
        if getattr(reply, "pending_approval", None):
            reply_text += "\n\n（回复 ok 批准执行，或回复 取消 放弃）"
        return reply_text

    return _handle

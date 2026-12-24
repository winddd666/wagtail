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
import inspect
import json
import os
import pathlib
import re
import ssl
import threading
import time
import uuid
from typing import Callable

try:
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None  # type: ignore[assignment]


MAX_CHANNEL_TURN_BODY_BYTES = 6 * 1024 * 1024
MAX_IMAGE_ATTACHMENTS = 4
_RELAY_ID_RE = re.compile(r"[0-9]{16}-[0-9a-f]{8}")
MAX_IMAGE_DATA_URI_CHARS = 3_000_000
ALLOWED_CHANNELS = frozenset({"weixin", "telegram", "qq"})
_IMAGE_DATA_URI_RE = re.compile(r"^data:image/(?:png|jpeg|jpg|gif|webp);base64,[A-Za-z0-9+/=\s]+$")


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
        image_count = 0
        for item in raw_att:
            if not isinstance(item, dict):
                raise ValueError("each attachment must be a JSON object")
            entry = {
                "name": str(item.get("name") or "")[:160],
                "path": str(item.get("path") or "")[:512],
                "size": int(item.get("size") or 0),
                "sha256": str(item.get("sha256") or "")[:64],
                "media_kind": str(item.get("media_kind") or "file")[:16],
                "mime_type": str(item.get("mime_type") or "")[:64],
            }
            raw_uri = str(item.get("image_data_uri") or "").strip()
            if raw_uri:
                if image_count >= MAX_IMAGE_ATTACHMENTS:
                    raise ValueError(f"at most {MAX_IMAGE_ATTACHMENTS} image attachments are allowed per turn")
                if len(raw_uri) > MAX_IMAGE_DATA_URI_CHARS or not _IMAGE_DATA_URI_RE.match(raw_uri):
                    raise ValueError("invalid or oversized image_data_uri")
                entry["image_data_uri"] = raw_uri
                image_count += 1
            clean_att.append(entry)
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


class WeixinOutboxRelay:
    """Thread-safe & cross-process notification queue polled by edge WeChat daemons over HTTPS.

    When ``queue_dir`` is provided, items are persisted as atomic ``0o600`` JSON files under
    ``queue_dir`` with ``fcntl.flock`` coordination so separate processes (e.g. ``wagtail-tg-bot``
    enqueuing autonomous notifications and ``wagtail-core`` serving ``/api/v1/channel/outbox/pull``)
    share the exact same durable queue.
    """

    def __init__(
        self,
        auth_token: str,
        *,
        queue_dir: str | pathlib.Path | None = None,
        max_items: int = 100,
    ):
        clean_tok = (auth_token or "").strip()
        if not clean_tok:
            raise ValueError("WeixinOutboxRelay requires a non-empty auth_token")
        self._auth_token = clean_tok
        self._max_items = max(10, int(max_items))
        self._queue_dir = pathlib.Path(queue_dir) if queue_dir is not None else None
        self._lock = threading.Lock()
        self._items: list[dict] = []

    def verify_bearer(self, authorization_header: str | None) -> bool:
        raw = (authorization_header or "").strip()
        if not raw.lower().startswith("bearer "):
            return False
        presented = raw[7:].strip()
        return bool(presented) and hmac.compare_digest(presented, self._auth_token)

    def _with_dir_lock(self, fn: Callable[[pathlib.Path], object]):
        assert self._queue_dir is not None
        self._queue_dir.mkdir(parents=True, exist_ok=True)
        try:
            os.chmod(self._queue_dir, 0o700)
        except OSError:
            pass
        lock_fd: int | None = None
        with self._lock:
            try:
                if fcntl is not None:
                    lock_path = self._queue_dir / ".relay.lock"
                    lock_fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o600)
                    fcntl.flock(lock_fd, fcntl.LOCK_EX)
                return fn(self._queue_dir)
            finally:
                if lock_fd is not None:
                    try:
                        if fcntl is not None:
                            fcntl.flock(lock_fd, fcntl.LOCK_UN)
                    except OSError:
                        pass
                    try:
                        os.close(lock_fd)
                    except OSError:
                        pass

    def enqueue(
        self,
        text: str,
        *,
        to: str | None = None,
        priority: str = "normal",
        file_path: str | None = None,
        image_path: str | None = None,
    ) -> dict:
        clean_text = str(text or "").strip()
        if not clean_text and not file_path and not image_path:
            raise ValueError("outbox notification requires text, file_path, or image_path")
        now = time.time()
        item: dict = {
            "text": clean_text,
            "priority": str(priority or "normal")[:16],
            "created_at": now,
        }
        if to:
            item["to"] = str(to).strip()[:128]
        if file_path:
            item["file_path"] = str(file_path).strip()[:512]
        if image_path:
            item["image_path"] = str(image_path).strip()[:512]

        if self._queue_dir is not None:
            def _write(qdir: pathlib.Path) -> dict:
                existing = sorted(p for p in qdir.iterdir() if p.is_file() and p.suffix == ".json" and not p.name.startswith("."))
                while len(existing) >= self._max_items:
                    oldest = existing.pop(0)
                    oldest.unlink(missing_ok=True)
                fname = f"{int(now * 1000):016d}-{uuid.uuid4().hex[:8]}.json"
                dest = qdir / fname
                tmp = qdir / f".{fname}.tmp"
                fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
                with os.fdopen(fd, "w", encoding="utf-8") as fh:
                    json.dump(item, fh, ensure_ascii=False)
                os.replace(tmp, dest)
                return item

            return self._with_dir_lock(_write)

        with self._lock:
            if len(self._items) >= self._max_items:
                self._items.pop(0)
            self._items.append({**item, "relay_id": f"{int(now * 1000):016d}-{uuid.uuid4().hex[:8]}"})
        return item

    def pull(self, *, limit: int = 10) -> list[dict]:
        cap = max(1, min(50, int(limit)))
        if self._queue_dir is not None:
            def _read(qdir: pathlib.Path) -> list[dict]:
                files = sorted(p for p in qdir.iterdir() if p.is_file() and p.suffix == ".json" and not p.name.startswith("."))
                pulled: list[dict] = []
                for p in files[:cap]:
                    try:
                        obj = json.loads(p.read_text(encoding="utf-8"))
                        if isinstance(obj, dict):
                            pulled.append(obj)
                    except (OSError, json.JSONDecodeError):
                        pass
                    finally:
                        p.unlink(missing_ok=True)
                return pulled

            return self._with_dir_lock(_read)

        with self._lock:
            pulled = self._items[:cap]
            self._items = self._items[cap:]
        return [{key: value for key, value in item.items() if key != "relay_id"} for item in pulled]

    def handoff(self, ack_ids: list[str], *, limit: int = 10) -> tuple[list[dict], int]:
        """Confirm staged IDs then peek without consuming new items.

        The normal single-owner edge may retry after losing a response.
        An already absent ID is therefore also acknowledged.
        """
        cap = max(1, min(50, int(limit)))
        acked = set(ack_ids)
        if self._queue_dir is not None:
            def _peek(qdir: pathlib.Path) -> tuple[list[dict], int]:
                files = sorted(p for p in qdir.iterdir()
                               if p.is_file() and p.suffix == ".json"
                               and _RELAY_ID_RE.fullmatch(p.stem))
                remaining = []
                for p in files:
                    if p.stem in acked:
                        p.unlink(missing_ok=True)
                    else:
                        remaining.append(p)
                items = []
                for p in remaining:
                    if len(items) >= cap:
                        break
                    try:
                        obj = json.loads(p.read_text(encoding="utf-8"))
                    except (OSError, json.JSONDecodeError):
                        continue
                    if isinstance(obj, dict):
                        items.append({**obj, "relay_id": p.stem})
                return items, len(remaining)
            return self._with_dir_lock(_peek)

        with self._lock:
            self._items = [item for item in self._items if item["relay_id"] not in acked]
            return [dict(item) for item in self._items[:cap]], len(self._items)

    def pending_count(self) -> int:
        if self._queue_dir is not None:
            if not self._queue_dir.is_dir():
                return 0
            return sum(
                1 for p in self._queue_dir.iterdir() if p.is_file() and p.suffix == ".json" and not p.name.startswith(".")
            )
        with self._lock:
            return len(self._items)

    def handle_http_pull(self, authorization_header: str | None, raw_body: bytes) -> tuple[int, dict]:
        if not self.verify_bearer(authorization_header):
            return 401, {"ok": False, "error": "unauthorized"}
        limit = 10
        parsed = {}
        if raw_body:
            try:
                parsed = json.loads(raw_body.decode("utf-8"))
                if isinstance(parsed, dict) and parsed.get("limit") is not None:
                    limit = int(parsed["limit"])
            except (UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError):
                return 400, {"ok": False, "error": "invalid pull request body"}
        if isinstance(parsed, dict) and parsed.get("handoff_version") == 1:
            ids = parsed.get("ack_ids", [])
            if not isinstance(ids, list) or len(ids) > 100 or any(
                not isinstance(i, str) or not _RELAY_ID_RE.fullmatch(i) for i in ids
            ):
                return 400, {"ok": False, "error": "invalid handoff acknowledgement"}
            items, remaining = self.handoff(ids, limit=limit)
            return 200, {"ok": True, "handoff_version": 1, "acked_ids": list(dict.fromkeys(ids)),
                         "items": items, "remaining": remaining}
        items = self.pull(limit=limit)
        return 200, {"ok": True, "items": items, "remaining": self.pending_count()}


def _format_weixin_sessions_cmd(brain) -> str:
    store = getattr(brain, "core", None) or getattr(brain, "core_store", None)
    if store is None:
        return "当前未启用 Logical Session 状态库。"
    active = store.list_sessions(status="active", limit=12)
    paused = store.list_sessions(status="paused", limit=6)
    lines = ["【Logical Sessions】"]
    if not active and not paused:
        return "当前没有活跃或暂停的 Logical Session。"
    for s in active:
        proj = f"[{s['project_slug']}] " if s.get("project_slug") else ""
        phase = f" — {s['current_phase']}" if s.get("current_phase") else ""
        lines.append(f"• {s['session_id']} {proj}{s['title']}{phase}")
    if paused:
        lines.append("\n[已暂停]")
        for s in paused:
            proj = f"[{s['project_slug']}] " if s.get("project_slug") else ""
            lines.append(f"• {s['session_id']} {proj}{s['title']}")
    return "\n".join(lines)


def _format_weixin_tasks_cmd(brain) -> str:
    store = getattr(brain, "core", None) or getattr(brain, "core_store", None)
    if store is None or not hasattr(store, "list_autonomous_tasks"):
        return "当前未启用自主任务引擎。"
    tasks = store.list_autonomous_tasks(limit=15)
    active = [t for t in tasks if t.get("status") in ("active", "paused")]
    if not active:
        return "当前没有活跃或暂停的自主任务。"
    lines = ["【自主任务列表】"]
    for t in active:
        lines.append(f"• {t['task_id']} [{t['kind']}/{t['status']}] {t['title']}")
    return "\n".join(lines)


def _format_weixin_brief_cmd(brain) -> str:
    lines = ["【Wagtail 实时简报】"]
    hub = getattr(brain, "hub", None)
    if hub is not None and hasattr(hub, "list_workers"):
        try:
            workers = hub.list_workers() or []
            online = [w["worker_id"] for w in workers if isinstance(w, dict) and w.get("online")]
            lines.append(f"集群节点: {len(online)}/{len(workers)} 在线 ({', '.join(online) or '无'})")
        except Exception:
            lines.append("集群节点: 查询暂不可用")
    store = getattr(brain, "core", None) or getattr(brain, "core_store", None)
    if store is not None:
        active_s = store.list_sessions(status="active", limit=6)
        lines.append(f"活跃会话: {len(active_s)} 个")
        for s in active_s[:5]:
            proj = f"[{s['project_slug']}] " if s.get("project_slug") else ""
            lines.append(f"  - {proj}{s['title']} ({s.get('current_phase') or '-'})")
        if hasattr(store, "list_autonomous_tasks"):
            active_t = [t for t in store.list_autonomous_tasks(limit=20) if t.get("status") == "active"]
            lines.append(f"运行中自主任务: {len(active_t)} 个")
    return "\n".join(lines)


def make_brain_turn_handler(brain) -> Callable[[ChannelTurnRequest], str]:
    """Adapt a resident ``WagtailBrain`` instance to ``WeixinChannelBridgeHandler``."""

    def _handle(req: ChannelTurnRequest) -> str:
        clean = (req.text or "").strip()
        lower = clean.lower()
        cmd = lower.split(" ", 1)[0] if lower else ""

        if cmd == "/new":
            if hasattr(brain, "sessions") and hasattr(brain.sessions, "reset"):
                brain.sessions.reset(req.session_id)
            return "已清空当前渠道短对话上下文（长期记忆与 Logical Session 不受影响）。"
        if cmd == "/sessions":
            return _format_weixin_sessions_cmd(brain)
        if cmd == "/tasks":
            return _format_weixin_tasks_cmd(brain)
        if cmd == "/brief":
            return _format_weixin_brief_cmd(brain)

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
        image_urls: list[str] = []
        non_image_atts: list[dict] = []
        for a in req.attachments:
            uri = str(a.get("image_data_uri") or "").strip()
            if uri:
                image_urls.append(uri)
            else:
                non_image_atts.append(a)

        if non_image_atts:
            att_lines = [
                f"- {a.get('name', 'file')} ({a.get('size', 0)}B, sha256={str(a.get('sha256', ''))[:12]}, edge_path={a.get('path', '')})"
                for a in non_image_atts
            ]
            att_block = "[渠道附件已解密落盘于边缘节点]\n" + "\n".join(att_lines)
            eff_text = f"{eff_text}\n\n{att_block}".strip() if eff_text else att_block
        if image_urls and not eff_text:
            eff_text = f"[用户发送了 {len(image_urls)} 张图片，请结合图片内容直接回复]"

        turn_kwargs: dict = {}
        if image_urls:
            try:
                sig = inspect.signature(brain.turn)
                if "image_urls" in sig.parameters or any(
                    p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
                ):
                    turn_kwargs["image_urls"] = image_urls
            except (TypeError, ValueError):
                pass

        reply = brain.turn(req.session_id, eff_text, **turn_kwargs)
        reply_text = str(getattr(reply, "text", reply) or "").strip() or "(空回复)"
        if getattr(reply, "pending_approval", None):
            reply_text += "\n\n（回复 ok 批准执行，或回复 取消 放弃）"
        return reply_text

    return _handle

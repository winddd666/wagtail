"""Pure-stdlib WeChat ClawBot (iLink) edge daemon.

Runs on an edge host (e.g., mainland residential/campus host) and bridges
allowlisted WeChat conversations + encrypted file attachments to a central
WagtailBrain over authenticated HTTPS (`RemoteBrainHTTPBackend`), while keeping:
1. Single-owner `fcntl.flock` process lock;
2. Per-sender bounded FIFO turn serialization (no concurrent turn races);
3. Zero-latency local edge commands (`/ping`, `/status`, `/help`);
4. Background `outbox/` drainer respecting daily `push_budget` and `context_token` TTL;
5. Clean `EXIT_TOKEN_EXPIRED = 14` exit (paired with `RestartPreventExitStatus=14`)
   so expired tokens never tight-loop hammer iLink.
"""

from __future__ import annotations

import argparse
import base64
from collections import deque
import os
import pathlib
import signal
import sys
import threading
import time
from typing import Callable, Protocol

from wagtail.web_tools import transcribe_audio_file
from wagtail.weixin_transport import (
    DEFAULT_CONTEXT_TTL_S,
    DEFAULT_MAX_FILE_BYTES,
    DEFAULT_MAX_MSG_CHARS,
    DEFAULT_PUSH_BUDGET,
    ILinkClient,
    RemoteBrainHTTPBackend,
    TokenExpired,
    WeixinInboundMsg,
    WeixinStateStore,
    WeixinTransport,
    _atomic_write_json,
)


EXIT_OK = 0
EXIT_TOKEN_EXPIRED = 14
DEFAULT_MAX_QUEUED_PER_SENDER = 4
MAX_INLINE_IMAGE_BYTES = 2 * 1024 * 1024
# Keep cumulative raw bytes <= 4 MiB (~5.34 MiB base64) so JSON turn bodies stay safely under the 6 MiB bridge cap
MAX_TOTAL_INLINE_IMAGE_BYTES = 4 * 1024 * 1024
MAX_INLINE_IMAGES_PER_TURN = 4


class WeixinTurnBackend(Protocol):
    """Pluggable turn handler called by ``WeixinDaemon`` for allowlisted messages."""

    def handle_inbound(
        self,
        msg: WeixinInboundMsg,
        *,
        attachments: list[dict] | None = None,
    ) -> str: ...


class EchoDebugBackend:
    """Safe offline/smoke-test backend echoing inbound text & attachment names."""

    def handle_inbound(
        self,
        msg: WeixinInboundMsg,
        *,
        attachments: list[dict] | None = None,
    ) -> str:
        parts = [f"[Weixin Echo] {msg.text or '(无正文)'}"]
        if attachments:
            names = ", ".join(f"{a.get('name', 'file')} ({a.get('size', 0)}B)" for a in attachments)
            parts.append(f"附件已解密落盘: {names}")
        return "\n".join(parts)


class WeixinDaemon:
    """Long-running single-owner WeChat ClawBot daemon."""

    def __init__(
        self,
        transport: WeixinTransport,
        backend: WeixinTurnBackend,
        *,
        backend_mode: str = "remote_brain",
        poll_timeout_s: float = 40.0,
        error_backoff_s: float = 3.0,
        outbox_interval_s: float = 5.0,
        max_queued_per_sender: int = DEFAULT_MAX_QUEUED_PER_SENDER,
        log_fn: Callable[[str], None] | None = None,
        asr_fn: Callable[[pathlib.Path], str | None] | None = None,
    ):
        self.transport = transport
        self.backend = backend
        self.backend_mode = backend_mode
        self.poll_timeout_s = float(poll_timeout_s)
        self.error_backoff_s = max(0.05, float(error_backoff_s))
        self.outbox_interval_s = max(0.05, float(outbox_interval_s))
        self.max_queued_per_sender = max(1, int(max_queued_per_sender))
        self._log = log_fn or (lambda line: print(f"[weixin_daemon] {line}", file=sys.stderr, flush=True))
        self._asr_fn = asr_fn or transcribe_audio_file

        self.stop_event = threading.Event()
        self._stats_lock = threading.Lock()
        self._health_lock = threading.Lock()
        self._health_status = "running"
        self._started_at = time.time()
        self._last_poll_ok_at: float | None = None
        self._last_inbound_at: float | None = None
        self._last_error: str = ""
        self._turns_handled: int = 0
        self._outbox_delivered: int = 0
        self._token_expired: bool = False

        # Per-sender FIFO queues + active worker threads
        self._sender_lock = threading.Lock()
        self._sender_queues: dict[str, deque[WeixinInboundMsg]] = {}
        self._sender_threads: dict[str, threading.Thread] = {}
        self._idle_cond = threading.Condition(self._sender_lock)

    def _health_snapshot(self, status: str = "running") -> dict:
        outbox_dir = self.transport.state.dir / "outbox"
        outbox_pending = (
            sum(1 for p in outbox_dir.iterdir() if p.is_file() and not p.name.startswith("."))
            if outbox_dir.is_dir()
            else 0
        )
        inbox_dir = self.transport.media.inbox_dir
        inbox_count = (
            sum(1 for p in inbox_dir.iterdir() if p.is_file() and not p.name.startswith("."))
            if inbox_dir.is_dir()
            else 0
        )
        with self._stats_lock:
            return {
                "pid": os.getpid(),
                "status": status,
                "backend_mode": self.backend_mode,
                "started_at": self._started_at,
                "updated_at": time.time(),
                "uptime_s": int(max(0.0, time.time() - self._started_at)),
                "last_poll_ok_at": self._last_poll_ok_at,
                "last_inbound_at": self._last_inbound_at,
                "last_error": self._last_error,
                "turns_handled": self._turns_handled,
                "outbox_delivered": self._outbox_delivered,
                "outbox_pending": outbox_pending,
                "inbox_files": inbox_count,
                "push_today": self.transport.state.push_count_today(),
                "push_budget": self.transport.push_budget,
                "allow_count": len(self.transport.allow_from),
            }

    def _write_health(self, status: str = "running") -> None:
        # Poll, reply and outbox workers can publish concurrently. Serialize
        # snapshot and replacement so in-flight work cannot undo terminal health.
        with self._health_lock:
            if status == "token_expired" or self._health_status == "running":
                self._health_status = status
            try:
                _atomic_write_json(
                    self.transport.state.dir / "health.json",
                    self._health_snapshot(self._health_status),
                    mode=0o600,
                )
            except OSError:
                pass

    def _mark_token_expired(self, reason: str) -> None:
        should_write = False
        with self._stats_lock:
            self._last_error = reason
            if not self._token_expired:
                self._token_expired = True
                should_write = True
        if should_write:
            try:
                _atomic_write_json(
                    self.transport.state.dir / "token_expired.json",
                    {
                        "expired_at": time.time(),
                        "message": reason,
                        "relogin_hint": "python3 -m wagtail.weixin_transport --login ...",
                    },
                    mode=0o600,
                )
            except OSError:
                pass
            self._write_health("token_expired")
            self._log("iLink bot_token expired (errcode=-14); exiting cleanly with code 14")
        self.stop_event.set()

    def _handle_local_command(self, msg: WeixinInboundMsg) -> str | None:
        cmd = (msg.text or "").strip().split(" ", 1)[0].lower()
        if cmd == "/ping":
            snap = self._health_snapshot("running")
            return (
                f"pong · Weixin Edge 在线\n"
                f"模式: {snap['backend_mode']} | 运行: {snap['uptime_s']}s\n"
                f"今日主动推送: {snap['push_today']}/{snap['push_budget']}"
            )
        if cmd == "/status":
            snap = self._health_snapshot("running")
            cur, _ = self.transport.state.get_cursor()
            has_ctx = bool(
                self.transport.state.get_context(msg.sender_id, max_age_s=self.transport.context_ttl_s)
            )
            lines = [
                "【Weixin Edge 状态】",
                f"后端模式: {snap['backend_mode']}",
                f"运行时长: {snap['uptime_s']}s | 已处理轮次: {snap['turns_handled']}",
                f"游标就绪: {'是' if cur else '否'} | 会话令牌有效: {'是' if has_ctx else '否'}",
                f"主动推送: 今日 {snap['push_today']}/{snap['push_budget']} | 待发队列 {snap['outbox_pending']} 条",
                f"收件箱文件: {snap['inbox_files']} 个",
            ]
            if snap["last_error"]:
                lines.append(f"最近告警: {snap['last_error'][:140]}")
            return "\n".join(lines)
        if cmd == "/help":
            return (
                "【Wagtail 微信入口指令】\n"
                "/ping — 检查边缘链路连通性与今日推送配额\n"
                "/status — 查看守护进程状态、队列与收件箱概况\n"
                "/brief — 查看集群节点、活跃会话与自主任务实时简报\n"
                "/sessions — 列出当前活跃与暂停的 Logical Sessions\n"
                "/tasks — 列出当前后台自主任务\n"
                "/new — 清空当前渠道短对话上下文\n"
                "/help — 显示本帮助\n"
                "支持直接发送文字、图片（原生多模态视觉理解）或文件附件，均自动转发至中央 WagtailBrain。"
            )
        return None

    def _download_attachments(self, msg: WeixinInboundMsg) -> tuple[list[dict], list[str]]:
        downloaded: list[dict] = []
        errors: list[str] = []
        inline_images = 0
        inline_bytes = 0
        for item in msg.media_items:
            fname = str(item.get("file_name") or ("image" if item.get("media_kind") == "image" else "file.bin"))
            try:
                rec = self.transport.media.download(item)
                att: dict = {
                    "name": rec.name,
                    "path": str(rec.path),
                    "size": rec.size,
                    "sha256": rec.sha256,
                    "media_kind": rec.media_kind,
                    "mime_type": rec.mime_type,
                }
                if (
                    rec.mime_type in ("image/png", "image/jpeg", "image/gif", "image/webp")
                    and rec.size <= MAX_INLINE_IMAGE_BYTES
                    and inline_images < MAX_INLINE_IMAGES_PER_TURN
                    and inline_bytes + rec.size <= MAX_TOTAL_INLINE_IMAGE_BYTES
                ):
                    b64 = base64.b64encode(rec.path.read_bytes()).decode("ascii")
                    att["image_data_uri"] = f"data:{rec.mime_type};base64,{b64}"
                    inline_images += 1
                    inline_bytes += rec.size
                elif rec.media_kind == "voice":
                    inline_text = str(item.get("text") or "").strip()
                    if inline_text:
                        att["transcript"] = inline_text
                    else:
                        try:
                            tr = self._asr_fn(rec.path)
                            if tr:
                                att["transcript"] = str(tr).strip()
                        except Exception as exc:
                            errors.append(f"voice_asr: {exc}")
                downloaded.append(att)
            except Exception as exc:
                errors.append(f"{fname}: {exc}")
        return downloaded, errors

    def _process_single_turn(self, msg: WeixinInboundMsg) -> None:
        attachments, att_errors = self._download_attachments(msg)
        eff_text = (msg.text or "").strip()
        transcripts = [str(a.get("transcript") or "").strip() for a in attachments if a.get("transcript")]
        if transcripts:
            tr_block = "[语音转写] " + " ".join(transcripts)
            eff_text = f"{eff_text}\n{tr_block}".strip() if eff_text else tr_block
        if not eff_text and attachments:
            img_count = sum(1 for a in attachments if a.get("image_data_uri"))
            if img_count == len(attachments):
                eff_text = f"[用户发送了 {img_count} 张图片，请结合图片内容直接回复]"
            else:
                names = ", ".join(a["name"] for a in attachments)
                eff_text = f"[用户发送了 {len(attachments)} 个附件: {names}]"
        if att_errors:
            err_note = "[附件下载失败: " + "; ".join(att_errors) + "]"
            eff_text = f"{eff_text}\n{err_note}".strip()

        if not eff_text and not attachments:
            return

        effective_msg = WeixinInboundMsg(
            sender_id=msg.sender_id,
            text=eff_text,
            context_token=msg.context_token,
            raw=msg.raw,
            media_items=msg.media_items,
        )
        try:
            reply_text = self.backend.handle_inbound(effective_msg, attachments=attachments or None)
        except Exception as exc:
            err_str = str(exc)[:200]
            with self._stats_lock:
                self._last_error = f"backend_error: {err_str}"
            self._log(f"backend error for {msg.sender_id}: {err_str}")
            reply_text = f"中央大脑暂时不可用，请稍后重试。\n({err_str})"

        try:
            self.transport.reply(msg, reply_text)
        except TokenExpired:
            self.stop_event.set()
            raise
        except Exception as exc:
            with self._stats_lock:
                self._last_error = f"reply_error: {str(exc)[:180]}"
            self._log(f"reply error for {msg.sender_id}: {exc}")
            return

        with self._stats_lock:
            self._turns_handled += 1
        self._write_health("running")

    def _sender_worker(self, sender_id: str) -> None:
        while True:
            with self._sender_lock:
                q = self._sender_queues.get(sender_id)
                if not q:
                    self._sender_queues.pop(sender_id, None)
                    self._sender_threads.pop(sender_id, None)
                    self._idle_cond.notify_all()
                    return
                msg = q.popleft()
            try:
                self._process_single_turn(msg)
            except TokenExpired as exc:
                self._mark_token_expired(f"token_expired_during_reply: {exc}")
            except Exception as exc:
                self._log(f"unexpected turn error: {exc}")

    def dispatch_inbound(self, msg: WeixinInboundMsg) -> None:
        """Route one allowlisted inbound message (local fast-path or per-sender FIFO queue)."""
        with self._stats_lock:
            self._last_inbound_at = time.time()

        # Local edge commands execute immediately without waiting behind slow Brain turns
        local_reply = self._handle_local_command(msg)
        if local_reply is not None:
            try:
                self.transport.reply(msg, local_reply, format_markdown=False)
                with self._stats_lock:
                    self._turns_handled += 1
            except Exception as exc:
                self._log(f"local command reply error: {exc}")
            return

        with self._sender_lock:
            q = self._sender_queues.setdefault(msg.sender_id, deque())
            if len(q) >= self.max_queued_per_sender:
                try:
                    self.transport.reply(
                        msg,
                        "当前上一条任务仍在处理中，待处理队列已满，请稍后再发。",
                        format_markdown=False,
                    )
                except Exception:
                    pass
                return
            q.append(msg)
            t = self._sender_threads.get(msg.sender_id)
            if t is None or not t.is_alive():
                t = threading.Thread(
                    target=self._sender_worker,
                    args=(msg.sender_id,),
                    daemon=True,
                    name=f"wx-turn-{msg.sender_id[:8]}",
                )
                self._sender_threads[msg.sender_id] = t
                t.start()

    def wait_idle(self, timeout: float = 10.0) -> bool:
        """Wait until all queued per-sender turn workers have finished."""
        deadline = time.monotonic() + max(0.1, float(timeout))
        with self._sender_lock:
            while self._sender_threads or any(self._sender_queues.values()):
                rem = deadline - time.monotonic()
                if rem <= 0:
                    return False
                self._idle_cond.wait(timeout=rem)
            return True

    def _pull_central_outbox(self) -> int:
        pull_fn = getattr(self.backend, "pull_outbox", None)
        if not callable(pull_fn):
            return 0
        items = pull_fn(limit=10)
        enqueued = 0
        for item in items:
            if not isinstance(item, dict):
                continue
            text = str(item.get("text") or "").strip()
            to_uid = str(item.get("to") or "").strip()
            file_path = str(item.get("file_path") or "").strip()
            image_path = str(item.get("image_path") or "").strip()
            if text or file_path or image_path:
                self.transport.state.enqueue_outbox(
                    text,
                    to_user_id=to_uid,
                    file_path=file_path,
                    image_path=image_path,
                )
                enqueued += 1
        return enqueued

    def _outbox_loop(self) -> None:
        while not self.stop_event.wait(self.outbox_interval_s):
            try:
                self._pull_central_outbox()
                delivered = self.transport.drain_outbox()
                if delivered > 0:
                    with self._stats_lock:
                        self._outbox_delivered += delivered
                    self._write_health("running")
            except TokenExpired as exc:
                self._mark_token_expired(f"token_expired_during_outbox: {exc}")
                return
            except Exception as exc:
                with self._stats_lock:
                    self._last_error = f"outbox_error: {str(exc)[:180]}"
                self._log(f"outbox drain warning: {exc}")

    def run(self) -> int:
        """Acquire single-owner lock, run poll + outbox loops until stop or token expiry."""
        with self.transport.state.acquire_single_owner_lock():
            self._write_health("running")
            outbox_thread = threading.Thread(
                target=self._outbox_loop,
                daemon=True,
                name="wx-outbox",
            )
            outbox_thread.start()
            exit_code = EXIT_OK
            try:
                while not self.stop_event.is_set():
                    try:
                        msgs = self.transport.poll_once(timeout_s=self.poll_timeout_s)
                        with self._stats_lock:
                            self._last_poll_ok_at = time.time()
                        for msg in msgs:
                            self.dispatch_inbound(msg)
                        if msgs:
                            # Fresh inbound message may have just refreshed context_token
                            delivered = self.transport.drain_outbox()
                            if delivered > 0:
                                with self._stats_lock:
                                    self._outbox_delivered += delivered
                            self._write_health("running")
                    except TokenExpired as exc:
                        self._mark_token_expired(str(exc))
                        break
                    except Exception as exc:
                        with self._stats_lock:
                            self._last_error = f"poll_error: {str(exc)[:180]}"
                        self._write_health("running")
                        self._log(f"poll warning: {exc}")
                        if self.stop_event.wait(self.error_backoff_s):
                            break
            finally:
                self.stop_event.set()
                self.wait_idle(timeout=10.0)
                outbox_thread.join(timeout=2.0)
                if self._token_expired:
                    exit_code = EXIT_TOKEN_EXPIRED
                else:
                    self._write_health("stopped")
            return exit_code


def _read_secret_file(path: str | pathlib.Path) -> str:
    return pathlib.Path(path).read_text(encoding="utf-8").strip()


def build_daemon_from_args(args: argparse.Namespace) -> WeixinDaemon:
    allow_set = {u.strip() for u in (args.allow_from or "").split(",") if u.strip()}
    if not allow_set:
        raise ValueError("--allow-from must specify at least one allowlisted WeChat ID")

    client = ILinkClient.from_token_file(args.token_file)
    state = WeixinStateStore(args.state_dir)
    transport = WeixinTransport(
        client,
        state,
        allow_from=allow_set,
        max_msg_chars=args.max_msg_chars,
        push_budget=args.push_budget,
        context_ttl_s=args.context_ttl_s,
        max_file_bytes=args.max_file_bytes,
        require_allowlist=True,
    )

    if args.dry_run_echo:
        backend: WeixinTurnBackend = EchoDebugBackend()
        backend_mode = "dry_run_echo"
    else:
        if not args.brain_url:
            raise ValueError("--brain-url is required unless --dry-run-echo is set")
        tok = ""
        if args.brain_token_file:
            tok = _read_secret_file(args.brain_token_file)
        elif args.brain_token_env:
            tok = os.environ.get(args.brain_token_env, "").strip()
        if not tok:
            raise ValueError("missing Brain auth token (--brain-token-file or --brain-token-env)")
        backend = RemoteBrainHTTPBackend(
            args.brain_url,
            tok,
            ca_cert=args.ca_cert or None,
            timeout_s=args.brain_timeout_s,
        )
        backend_mode = "remote_brain"

    return WeixinDaemon(
        transport,
        backend,
        backend_mode=backend_mode,
        poll_timeout_s=args.poll_timeout_s,
        outbox_interval_s=args.outbox_interval_s,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Wagtail WeChat ClawBot (iLink) Edge Daemon")
    parser.add_argument("--token-file", required=True, help="Path to .ilink_token.json (0600)")
    parser.add_argument("--state-dir", required=True, help="State directory (cursor.json, context_tokens.json, outbox/)")
    parser.add_argument("--allow-from", required=True, help="Comma-separated allowlisted WeChat owner IDs")
    parser.add_argument("--brain-url", default="", help="Central WagtailBrain HTTPS base URL")
    parser.add_argument("--brain-token-file", default="", help="File containing Bearer token for /api/v1/channel/turn")
    parser.add_argument("--brain-token-env", default="WAGTAIL_CHANNEL_TOKEN", help="Env var holding Bearer token")
    parser.add_argument("--ca-cert", default="", help="Optional custom CA certificate path for --brain-url")
    parser.add_argument("--dry-run-echo", action="store_true", help="Smoke-test mode: echo replies locally without Brain")
    parser.add_argument("--push-budget", type=int, default=DEFAULT_PUSH_BUDGET)
    parser.add_argument("--context-ttl-s", type=float, default=DEFAULT_CONTEXT_TTL_S)
    parser.add_argument("--max-msg-chars", type=int, default=DEFAULT_MAX_MSG_CHARS)
    parser.add_argument("--max-file-bytes", type=int, default=DEFAULT_MAX_FILE_BYTES)
    parser.add_argument("--poll-timeout-s", type=float, default=40.0)
    parser.add_argument("--outbox-interval-s", type=float, default=5.0)
    parser.add_argument("--brain-timeout-s", type=float, default=95.0)
    args = parser.parse_args(argv)

    daemon = build_daemon_from_args(args)

    def _handle_signal(signum, _frame) -> None:
        daemon._log(f"received signal {signum}; shutting down cleanly")
        daemon.stop_event.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)
    return daemon.run()


if __name__ == "__main__":
    raise SystemExit(main())

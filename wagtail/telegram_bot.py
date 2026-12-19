"""Pure-stdlib Telegram Bot frontend for WagtailBrain (long-polling + HITL inline buttons).

Features:
- Strict owner ``allowed_user_ids`` allowlist (drops all non-owner messages/callbacks silently).
- Secret-free logging (never prints bot token in URLs, logs, or error strings).
- Dual-tier routing: daily turns use resident model (e.g. ``qoder-team/qfmodel``),
  ``/think <prompt>`` or ``/smart <prompt>`` escalates that turn to the smart tier.
- Inline keyboard buttons (``✅ 批准`` / ``❌ 拒绝``) when ``WagtailBrain`` stages a
  ``pending_approval`` remote mutation.
- Automatic chunking for replies exceeding Telegram's 4096-character limit.
"""

from __future__ import annotations

import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
import pathlib
import sys
import threading
import time
import uuid

from .autonomous import format_tasks_panel
from .brain import WagtailBrain
from .event_bus import EventBus, event_from_watcher
from .hub_tools import DEFAULT_CLUSTER_DIR, HubClient
from .llm import LLMProfile, resolve_llm_profile
from .protocol import TMUX_INTERRUPT_KEYS, TMUX_TARGET_RE, load_token_file
from .session_sync import format_sync_report, sync_logical_sessions

from .tg_api import DEFAULT_BOT_COMMANDS, TG_API_BASE, TelegramAPI  # noqa: F401
from .tg_format import (
    TG_EXTRA_SYSTEM_PROMPT,
    TG_MAX_TEXT_LEN,  # noqa: F401
    chunk_telegram_text,
    markdown_to_telegram_html,
)


class WagtailTelegramBot:
    """Connects Telegram updates to ``WagtailBrain`` with strict owner allowlist & HITL buttons."""

    def __init__(
        self,
        api: TelegramAPI,
        brain: WagtailBrain,
        *,
        allowed_user_ids: set[int],
        session_prefix: str = "tg",
        enable_watcher: bool = False,
        watcher_tick_s: float = 60.0,
        notify_chat_ids: set[int] | None = None,
        polish_notifications: bool = True,
        calendar_summary_fn=None,
        async_ops: bool = False,
        session_sync_interval_s: float = 900.0,
    ):
        if not allowed_user_ids:
            raise ValueError("allowed_user_ids must contain at least one owner user ID")
        self.api = api
        self.brain = brain
        self.allowed_user_ids = {int(uid) for uid in allowed_user_ids}
        self.notify_chat_ids = {int(cid) for cid in (notify_chat_ids or allowed_user_ids)}
        self.session_prefix = session_prefix
        self.enable_watcher = bool(enable_watcher)
        self.watcher_tick_s = max(10.0, float(watcher_tick_s))
        self.polish_notifications = bool(polish_notifications)
        self._calendar_summary_fn = calendar_summary_fn
        self.async_ops = bool(async_ops)
        self.session_sync_interval_s = max(0.0, float(session_sync_interval_s))
        self._last_session_sync_ts: float = 0.0
        self._session_sync_inflight = False
        self._chat_session_epoch: dict[int, int] = {}
        self._watcher_stop = threading.Event()
        self._ops_executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="wagtail-ops")
        self._ops_lock = threading.Lock()
        self._ops_inflight_ids: set[str] = set()
        self.autonomous_scheduler = self.brain.make_autonomous_scheduler(
            notify_fn=self._deliver_autonomous_notification,
        )
        self.event_bus = EventBus(scheduler=self.autonomous_scheduler)
        from .weixin_channel_api import WeixinOutboxRelay

        self.weixin_outbox_relay = WeixinOutboxRelay(
            "local-enqueue",
            queue_dir=self.brain.state_dir / "weixin_relay_outbox",
        )
        from .web_tools import transcribe_audio_file

        self.asr_fn = transcribe_audio_file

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
        if clean_chan in ("weixin", "both", "all") and self.weixin_outbox_relay is not None and clean_text:
            try:
                self.weixin_outbox_relay.enqueue(f"{prefix}{clean_text}", priority=priority)
            except Exception:
                pass
        if clean_chan not in ("telegram", "both", "all"):
            return
        if pending_approval is not None:
            for cid in sorted(self.notify_chat_ids):
                sid = self._session_id_for_chat(cid)
                st = self.brain.sessions.load(sid)
                st["pending_approval"] = pending_approval
                self.brain.sessions.save(st)
        batch_key = f"auto:{uuid.uuid4().hex[:12]}"
        self._deliver_batch_to_chats(batch_key, f"{prefix}{text}", pending_approval=pending_approval)

    def _session_id_for_chat(self, chat_id: int) -> str:
        epoch = self._chat_session_epoch.get(chat_id, 0)
        return f"{self.session_prefix}-{chat_id}" if epoch == 0 else f"{self.session_prefix}-{chat_id}-{epoch}"

    def _get_bound_tmux(self, chat_id: int, sid: str) -> dict | None:
        st = self.brain.sessions.load(sid)
        bound = st.get("bound_tmux")
        if isinstance(bound, dict) and bound.get("worker_id") and bound.get("target"):
            return bound
        raw = self.brain.watch_store.get_meta(f"tg_bound_tmux:{chat_id}", "") or ""
        if raw:
            try:
                parsed = json.loads(raw)
                if isinstance(parsed, dict) and parsed.get("worker_id") and parsed.get("target"):
                    st["bound_tmux"] = parsed
                    self.brain.sessions.save(st)
                    return parsed
            except Exception:
                pass
        return None

    def _set_bound_tmux(self, chat_id: int, sid: str, bound: dict | None) -> None:
        st = self.brain.sessions.load(sid)
        st["bound_tmux"] = bound
        self.brain.sessions.save(st)
        self.brain.watch_store.set_meta(
            f"tg_bound_tmux:{chat_id}",
            json.dumps(bound, ensure_ascii=False) if bound else "",
        )

    def _sync_bound_tmux_meta(self, chat_id: int, sid: str) -> None:
        bound = self.brain.sessions.load(sid).get("bound_tmux")
        clean = bound if (isinstance(bound, dict) and bound.get("worker_id") and bound.get("target")) else None
        self.brain.watch_store.set_meta(
            f"tg_bound_tmux:{chat_id}",
            json.dumps(clean, ensure_ascii=False) if clean else "",
        )

    def _handle_tmux_command(self, chat_id: int, sid: str, arg_text: str) -> None:
        parts = [p for p in arg_text.split() if p]
        bound = self._get_bound_tmux(chat_id, sid)
        # /tmux <worker_id> <target> -> direct capture preview
        if len(parts) >= 2:
            wid, target = parts[0], parts[1]
            if not TMUX_TARGET_RE.fullmatch(target):
                self._send_reply(chat_id, "用法：`/tmux [worker_id] [target]`（target 示例：`dev:0.0` 或 `%1`）")
                return
            try:
                res = self.brain.hub.run_readonly_task(wid, "tmux_capture", {"target": target, "lines": 40, "max_bytes": 6144})
            except Exception as exc:
                self._send_reply(chat_id, f"抓取 `{wid}` → `{target}` 失败：{exc}")
                return
            if res.get("status") != "completed":
                self._send_reply(chat_id, f"抓取 `{wid}` → `{target}` 未完成：{res.get('error') or res.get('status')}")
                return
            res_obj = res.get("result") or {}
            content = (res_obj.get("content") or "(空窗格)").strip()
            tstate = res_obj.get("tui_state") or "active"
            self._send_reply(chat_id, f"🖥 **`{wid}` → `{target}`** (`{tstate}`)\n```text\n{content[-3000:]}\n```")
            return

        # List tmux panes across specified worker or all online tmux-capable workers
        try:
            workers = self.brain.hub.list_workers()
        except Exception as exc:
            self._send_reply(chat_id, f"读取节点列表失败：{exc}")
            return

        if len(parts) == 1:
            target_workers = [w for w in workers if w.get("worker_id") == parts[0]]
            if not target_workers:
                self._send_reply(chat_id, f"未找到节点 `{parts[0]}`。")
                return
        else:
            target_workers = [
                w for w in workers
                if "tmux_list" in (w.get("capabilities") or []) or w.get("policy_mode") == "sandbox_exec"
            ]

        if not target_workers:
            self._send_reply(chat_id, "当前没有已声明 `tmux` 能力的主力节点。")
            return

        lines = ["🖥 **主力机 tmux 终端概览**"]
        if bound:
            lines.append(f"📌 当前绑定：`{bound['worker_id']}:{bound['target']}`（发 `/unbind` 可解绑）")

        queryable_wids = [
            str(w.get("worker_id") or "?")
            for w in target_workers
            if w.get("online") and (not w.get("capabilities") or "tmux_list" in (w.get("capabilities") or []))
        ]
        results_by_wid: dict[str, tuple[dict | None, Exception | None]] = {}
        if len(queryable_wids) > 1:
            def _query_one(q_wid: str) -> tuple[str, dict | None, Exception | None]:
                try:
                    return q_wid, self.brain.hub.run_readonly_task(q_wid, "tmux_list", {}, wait_s=10.0), None
                except Exception as q_exc:
                    return q_wid, None, q_exc

            with ThreadPoolExecutor(max_workers=min(4, len(queryable_wids))) as pool:
                for q_wid, q_res, q_exc in pool.map(_query_one, queryable_wids):
                    results_by_wid[q_wid] = (q_res, q_exc)
        elif len(queryable_wids) == 1:
            only_wid = queryable_wids[0]
            try:
                results_by_wid[only_wid] = (self.brain.hub.run_readonly_task(only_wid, "tmux_list", {}, wait_s=10.0), None)
            except Exception as q_exc:
                results_by_wid[only_wid] = (None, q_exc)

        for w in target_workers:
            wid = str(w.get("worker_id") or "?")
            if not w.get("online"):
                lines.append(f"\n• **`{wid}`**：离线")
                continue
            if w.get("capabilities") and "tmux_list" not in (w.get("capabilities") or []):
                lines.append(f"\n• **`{wid}`**：未启用 `tmux_list` 能力")
                continue
            res, exc = results_by_wid.get(wid, (None, None))
            if exc is not None or res is None:
                lines.append(f"\n• **`{wid}`**：查询失败（{exc}）")
                continue
            if res.get("status") != "completed":
                lines.append(f"\n• **`{wid}`**：{res.get('error') or res.get('status')}")
                continue
            data = res.get("result") or {}
            panes = data.get("panes") or []
            if not data.get("running") or not panes:
                lines.append(f"\n• **`{wid}`**：无运行中的 tmux 会话")
                continue
            lines.append(f"\n• **`{wid}`**（{len(panes)} 个窗格）：")
            for p in panes[:16]:
                br = f" @ `{p['git_branch']}`" if p.get("git_branch") else ""
                att = " [attached]" if p.get("attached") else ""
                ag = f" **[{p['agent']}]**" if p.get("agent") else ""
                lines.append(
                    f"  - `{p['target']}` (`{p.get('pane_id', '')}`){ag} `{p.get('command', '?')}` — `{p.get('cwd', '')}`{br}{att}"
                )
        if bound and not parts:
            try:
                cap = self.brain.hub.run_readonly_task(
                    bound["worker_id"],
                    "tmux_capture",
                    {"target": bound["target"], "lines": 25, "max_bytes": 4096},
                    wait_s=8.0,
                )
                if cap.get("status") == "completed":
                    cap_res = cap.get("result") or {}
                    tail_txt = (cap_res.get("content") or "(空窗格)").strip()
                    tstate = cap_res.get("tui_state") or "active"
                    lines.append(f"\n**📌 绑定窗格 `{bound['worker_id']}:{bound['target']}` (`{tstate}`)**\n```text\n{tail_txt[-1800:]}\n```")
            except Exception:
                pass
        self._send_reply(chat_id, "\n".join(lines))

    def _send_reply(
        self,
        chat_id: int,
        text: str,
        *,
        pending_approval: dict | None = None,
        replace_message_id: int | None = None,
    ) -> None:
        chunks = chunk_telegram_text(text)
        markup = None
        if pending_approval and pending_approval.get("approval_id"):
            aid = str(pending_approval["approval_id"])
            markup = {
                "inline_keyboard": [
                    [
                        {"text": "✅ 批准执行", "callback_data": f"approve:{aid}"},
                        {"text": "❌ 拒绝取消", "callback_data": f"reject:{aid}"},
                    ]
                ]
            }
        for i, chunk in enumerate(chunks):
            is_last = i == len(chunks) - 1
            rm = markup if is_last else None
            rendered = markdown_to_telegram_html(chunk)
            if i == 0 and replace_message_id is not None and hasattr(self.api, "edit_message_text"):
                try:
                    self.api.edit_message_text(
                        chat_id, replace_message_id, rendered, reply_markup=rm, parse_mode="HTML"
                    )
                    continue
                except Exception:
                    try:
                        self.api.edit_message_text(chat_id, replace_message_id, chunk, reply_markup=rm)
                        continue
                    except Exception:
                        pass
            try:
                self.api.send_message(chat_id, rendered, reply_markup=rm, parse_mode="HTML")
            except Exception:
                # Fallback to plain text if Telegram rejects HTML entities/tags
                self.api.send_message(chat_id, chunk, reply_markup=rm)

    def handle_update(self, update: dict) -> bool:
        """Process a single Telegram update; return True if handled for an allowed owner."""
        if "callback_query" in update and isinstance(update["callback_query"], dict):
            return self._handle_callback(update["callback_query"])
        if "message" in update and isinstance(update["message"], dict):
            return self._handle_message(update["message"])
        return False

    def _handle_callback(self, cb: dict) -> bool:
        user_id = (cb.get("from") or {}).get("id")
        if user_id is None or int(user_id) not in self.allowed_user_ids:
            return False
        cb_id = str(cb.get("id") or "")
        data = str(cb.get("data") or "")
        msg = cb.get("message") or {}
        chat_id = (msg.get("chat") or {}).get("id")
        if chat_id is None:
            return False
        sid = self._session_id_for_chat(int(chat_id))

        if data.startswith("approve:"):
            cb_aid = data[len("approve:"):].strip()
            self.api.answer_callback_query(cb_id, "已批准，正在执行…")
            c_id = int(chat_id)
            placeholder_id: int | None = None
            stop_typing = threading.Event()
            typing_thread: threading.Thread | None = None
            if hasattr(self.api, "send_chat_action"):
                self.api.send_chat_action(c_id, "typing")
                typing_thread = threading.Thread(
                    target=self._keep_typing, args=(c_id, stop_typing), daemon=True
                )
                typing_thread.start()
            try:
                try:
                    ph = self.api.send_message(c_id, "⏳ 已批准，正在执行远程操作…", disable_notification=True)
                except TypeError:
                    ph = self.api.send_message(c_id, "⏳ 已批准，正在执行远程操作…")
                if isinstance(ph, dict) and ph.get("message_id") is not None:
                    placeholder_id = int(ph["message_id"])
            except Exception:
                placeholder_id = None
            try:
                reply = self.brain.resolve_approval(sid, approve=True, approval_id=cb_aid or None)
                self._sync_bound_tmux_meta(c_id, sid)
            finally:
                stop_typing.set()
                if typing_thread is not None:
                    typing_thread.join(timeout=0.2)
                if placeholder_id is not None and hasattr(self.api, "delete_message"):
                    try:
                        self.api.delete_message(c_id, placeholder_id)
                    except Exception:
                        pass
            self._send_reply(c_id, reply.text, pending_approval=reply.pending_approval)
            return True
        if data.startswith("reject:"):
            cb_aid = data[len("reject:"):].strip()
            self.api.answer_callback_query(cb_id, "已取消操作")
            reply = self.brain.resolve_approval(sid, approve=False, approval_id=cb_aid or None)
            self._send_reply(int(chat_id), reply.text, pending_approval=reply.pending_approval)
            return True
        self.api.answer_callback_query(cb_id, "未知操作")
        return True

    def send_media(
        self,
        chat_id: int,
        file_path: str | pathlib.Path,
        *,
        caption: str = "",
        as_photo: bool | None = None,
    ) -> dict:
        """Send an image (``sendPhoto``) or file (``sendDocument``) to a Telegram chat."""
        from .weixin_transport import detect_image_mime

        p = pathlib.Path(file_path)
        if not p.is_file():
            raise FileNotFoundError(f"file not found: {p}")
        is_img = bool(as_photo) if as_photo is not None else bool(detect_image_mime(p.read_bytes()[:32], p.name))
        if is_img and hasattr(self.api, "send_photo"):
            return self.api.send_photo(chat_id, p, caption=caption)
        return self.api.send_document(chat_id, p, caption=caption)

    def _extract_inbound_media(self, msg: dict) -> tuple[list[str], list[dict], list[str], list[str]]:
        """Download inbound Telegram photo / document / voice / audio into inbox + inline image_urls."""
        from .weixin_transport import detect_image_mime, safe_filename

        image_urls: list[str] = []
        saved_files: list[dict] = []
        transcripts: list[str] = []
        errors: list[str] = []

        if not (hasattr(self.api, "get_file") and hasattr(self.api, "download_file")):
            return image_urls, saved_files, transcripts, errors

        inbox_dir = self.brain.state_dir / "tg_inbox"
        max_inline_img = 2 * 1024 * 1024
        max_total_inline = 4 * 1024 * 1024
        inline_bytes = 0

        def _persist(raw: bytes, name: str) -> dict:
            inbox_dir.mkdir(parents=True, exist_ok=True)
            try:
                os.chmod(inbox_dir, 0o700)
            except OSError:
                pass
            clean_name = safe_filename(name)
            dest = inbox_dir / f"{uuid.uuid4().hex[:10]}-{clean_name}"
            fd = os.open(str(dest), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "wb") as fh:
                fh.write(raw)
            return {
                "name": clean_name,
                "path": str(dest),
                "size": len(raw),
                "sha256": hashlib.sha256(raw).hexdigest(),
            }

        # 1. Photo array: pick largest variant <= 2 MiB (fallback smallest)
        photos = msg.get("photo")
        if isinstance(photos, list) and photos:
            candidates = [p for p in photos if isinstance(p, dict) and p.get("file_id")]
            under_cap = [p for p in candidates if int(p.get("file_size") or 0) <= max_inline_img]
            chosen = max(under_cap or candidates, key=lambda p: int(p.get("file_size") or p.get("width") or 0))
            try:
                meta = self.api.get_file(str(chosen["file_id"]))
                raw = self.api.download_file(str(meta.get("file_path") or ""), max_bytes=10 * 1024 * 1024)
                mime = detect_image_mime(raw, str(meta.get("file_path") or "photo.jpg")) or "image/jpeg"
                ext = {"image/png": ".png", "image/jpeg": ".jpg", "image/gif": ".gif", "image/webp": ".webp"}.get(mime, ".jpg")
                rec = _persist(raw, f"photo{ext}")
                saved_files.append(rec)
                if len(raw) <= max_inline_img and inline_bytes + len(raw) <= max_total_inline:
                    b64 = base64.b64encode(raw).decode("ascii")
                    image_urls.append(f"data:{mime};base64,{b64}")
                    inline_bytes += len(raw)
            except Exception as exc:
                errors.append(f"photo: {exc}")

        # 2. Document
        doc = msg.get("document")
        if isinstance(doc, dict) and doc.get("file_id"):
            try:
                meta = self.api.get_file(str(doc["file_id"]))
                raw = self.api.download_file(str(meta.get("file_path") or ""), max_bytes=10 * 1024 * 1024)
                fname = str(doc.get("file_name") or pathlib.PurePosixPath(str(meta.get("file_path") or "file.bin")).name)
                rec = _persist(raw, fname)
                saved_files.append(rec)
                mime = detect_image_mime(raw, fname)
                if mime and len(raw) <= max_inline_img and inline_bytes + len(raw) <= max_total_inline:
                    b64 = base64.b64encode(raw).decode("ascii")
                    image_urls.append(f"data:{mime};base64,{b64}")
                    inline_bytes += len(raw)
            except Exception as exc:
                errors.append(f"document: {exc}")

        # 3. Voice / Audio -> persist & transcribe via ASR
        audio_obj = msg.get("voice") or msg.get("audio")
        if isinstance(audio_obj, dict) and audio_obj.get("file_id"):
            try:
                meta = self.api.get_file(str(audio_obj["file_id"]))
                rel_fp = str(meta.get("file_path") or "voice.ogg")
                raw = self.api.download_file(rel_fp, max_bytes=10 * 1024 * 1024)
                fname = str(audio_obj.get("file_name") or pathlib.PurePosixPath(rel_fp).name or "voice.ogg")
                rec = _persist(raw, fname)
                saved_files.append(rec)
                tr = self.asr_fn(pathlib.Path(rec["path"])) if callable(self.asr_fn) else None
                if tr:
                    transcripts.append(str(tr).strip())
                else:
                    errors.append("voice: 未配置 WAGTAIL_ASR_URL，音频已落盘但未转写")
            except Exception as exc:
                errors.append(f"voice: {exc}")

        return image_urls, saved_files, transcripts, errors

    def _handle_message(self, msg: dict) -> bool:
        user_id = (msg.get("from") or {}).get("id")
        if user_id is None or int(user_id) not in self.allowed_user_ids:
            return False
        chat = msg.get("chat") or {}
        chat_id = chat.get("id")
        text = (msg.get("text") or msg.get("caption") or "").strip()
        has_media = any(msg.get(k) for k in ("photo", "document", "voice", "audio"))
        if chat_id is None or (not text and not has_media):
            return False
        chat_id = int(chat_id)
        sid = self._session_id_for_chat(chat_id)

        image_urls: list[str] = []
        if has_media:
            image_urls, saved_files, transcripts, media_errors = self._extract_inbound_media(msg)
            parts: list[str] = []
            if text:
                parts.append(text)
            if transcripts:
                parts.append("[语音转写] " + " ".join(transcripts))
            non_inlined = [f for f in saved_files] if not image_urls else [
                f for f in saved_files if not f["name"].startswith("photo.")
            ]
            if non_inlined:
                lines = [
                    f"- {f['name']} ({f['size']}B, sha256={f['sha256'][:12]}, path={f['path']})"
                    for f in non_inlined
                ]
                parts.append("[Telegram 附件已落盘]\n" + "\n".join(lines))
            if media_errors:
                parts.append("[媒体处理提示: " + "; ".join(media_errors) + "]")
            if not parts and image_urls:
                parts.append(f"[用户发送了 {len(image_urls)} 张图片，请结合图片内容直接回复]")
            text = "\n\n".join(parts).strip()
            if not text:
                return False

        if text in ("/watch", "/watches"):
            rules = self.brain.watcher.store.list_rules()
            if not rules:
                self._send_reply(chat_id, "当前未配置任何 Watcher 规则。你可以直接让我用 `watch_manage` 添加规则。")
            else:
                lines = [f"**Watcher 规则（{len(rules)} 条）**"]
                for r in rules:
                    st_icon = "🟢" if r["enabled"] else "⏸"
                    err = f" ⚠️err={r['consecutive_errors']}" if r["consecutive_errors"] else ""
                    lines.append(f"- {st_icon} `{r['id']}` ({r['kind']}, {r['priority']}, {r['interval_s']}s){err}")
                self._send_reply(chat_id, "\n".join(lines))
            return True

        if text in ("/brief", "/digest") or text.startswith("/brief ") or text.startswith("/digest "):
            parts = text.split(maxsplit=1)
            slot = parts[1].strip().lower() if len(parts) > 1 else "morning"
            if slot not in ("morning", "midday", "evening"):
                self._send_reply(chat_id, "用法：`/brief`（早报预览）、`/brief midday`（午报预览）、`/brief evening`（晚报预览）")
                return True
            cal_text = self._fetch_today_calendar_summary() if slot == "morning" else None
            brief, _ = self.brain.watcher.build_brief(slot, calendar_summary=cal_text)
            if not brief:
                slot_cn = "午报" if slot == "midday" else "晚报"
                self._send_reply(chat_id, f"📋 当前无满足条件的增量候选，定时{slot_cn}将保持静音（手动预览，不消费队列）。")
                return True
            if self.polish_notifications:
                brief = self.brain.polish_notification(brief, kind=slot)
            self._send_reply(chat_id, f"📋 手动预览（不消费定时队列）\n\n{brief}")
            return True

        if text.startswith("/drill"):
            drill_note = text[len("/drill"):].strip() or "演练测试：请对当前五机集群做一次无害只读体检，并由复核官输出双模型运维交接卡。"
            self._send_reply(chat_id, "🧪 正在执行真实只读运维排查 + 双模型复核演练…")
            report, pending = self.brain.investigate_ops_incident(
                drill_note,
                session_id=f"{sid}-drill",
                double_check=True,
            )
            self._send_reply(chat_id, report, pending_approval=pending)
            return True

        if text == "/tmux" or text.startswith("/tmux "):
            arg = text[len("/tmux"):].strip()
            self._handle_tmux_command(chat_id, sid, arg)
            return True

        if text == "/send" or text.startswith("/send "):
            payload = text[len("/send"):].strip()
            bound = self._get_bound_tmux(chat_id, sid)
            if not bound:
                self._send_reply(chat_id, "当前未绑定 tmux 窗格，请先 `/bind <节点>:<窗格>`（或新建会话后自动绑定）。")
                return True
            if not payload or "\n" in payload or "\r" in payload:
                self._send_reply(chat_id, "用法：`/send <单行指令或 prompt>`（直接零延迟发送到当前绑定窗格并回车）")
                return True
            try:
                res = self.brain.hub.run_approved_task(
                    bound["worker_id"],
                    "tmux_send",
                    {"target": bound["target"], "text": payload, "press_enter": True},
                    wait_s=12.0,
                )
            except Exception as exc:
                self._send_reply(chat_id, f"发送失败：{exc}")
                return True
            if res.get("status") != "completed":
                self._send_reply(chat_id, f"发送未完成：{res.get('error') or res.get('status')}")
                return True
            r_obj = res.get("result") or {}
            prev = (r_obj.get("preview") or "(空窗格)").strip()
            tstate = r_obj.get("tui_state") or "active"
            self._send_reply(
                chat_id,
                f"⚡ 已发送到 `{bound['worker_id']}:{bound['target']}` (`{tstate}`)\n```text\n{prev[-2200:]}\n```",
            )
            return True

        if text == "/key" or text.startswith("/key "):
            raw_k = text[len("/key"):].strip()
            bound = self._get_bound_tmux(chat_id, sid)
            if not bound:
                self._send_reply(chat_id, "当前未绑定 tmux 窗格，请先 `/bind <节点>:<窗格>`。")
                return True
            key_aliases = {
                "enter": "Enter",
                "return": "Enter",
                "esc": "Escape",
                "escape": "Escape",
                "c-c": "C-c",
                "ctrl-c": "C-c",
                "c-d": "C-d",
                "ctrl-d": "C-d",
                "c-z": "C-z",
                "up": "Up",
                "down": "Down",
                "left": "Left",
                "right": "Right",
                "tab": "Tab",
                "btab": "BTab",
                "shift-tab": "BTab",
                "shift+tab": "BTab",
                "space": "Space",
            }
            norm_k = key_aliases.get(raw_k.lower(), raw_k)
            if norm_k not in TMUX_INTERRUPT_KEYS:
                self._send_reply(
                    chat_id,
                    f"用法：`/key <按键>`（支持：`{', '.join(TMUX_INTERRUPT_KEYS)}`，如 `/key Enter`、`/key Escape`、`/key C-c`、`/key BTab`）",
                )
                return True
            try:
                res = self.brain.hub.run_approved_task(
                    bound["worker_id"],
                    "tmux_interrupt",
                    {"target": bound["target"], "key": norm_k},
                    wait_s=10.0,
                )
            except Exception as exc:
                self._send_reply(chat_id, f"按键发送失败：{exc}")
                return True
            if res.get("status") != "completed":
                self._send_reply(chat_id, f"按键未完成：{res.get('error') or res.get('status')}")
                return True
            r_obj = res.get("result") or {}
            prev = (r_obj.get("preview") or "(空窗格)").strip()
            tstate = r_obj.get("tui_state") or "active"
            self._send_reply(
                chat_id,
                f"⌨️ 已发送 `{norm_k}` 到 `{bound['worker_id']}:{bound['target']}` (`{tstate}`)\n```text\n{prev[-2200:]}\n```",
            )
            return True

        if text in ("/unbind", "/bind clear", "/bind off"):
            self._set_bound_tmux(chat_id, sid, None)
            self._send_reply(chat_id, "已解除当前对话的 tmux 窗格绑定。")
            return True

        if text == "/bind" or text.startswith("/bind "):
            spec = text[len("/bind"):].strip()
            if not spec:
                cur = self._get_bound_tmux(chat_id, sid)
                if cur:
                    self._send_reply(
                        chat_id,
                        f"当前已绑定：`{cur['worker_id']}:{cur['target']}`\n"
                        "发 `/tmux` 可直接看实时输出，发 `/unbind` 解除绑定。",
                    )
                else:
                    self._send_reply(
                        chat_id,
                        "当前未绑定 tmux 窗格。\n用法：`/bind <worker_id>:<target>`（例如 `/bind nju-beast:scx:0.0` 或 `/bind laptop-arch:%0`）",
                    )
                return True
            if ":" in spec and not spec.startswith("%"):
                wid, target = spec.split(":", 1)
            else:
                parts = spec.split(maxsplit=1)
                wid, target = (parts[0], parts[1]) if len(parts) == 2 else ("", "")
            wid, target = wid.strip(), target.strip()
            if not wid or not TMUX_TARGET_RE.fullmatch(target):
                self._send_reply(
                    chat_id,
                    "格式错误。用法：`/bind <worker_id>:<target>`（例如 `/bind nju-beast:scx:0.0` 或 `/bind laptop-arch:%0`）",
                )
                return True
            try:
                workers = {w.get("worker_id"): w for w in self.brain.hub.list_workers()}
            except Exception as exc:
                self._send_reply(chat_id, f"节点列表暂不可用，未修改当前绑定：{exc}")
                return True
            if wid not in workers:
                self._send_reply(chat_id, f"未找到节点 `{wid}`，未修改当前绑定。")
                return True
            w_info = workers[wid]
            if w_info.get("tier") == "tier0" or (
                w_info.get("capabilities") and "tmux_capture" not in (w_info.get("capabilities") or [])
            ) or (not w_info.get("capabilities") and w_info.get("policy_mode") != "sandbox_exec"):
                self._send_reply(chat_id, f"节点 `{wid}` 未启用 tmux 能力（仅限 `nju-beast` / `laptop-arch` 等主力节点），未修改当前绑定。")
                return True
            if not w_info.get("online"):
                self._send_reply(chat_id, f"节点 `{wid}` 当前离线，无法核验窗格 `{target}`，未修改当前绑定。")
                return True
            try:
                cap = self.brain.hub.run_readonly_task(wid, "tmux_capture", {"target": target, "lines": 20, "max_bytes": 3072}, wait_s=8.0)
            except Exception as exc:
                self._send_reply(chat_id, f"校验窗格 `{wid}:{target}` 失败，未修改当前绑定：{exc}")
                return True
            if cap.get("status") != "completed":
                self._send_reply(chat_id, f"未找到或无法读取窗格 `{wid}:{target}`（{cap.get('error') or cap.get('status')}），未修改当前绑定。")
                return True

            bound_obj = {"worker_id": wid, "target": target}
            self._set_bound_tmux(chat_id, sid, bound_obj)
            cap_res = cap.get("result") or {}
            preview = (cap_res.get("content") or "(空窗格)").strip()
            tstate = cap_res.get("tui_state") or "active"
            msg_lines = [
                f"📌 已将当前对话绑定到 `{wid}` → `{target}` (`{tstate}`)。",
                f"```text\n{preview[-1500:]}\n```",
            ]
            self._send_reply(chat_id, "\n".join(msg_lines))
            return True

        if text in ("/start", "/help"):
            self._send_reply(
                chat_id,
                "Wagtail 常驻大脑已就绪。\n"
                "可用命令：\n"
                "- 直接发消息：日常常驻模型\n"
                "- /think <问题>：单轮升级到聪明档模型\n"
                "- /tmux [节点] [窗格]：查看主力机 tmux 会话与实时输出\n"
                "- /bind <节点>:<窗格>：绑定当前对话到指定 tmux 窗格（/unbind 解绑）\n"
                "- /send <内容>：向当前绑定窗格零延迟直发单行指令或 prompt\n"
                "- /key <按键>：向当前绑定窗格零延迟直发按键（Enter / Escape / C-c / BTab 等）\n"
                "- /watch：查看后台 0-LLM 雷达规则\n"
                "- /brief [midday|evening]：预览早报/午报/晚报\n"
                "- /drill [说明]：五机只读体检与运维会诊\n"
                "- /sessions：查看当前活跃 Logical Sessions\n"
                "- /sync：立即从在线开发机同步 agyp/codexp 会话进度\n"
                "- /new：清空当前短对话上下文\n"
                "- /status：查看当前模型与会话状态",
            )
            return True

        if text == "/new":
            self._chat_session_epoch[chat_id] = self._chat_session_epoch.get(chat_id, 0) + 1
            self._send_reply(chat_id, f"已开启新短对话线程（{self._session_id_for_chat(chat_id)}）。")
            return True

        if text == "/status":
            res_prof = self.brain.llm_profile or resolve_llm_profile("resident")
            smart_prof = self.brain.smart_llm_profile or resolve_llm_profile("smart")
            bound = self._get_bound_tmux(chat_id, sid)
            lines = [
                f"短会话: {sid}",
                f"常驻模型: {res_prof.model if res_prof else 'default'}",
                f"聪明档模型: {smart_prof.model if smart_prof else 'same as resident'}",
                f"绑定 tmux: {bound['worker_id'] + ':' + bound['target'] if bound else '未绑定'}",
            ]
            self._send_reply(chat_id, "\n".join(lines))
            return True

        if text == "/tasks":
            self._send_reply(chat_id, format_tasks_panel(self.brain.core))
            return True

        if text == "/sessions":
            idx = self.brain.core.context_index()
            active = [s for s in idx["sessions"] if s["status"] == "active"]
            paused = [s for s in idx["sessions"] if s["status"] != "active"]
            lines = [
                f"📚 **Logical Sessions**（项目: {len(idx['projects'])} | 活跃: {len(active)} | 暂停: {len(paused)}）",
            ]
            if active:
                lines.append("\n**🟢 进行中**")
                for s in active:
                    proj_tag = f" (`{s['project_slug']}`)" if s.get("project_slug") else ""
                    phase = f" — {s['current_phase']}" if s.get("current_phase") else ""
                    ep_cnt = int(s.get("episode_count") or 0)
                    ep_tag = f" · {ep_cnt}章" if ep_cnt else ""
                    b_list = s.get("active_bindings") or []
                    b_tag = ""
                    if b_list and isinstance(b_list[0], dict):
                        b0 = b_list[0]
                        br = f"@{b0['branch']}" if b0.get("branch") else ""
                        tmux_t = f" [{b0['tmux_target']}]" if b0.get("tmux_target") else ""
                        b_tag = f"\n  ↳ `{b0.get('worker_id') or '?'}` · `{b0.get('agent') or '?'}`{br}{tmux_t}"
                    lines.append(f"• `{s['session_id']}`{proj_tag} **{s['title']}**{phase}{ep_tag}{b_tag}")
            if paused:
                lines.append("\n**💤 已暂停**")
                for s in paused[:8]:
                    proj_tag = f" (`{s['project_slug']}`)" if s.get("project_slug") else ""
                    lines.append(f"• `{s['session_id']}`{proj_tag} {s['title']}")
            if not active and not paused:
                lines.append("- (暂无，发 `/sync` 可从在线开发机提取当前会话)")
            self._send_reply(chat_id, "\n".join(lines))
            return True

        if text == "/sync" or text.startswith("/sync "):
            ph_id: int | None = None
            try:
                try:
                    ph_obj = self.api.send_message(chat_id, "⏳ 正在从在线开发机同步会话增量…", disable_notification=True)
                except TypeError:
                    ph_obj = self.api.send_message(chat_id, "⏳ 正在从在线开发机同步会话增量…")
                if isinstance(ph_obj, dict) and ph_obj.get("message_id") is not None:
                    ph_id = int(ph_obj["message_id"])
            except Exception:
                ph_id = None
            try:
                res = sync_logical_sessions(
                    self.brain.core,
                    self.brain.hub,
                    chat_fn=self.brain.smart_chat_fn or self.brain.chat_fn,
                    profile=self.brain.smart_llm_profile or self.brain.llm_profile,
                    min_idle_s=0,
                    export_dir=self.brain.state_dir / "markdown-view",
                    blocking=True,
                )
                report = format_sync_report(res)
            except Exception as exc:
                report = f"⚠️ 会话同步异常：{exc}"
            finally:
                if ph_id is not None and hasattr(self.api, "delete_message"):
                    try:
                        self.api.delete_message(chat_id, ph_id)
                    except Exception:
                        pass
            self._send_reply(chat_id, report)
            return True

        pending = self.brain.sessions.load(sid).get("pending_approval")
        norm_confirm = text.strip().rstrip("。！!.,，~～").strip().lower()
        approve_words = ("ok", "yes", "approve", "y", "批准", "确认", "同意", "执行", "批准执行", "确认执行", "可以", "好的", "好", "行")
        reject_words = ("cancel", "no", "reject", "n", "取消", "拒绝", "不批准", "不执行", "算了", "不要")
        if pending and norm_confirm in (*approve_words, *reject_words):
            approve = norm_confirm in approve_words
            reply = self.brain.resolve_approval(sid, approve=approve)
            self._sync_bound_tmux_meta(chat_id, sid)
            self._send_reply(chat_id, reply.text, pending_approval=reply.pending_approval)
            return True

        placeholder_id: int | None = None
        stop_typing = threading.Event()
        typing_thread: threading.Thread | None = None
        if hasattr(self.api, "send_chat_action"):
            self.api.send_chat_action(chat_id, "typing")
            typing_thread = threading.Thread(
                target=self._keep_typing, args=(chat_id, stop_typing), daemon=True
            )
            typing_thread.start()
        try:
            try:
                ph = self.api.send_message(chat_id, "思考中…", disable_notification=True)
            except TypeError:
                ph = self.api.send_message(chat_id, "思考中…")
            if isinstance(ph, dict) and ph.get("message_id") is not None:
                placeholder_id = int(ph["message_id"])
        except Exception:
            placeholder_id = None

        def _clear_placeholder() -> None:
            if placeholder_id is not None and hasattr(self.api, "delete_message"):
                try:
                    self.api.delete_message(chat_id, placeholder_id)
                except Exception:
                    pass

        self._get_bound_tmux(chat_id, sid)
        try:
            if image_urls:
                reply = self.brain.turn(
                    sid,
                    text,
                    allow_calendar=chat.get("type") == "private",
                    image_urls=image_urls,
                )
            else:
                reply = self.brain.turn(sid, text, allow_calendar=chat.get("type") == "private")
        except Exception as exc:
            stop_typing.set()
            _clear_placeholder()
            self._send_reply(chat_id, f"执行出错：{exc}")
            return True
        finally:
            stop_typing.set()
            if typing_thread is not None:
                typing_thread.join(timeout=0.2)
        _clear_placeholder()
        self._send_reply(
            chat_id,
            reply.text,
            pending_approval=reply.pending_approval,
        )
        return True

    def _keep_typing(self, chat_id: int, stop_event: threading.Event) -> None:
        while not stop_event.wait(4.0):
            self.api.send_chat_action(chat_id, "typing")

    def _fetch_today_calendar_summary(self) -> str | None:
        if self._calendar_summary_fn is not None:
            try:
                out = self._calendar_summary_fn()
                return str(out).strip() if out else None
            except Exception:
                return None
        try:
            from .calendar_tools import configured_calendar_tools

            ctools = configured_calendar_tools()
            for tool in ctools:
                if tool.name == "calendar_today":
                    raw = tool.handler()
                    return str(raw).strip() if raw else None
        except Exception:
            return None
        return None

    def _record_outbound_notice_to_session(self, chat_id: int, batch_key: str, text: str) -> None:
        """Persist proactive watcher/brief/autonomous notices into the chat's short-term context."""
        clean = (text or "").strip()
        if not clean or not hasattr(self.brain, "sessions"):
            return
        sid = self._session_id_for_chat(chat_id)
        try:
            snippet = clean[:2000] + ("..." if len(clean) > 2000 else "")

            def _append_notice(st: dict) -> None:
                turns = list(st.get("recent_turns") or [])
                turns.append({"role": "assistant", "content": f"[后台监控/通知推送] {snippet}"})
                if len(turns) > 24:
                    turns = turns[-24:]
                st["recent_turns"] = turns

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
            pass

    def _deliver_batch_to_chats(
        self,
        batch_key: str,
        text: str,
        *,
        pending_approval: dict | None = None,
    ) -> bool:
        """Deliver a message to all notify_chat_ids with per-chat persistence so retries never duplicate."""
        store = self.brain.watcher.store
        meta_key = f"delivered_chats:{batch_key}"
        raw_done = store.get_meta(meta_key, "") or ""
        done_ids: set[int] = set()
        if raw_done:
            try:
                done_ids = {int(x) for x in json.loads(raw_done)}
            except Exception:
                done_ids = set()

        all_ok = True
        for cid in sorted(self.notify_chat_ids):
            if cid in done_ids:
                continue
            try:
                self._send_reply(cid, text, pending_approval=pending_approval)
                self._record_outbound_notice_to_session(cid, batch_key, text)
                done_ids.add(cid)
            except Exception as exc:
                all_ok = False
                print(
                    f"[telegram_bot] delivery error chat={cid} batch={batch_key} (will retry): {exc}",
                    file=sys.stderr,
                    flush=True,
                )

        if all_ok:
            if raw_done:
                store.set_meta(meta_key, "")
        elif done_ids:
            store.set_meta(meta_key, json.dumps(sorted(done_ids)))
        return all_ok

    def _deliver_ops_events(self, ops_events: list[dict]) -> int:
        watcher = self.brain.watcher
        ev_ids = [e["id"] for e in ops_events]
        batch_key = "ops:" + ",".join(sorted(ev_ids))
        try:
            raw_ops = watcher.format_immediate_alert(ops_events)
            ops_text, pending = self.brain.investigate_ops_incident(raw_ops, double_check=True)
            if self._deliver_batch_to_chats(batch_key, ops_text, pending_approval=pending):
                watcher.store.mark_events_sent(ev_ids)
                return len(ev_ids)
            return 0
        except Exception as exc:
            print(f"[telegram_bot] ops alert delivery error (will retry): {exc}", file=sys.stderr, flush=True)
            return 0
        finally:
            with self._ops_lock:
                for eid in ev_ids:
                    self._ops_inflight_ids.discard(eid)

    def _run_auto_dispatches(self, events: list[dict], *, now_dt=None) -> list[dict]:
        """Execute or stage confirm cards for watcher events that match a rule's `auto_dispatch` policy."""
        watcher = self.brain.watcher
        plans = watcher.plan_auto_dispatches(events, now_dt=now_dt)
        if not plans:
            return []

        executed: list[dict] = []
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

                if dispatched:
                    try:
                        cur_cnt = int(watcher.store.get_meta(day_key, "0") or "0")
                    except ValueError:
                        cur_cnt = 0
                    watcher.store.set_meta(day_key, str(cur_cnt + 1))

                lines = [
                    f"🤖 **Wagtail 自动派发审查**（{plan['trigger_desc']}）",
                    f"- 对象：`{repo}` PR #{pr_num}",
                    f"- 链接：{pr_url}",
                ]
                if dispatched:
                    lines.append(
                        "- 已唤醒：" + "；".join(f"`{w}` (`{tid}`)" for w, tid in dispatched)
                    )
                if failed:
                    lines.append(
                        "- 唤醒失败：" + "；".join(f"`{w}` ({err})" for w, err in failed)
                    )
                try:
                    self._deliver_batch_to_chats(f"autodisp:{rid}:{dedup_scope}", "\n".join(lines))
                except Exception as exc:
                    print(f"[telegram_bot] auto_dispatch notice error: {exc}", file=sys.stderr, flush=True)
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
                # Never overwrite an active pending_approval in any target chat (defer without marking dedup)
                busy_chats = []
                for cid in sorted(self.notify_chat_ids):
                    st_chk = self.brain.sessions.load(self._session_id_for_chat(cid))
                    if st_chk.get("pending_approval") is not None:
                        busy_chats.append(cid)
                if busy_chats:
                    continue

                aid = f"wdisp-{uuid.uuid4().hex[:12]}"
                pending = {
                    "approval_id": aid,
                    "kind": "worker_dispatch",
                    "worker_id": f"external:{','.join(workers)}",
                    "action": "worker_dispatch",
                    "params": {
                        "worker": workers[0],
                        "workers": workers,
                        "dispatch_repo": repo,
                        "target_repo": repo,
                        "pr_number": pr_num,
                        "task_type": "review",
                        "review_round": plan.get("review_round"),
                        "head_sha": plan.get("head_sha"),
                        "trigger_comment_id": plan.get("trigger_comment_id"),
                        "message": plan["message"],
                    },
                    "reason": f"Watcher 捕获 {plan['trigger_desc']}（{repo} PR #{pr_num}）",
                }
                for cid in sorted(self.notify_chat_ids):
                    sid = self._session_id_for_chat(cid)
                    st = self.brain.sessions.load(sid)
                    st["pending_approval"] = pending
                    self.brain.sessions.save(st)
                for w in workers:
                    watcher.store.set_meta(f"auto_disp:{rid}:{dedup_scope}:{w}", f"confirm:{aid}")
                try:
                    cur_cnt = int(watcher.store.get_meta(day_key, "0") or "0")
                except ValueError:
                    cur_cnt = 0
                watcher.store.set_meta(day_key, str(cur_cnt + 1))

                card_text = (
                    f"🛂 **待确认自动派发审查**（{plan['trigger_desc']}）\n"
                    f"- 对象：`{repo}` PR #{pr_num}\n"
                    f"- 目标 Worker：{', '.join(f'`{w}`' for w in workers)}\n"
                    f"- 链接：{pr_url}\n"
                    "点击下方按钮确认派单或取消。"
                )
                try:
                    self._deliver_batch_to_chats(
                        f"autodisp:{rid}:{dedup_scope}",
                        card_text,
                        pending_approval=pending,
                    )
                except Exception as exc:
                    print(f"[telegram_bot] auto_dispatch confirm card error: {exc}", file=sys.stderr, flush=True)
                executed.append(
                    {
                        "mode": "confirm",
                        "rule_id": rid,
                        "repo": repo,
                        "pr_number": pr_num,
                        "approval_id": aid,
                        "workers": workers,
                    }
                )
        return executed

    def tick_watcher(self, *, now_ts: float | None = None, now_dt=None, async_ops: bool | None = None) -> dict:
        """Execute one passive watcher tick + reliable outbox delivery + brief slot checks."""
        watcher = self.brain.watcher
        res = watcher.poll_due(now_ts=now_ts, now_dt=now_dt)
        use_async_ops = self.async_ops if async_ops is None else bool(async_ops)

        # Outbox pattern: always drain all unsent pending_immediate events from SQLite (survives send failures & restarts)
        with self._ops_lock:
            inflight = set(self._ops_inflight_ids)
        pending_immediate = [
            e for e in watcher.store.list_pending_immediate(limit=50)
            if e["id"] not in inflight
        ]

        sent_immediate = 0
        ops_dispatched_async = 0
        normal_events: list[dict] = []
        if pending_immediate:
            ops_events = [e for e in pending_immediate if (e.get("payload") or {}).get("investigate")]
            normal_events = [e for e in pending_immediate if not (e.get("payload") or {}).get("investigate")]

            if normal_events:
                try:
                    alert_text = watcher.format_immediate_alert(normal_events)
                    if self.polish_notifications:
                        alert_text = self.brain.polish_notification(alert_text, kind="alert")
                    ev_ids = [e["id"] for e in normal_events]
                    batch_key = "alert:" + ",".join(sorted(ev_ids))
                    if self._deliver_batch_to_chats(batch_key, alert_text):
                        watcher.store.mark_events_sent(ev_ids)
                        sent_immediate += len(normal_events)
                except Exception as exc:
                    print(f"[telegram_bot] normal alert delivery error (will retry): {exc}", file=sys.stderr, flush=True)

            if ops_events:
                with self._ops_lock:
                    for e in ops_events:
                        self._ops_inflight_ids.add(e["id"])
                if use_async_ops:
                    self._ops_executor.submit(self._deliver_ops_events, ops_events)
                    ops_dispatched_async += len(ops_events)
                else:
                    sent_immediate += self._deliver_ops_events(ops_events)

        # Evaluate auto_dispatch on all newly captured events (including queued/cooldown/quiet) + drained normal events.
        dispatch_candidates_by_id: dict[str, dict] = {}
        for ev in [*(res.get("immediate") or []), *(res.get("queued") or []), *normal_events]:
            eid = str(ev.get("id") or "")
            if eid and eid not in dispatch_candidates_by_id:
                dispatch_candidates_by_id[eid] = ev
        auto_dispatched: list[dict] = []
        if dispatch_candidates_by_id:
            try:
                auto_dispatched = self._run_auto_dispatches(
                    list(dispatch_candidates_by_id.values()),
                    now_dt=now_dt,
                )
            except Exception as exc:
                print(f"[telegram_bot] auto_dispatch error: {exc}", file=sys.stderr, flush=True)

        sent_slots: list[str] = []
        for slot, today in watcher.due_brief_slots(now_dt=now_dt):
            cal_text = self._fetch_today_calendar_summary() if slot == "morning" else None
            brief_text, ev_ids = watcher.build_brief(slot, now_dt=now_dt, calendar_summary=cal_text)
            if brief_text:
                try:
                    if self.polish_notifications:
                        brief_text = self.brain.polish_notification(brief_text, kind=slot)
                    if self._deliver_batch_to_chats(f"brief:{slot}:{today}", brief_text):
                        watcher.store.mark_events_sent(ev_ids)
                        watcher.mark_brief_sent(slot, today)
                        sent_slots.append(slot)
                except Exception as exc:
                    print(f"[telegram_bot] brief delivery error ({slot}, will retry): {exc}", file=sys.stderr, flush=True)
            else:
                # Mark slot processed for today even if midday/evening was silent (no qualifying items)
                watcher.mark_brief_sent(slot, today)

        # Periodic background Logical Session auto-sync (quiet, 20m idle threshold)
        eff_now_ts = float(now_ts) if now_ts is not None else time.time()
        session_sync_dispatched = False
        if (
            self.session_sync_interval_s > 0
            and self.brain.hub is not None
            and (eff_now_ts - self._last_session_sync_ts) >= self.session_sync_interval_s
        ):
            should_run_sync = False
            with self._ops_lock:
                if not self._session_sync_inflight:
                    self._session_sync_inflight = True
                    self._last_session_sync_ts = eff_now_ts
                    should_run_sync = True
            if should_run_sync:
                def _bg_session_sync() -> None:
                    try:
                        sync_logical_sessions(
                            self.brain.core,
                            self.brain.hub,
                            chat_fn=self.brain.smart_chat_fn or self.brain.chat_fn,
                            profile=self.brain.smart_llm_profile or self.brain.llm_profile,
                            min_idle_s=1200,
                            export_dir=self.brain.state_dir / "markdown-view",
                            blocking=False,
                            now_ts=eff_now_ts,
                        )
                    except Exception as exc:
                        print(f"[telegram_bot] background session_sync error: {exc}", file=sys.stderr, flush=True)
                    finally:
                        with self._ops_lock:
                            self._session_sync_inflight = False

                if use_async_ops:
                    self._ops_executor.submit(_bg_session_sync)
                else:
                    _bg_session_sync()
                session_sync_dispatched = True

        # Publish newly captured watcher events to unified EventBus for kind="trigger" tasks
        trigger_dispatched = 0
        rule_kind_cache: dict[str, str | None] = {}
        for ev in [*(res.get("immediate") or []), *(res.get("queued") or [])]:
            try:
                rid = str(ev.get("rule_id") or "").strip()
                if rid and rid not in rule_kind_cache:
                    rule_obj = watcher.store.get_rule(rid)
                    rule_kind_cache[rid] = str(rule_obj.get("kind") or "").strip() if isinstance(rule_obj, dict) else None
                trig_res = self.event_bus.publish(
                    event_from_watcher(ev, rule_kind=rule_kind_cache.get(rid), now_ts=eff_now_ts),
                    now_ts=eff_now_ts,
                )
                trigger_dispatched += sum(1 for r in trig_res if r.get("outcome") in ("succeeded", "failed"))
            except Exception as exc:
                print(f"[telegram_bot] event_bus publish error: {exc}", file=sys.stderr, flush=True)

        auto_results: list[dict] = []
        try:
            auto_results = self.autonomous_scheduler.tick(now_ts=now_ts)
        except Exception as exc:
            print(f"[telegram_bot] autonomous scheduler tick error: {exc}", file=sys.stderr, flush=True)

        return {
            "checked": res.get("checked", 0),
            "sent_immediate": sent_immediate,
            "ops_dispatched_async": ops_dispatched_async,
            "auto_dispatched": len(auto_dispatched),
            "trigger_dispatched": trigger_dispatched,
            "autonomous_tasks": len(auto_results),
            "session_sync_dispatched": session_sync_dispatched,
            "sent_brief": "morning" in sent_slots,
            "sent_slots": sent_slots,
        }

    def _watcher_loop(self) -> None:
        while not self._watcher_stop.is_set():
            try:
                self.tick_watcher(async_ops=True)
            except Exception as exc:
                print(f"[telegram_bot] watcher tick error: {exc}", file=sys.stderr, flush=True)
            self._watcher_stop.wait(self.watcher_tick_s)

    def run_forever(self, *, poll_timeout: int = 25) -> None:
        offset: int | None = None
        me = self.api.get_me()
        if hasattr(self.api, "set_my_commands"):
            self.api.set_my_commands(DEFAULT_BOT_COMMANDS)
        print(
            f"[telegram_bot] logged in as @{me.get('username', '?')} "
            f"allowed_users={sorted(self.allowed_user_ids)} watcher={self.enable_watcher}",
            file=sys.stderr,
            flush=True,
        )
        watcher_thread: threading.Thread | None = None
        if self.enable_watcher:
            try:
                self.autonomous_scheduler.recover()
            except Exception as exc:
                print(f"[telegram_bot] autonomous recover error: {exc}", file=sys.stderr, flush=True)
            self._watcher_stop.clear()
            watcher_thread = threading.Thread(target=self._watcher_loop, name="wagtail-watcher", daemon=True)
            watcher_thread.start()
        try:
            while True:
                try:
                    updates = self.api.get_updates(offset=offset, timeout=poll_timeout)
                    for upd in updates:
                        uid = upd.get("update_id")
                        if isinstance(uid, int):
                            offset = uid + 1
                        try:
                            self.handle_update(upd)
                        except Exception as exc:
                            print(f"[telegram_bot] update handling error: {exc}", file=sys.stderr, flush=True)
                except KeyboardInterrupt:
                    print("\n[telegram_bot] shutting down", file=sys.stderr, flush=True)
                    return
                except Exception as exc:
                    print(f"[telegram_bot] poll error: {exc}", file=sys.stderr, flush=True)
                    time.sleep(3.0)
        finally:
            self._watcher_stop.set()
            if watcher_thread is not None:
                watcher_thread.join(timeout=2.0)
            self._ops_executor.shutdown(wait=False)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Wagtail Telegram Bot Frontend")
    parser.add_argument("--bot-token-file", help="Path to file containing Telegram Bot token (0600)")
    parser.add_argument(
        "--allowed-user-ids",
        default=os.environ.get("WAGTAIL_TG_ALLOWED_USER_IDS", ""),
        help="Comma-separated Telegram owner numeric user IDs",
    )
    parser.add_argument("--state-dir", default=str(pathlib.Path.home() / ".local" / "state" / "wagtail-tg"))
    parser.add_argument("--cluster-dir", default=str(DEFAULT_CLUSTER_DIR))
    parser.add_argument("--hub-urls", default=None)
    parser.add_argument("--admin-token-file", default=None)
    parser.add_argument("--ca-cert", default=None)
    parser.add_argument("--llm-base-url", default=None)
    parser.add_argument("--llm-model", default=None)
    parser.add_argument("--max-calls", type=int, default=16)
    parser.add_argument(
        "--require-approval-for-named-tasks",
        action="store_true",
        help="Disable direct remote_shell/run_remote_task and require approval for all mutations",
    )
    parser.add_argument(
        "--enable-watcher",
        action="store_true",
        default=os.environ.get("WAGTAIL_ENABLE_WATCHER", "").strip().lower() in ("1", "true", "yes"),
        help="Enable background 0-LLM Unified Watcher loop and scheduled morning brief",
    )
    parser.add_argument("--watcher-tick-s", type=float, default=60.0)
    parser.add_argument("--brief-time", default=os.environ.get("WAGTAIL_BRIEF_TIME", "09:00"))
    parser.add_argument("--midday-time", default=os.environ.get("WAGTAIL_MIDDAY_TIME", "12:30"))
    parser.add_argument("--evening-time", default=os.environ.get("WAGTAIL_EVENING_TIME", "18:30"))
    parser.add_argument("--midday-min-score", type=int, default=int(os.environ.get("WAGTAIL_MIDDAY_MIN_SCORE", "82")))
    parser.add_argument("--quiet-start", default=os.environ.get("WAGTAIL_QUIET_START", "23:30"))
    parser.add_argument("--quiet-end", default=os.environ.get("WAGTAIL_QUIET_END", "08:00"))
    parser.add_argument(
        "--no-llm-polish",
        action="store_true",
        help="Send raw 0-LLM watcher alerts/briefs without resident LLM polishing",
    )
    parser.add_argument(
        "--channel-bridge-listen",
        default=os.environ.get("WAGTAIL_CHANNEL_BRIDGE_LISTEN", ""),
        help="Optional host:port to serve authenticated POST /api/v1/channel/turn for edge channels (e.g. WeChat)",
    )
    parser.add_argument(
        "--channel-bridge-token-file",
        default=os.environ.get("WAGTAIL_CHANNEL_BRIDGE_TOKEN_FILE", ""),
        help="File containing Bearer token for --channel-bridge-listen (0600)",
    )
    parser.add_argument("--channel-bridge-tls-cert", default=os.environ.get("WAGTAIL_CHANNEL_BRIDGE_TLS_CERT", ""))
    parser.add_argument("--channel-bridge-tls-key", default=os.environ.get("WAGTAIL_CHANNEL_BRIDGE_TLS_KEY", ""))
    args = parser.parse_args(argv)

    token = (
        load_token_file(args.bot_token_file)
        if args.bot_token_file
        else os.environ.get("WAGTAIL_TG_BOT_TOKEN", "").strip()
    )
    if not token:
        raise ValueError("Provide --bot-token-file or WAGTAIL_TG_BOT_TOKEN")
    allowed = {int(x.strip()) for x in args.allowed_user_ids.split(",") if x.strip()}
    if not allowed:
        raise ValueError("Provide --allowed-user-ids or WAGTAIL_TG_ALLOWED_USER_IDS")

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
        state_dir=args.state_dir,
        llm_profile=llm_profile,
        extra_system_prompt=TG_EXTRA_SYSTEM_PROMPT,
        allow_direct_named_tasks=not args.require_approval_for_named_tasks,
        max_calls=args.max_calls,
    )
    brain.watcher.brief_time = args.brief_time
    brain.watcher.midday_time = args.midday_time or None
    brain.watcher.evening_time = args.evening_time or None
    brain.watcher.midday_min_score = args.midday_min_score
    brain.watcher.quiet_start = args.quiet_start
    brain.watcher.quiet_end = args.quiet_end
    api = TelegramAPI(token)
    bot = WagtailTelegramBot(
        api,
        brain,
        allowed_user_ids=allowed,
        enable_watcher=args.enable_watcher,
        watcher_tick_s=args.watcher_tick_s,
        polish_notifications=not args.no_llm_polish,
    )
    bridge_server = None
    if (args.channel_bridge_listen or "").strip():
        from .weixin_channel_api import (
            ChannelBridgeServer,
            WeixinChannelBridgeHandler,
            WeixinOutboxRelay,
            make_brain_turn_handler,
            parse_bridge_listen,
        )

        bridge_token = (
            load_token_file(args.channel_bridge_token_file)
            if (args.channel_bridge_token_file or "").strip()
            else os.environ.get("WAGTAIL_CHANNEL_BRIDGE_TOKEN", "").strip()
        )
        if not bridge_token:
            raise ValueError("--channel-bridge-listen requires --channel-bridge-token-file or WAGTAIL_CHANNEL_BRIDGE_TOKEN")
        tls_cert = (args.channel_bridge_tls_cert or "").strip() or None
        tls_key = (args.channel_bridge_tls_key or "").strip() or None
        if bool(tls_cert) != bool(tls_key):
            raise ValueError("Provide both --channel-bridge-tls-cert and --channel-bridge-tls-key")
        b_host, b_port = parse_bridge_listen(args.channel_bridge_listen, has_tls=bool(tls_cert and tls_key))
        weixin_relay = WeixinOutboxRelay(
            bridge_token,
            queue_dir=brain.state_dir / "weixin_relay_outbox",
        )
        bot.weixin_outbox_relay = weixin_relay
        bridge_server = ChannelBridgeServer(
            WeixinChannelBridgeHandler(bridge_token, make_brain_turn_handler(brain)),
            host=b_host,
            port=b_port,
            tls_cert=tls_cert,
            tls_key=tls_key,
            extra_post_handlers={"/api/v1/channel/outbox/pull": weixin_relay.handle_http_pull},
        )
        bridge_server.start()
        print(
            f"[telegram_bot] channel bridge listening on {bridge_server.base_url}/api/v1/channel/turn",
            file=sys.stderr,
            flush=True,
        )

    try:
        bot.run_forever()
        return 0
    finally:
        if bridge_server is not None:
            bridge_server.close()
        brain.close()


if __name__ == "__main__":
    raise SystemExit(main())

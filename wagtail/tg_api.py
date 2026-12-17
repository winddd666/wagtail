"""Minimal stdlib Telegram Bot HTTP API client (secret-free error handling)."""
from __future__ import annotations

import json
import urllib.error
import urllib.request

TG_API_BASE = "https://api.telegram.org"


class TelegramAPI:
    """Minimal stdlib Telegram Bot API client with token-redacted errors."""

    def __init__(self, token: str, *, api_base: str = TG_API_BASE, timeout_s: float = 35.0):
        clean_tok = (token or "").strip()
        if not clean_tok:
            raise ValueError("Telegram bot token is required")
        self._token = clean_tok
        self._api_base = api_base.rstrip("/")
        self._timeout_s = float(timeout_s)

    def _call(self, method: str, payload: dict | None = None, *, timeout_s: float | None = None) -> dict:
        url = f"{self._api_base}/bot{self._token}/{method}"
        raw = json.dumps(payload or {}, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=raw,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout_s or self._timeout_s) as resp:
                data = json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            err_body = ""
            try:
                err_body = exc.read().decode("utf-8", errors="ignore")[:240]
            except OSError:
                pass
            raise RuntimeError(f"Telegram API {method} HTTP {exc.code}: {err_body}") from None
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            # Never leak self._token in error message
            msg = str(exc).replace(self._token, "<REDACTED>")
            raise RuntimeError(f"Telegram API {method} network error: {msg}") from None

        if not isinstance(data, dict) or not data.get("ok"):
            desc = str(data.get("description") if isinstance(data, dict) else data)[:240]
            raise RuntimeError(f"Telegram API {method} failed: {desc}")
        return data

    def get_me(self) -> dict:
        return self._call("getMe", {}, timeout_s=15.0).get("result") or {}

    def get_updates(self, *, offset: int | None = None, timeout: int = 25) -> list[dict]:
        payload: dict = {"timeout": int(timeout), "allowed_updates": ["message", "callback_query"]}
        if offset is not None:
            payload["offset"] = int(offset)
        return self._call("getUpdates", payload, timeout_s=float(timeout) + 10.0).get("result") or []

    def send_message(
        self,
        chat_id: int,
        text: str,
        *,
        reply_markup: dict | None = None,
        parse_mode: str | None = None,
        disable_notification: bool = False,
    ) -> dict:
        payload: dict = {"chat_id": int(chat_id), "text": text}
        if parse_mode:
            payload["parse_mode"] = parse_mode
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup
        if disable_notification:
            payload["disable_notification"] = True
        return self._call("sendMessage", payload, timeout_s=20.0).get("result") or {}

    def delete_message(self, chat_id: int, message_id: int) -> bool:
        try:
            self._call("deleteMessage", {"chat_id": int(chat_id), "message_id": int(message_id)}, timeout_s=10.0)
            return True
        except Exception:
            return False

    def edit_message_text(
        self,
        chat_id: int,
        message_id: int,
        text: str,
        *,
        reply_markup: dict | None = None,
        parse_mode: str | None = None,
    ) -> dict:
        payload: dict = {"chat_id": int(chat_id), "message_id": int(message_id), "text": text}
        if parse_mode:
            payload["parse_mode"] = parse_mode
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup
        return self._call("editMessageText", payload, timeout_s=20.0).get("result") or {}

    def send_chat_action(self, chat_id: int, action: str = "typing") -> None:
        try:
            self._call("sendChatAction", {"chat_id": int(chat_id), "action": action}, timeout_s=8.0)
        except Exception:
            pass

    def answer_callback_query(self, callback_query_id: str, text: str = "") -> None:
        payload = {"callback_query_id": callback_query_id}
        if text:
            payload["text"] = text[:180]
        try:
            self._call("answerCallbackQuery", payload, timeout_s=10.0)
        except Exception:
            pass

    def set_my_commands(self, commands: list[dict[str, str]]) -> bool:
        try:
            self._call("setMyCommands", {"commands": commands}, timeout_s=10.0)
            return True
        except Exception:
            return False


DEFAULT_BOT_COMMANDS: list[dict[str, str]] = [
    {"command": "tmux", "description": "查看主力机活跃 tmux 窗格或绑定窗格输出"},
    {"command": "bind", "description": "绑定当前对话到指定 tmux 窗格 (worker:target)"},
    {"command": "unbind", "description": "解除当前对话绑定的 tmux 窗格"},
    {"command": "send", "description": "向绑定窗格直接发送一行指令或 prompt"},
    {"command": "key", "description": "向绑定窗格发送按键（Enter / Escape / C-c / BTab 等）"},
    {"command": "watch", "description": "查看后台 0-LLM 雷达规则"},
    {"command": "tasks", "description": "查看自主任务面板与后台定时/轮询队列"},
    {"command": "brief", "description": "预览早报（支持 midday / evening）"},
    {"command": "drill", "description": "五机只读体检与运维会诊"},
    {"command": "sessions", "description": "查看活跃工作会话"},
    {"command": "sync", "description": "立即从开发机同步 Logical Session 进度"},
    {"command": "think", "description": "单轮升级聪明档模型思考"},
    {"command": "status", "description": "查看当前模型与会话状态"},
    {"command": "new", "description": "清空当前短对话上下文"},
    {"command": "help", "description": "查看可用命令与说明"},
]



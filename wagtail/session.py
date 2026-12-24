"""Readable Markdown memory store and durable JSONL/JSON session store with compaction."""
from __future__ import annotations

from datetime import datetime
import json
import os
import pathlib
import re
import threading
import time
from typing import Callable

from tool_registry import Parameter, Tool

_MAX_MEMORY_BYTES = 64 * 1024
_DEFAULT_PROFILE = (
    "# 个人工作环境档案\n\n"
    "- 核心拓扑：3 台公网 VPS（`vps-dmit` / `vps-hytron` / `vps-aliyun`，Tier-0 只读探针）+ "
    "`nju-beast`（RTX 5060 Ti Tier-2 算力机）+ `laptop-arch`（Tier-1 开发笔记本）。\n"
    "- 交互偏好：中文简洁回复；只以真实工具结果作答；变更操作必须先提议等待确认。\n"
)


def _atomic_write_text(path: pathlib.Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        fh.write(content)
    os.chmod(tmp, 0o600)
    os.replace(tmp, path)


class MemoryStore:
    """Transparent Markdown memory (`profile.md` + `facts.md`) injectable into prompts."""

    def __init__(self, state_dir: str | pathlib.Path):
        self.dir = pathlib.Path(state_dir) / "memory"
        self.dir.mkdir(parents=True, exist_ok=True)
        self.profile_path = self.dir / "profile.md"
        self.facts_path = self.dir / "facts.md"
        if not self.profile_path.exists():
            _atomic_write_text(self.profile_path, _DEFAULT_PROFILE)
        if not self.facts_path.exists():
            _atomic_write_text(self.facts_path, "# 长期事实记录\n\n")

    def read_all(self) -> str:
        parts = []
        for label, path in (("profile.md", self.profile_path), ("facts.md", self.facts_path)):
            if path.is_file():
                text = path.read_text(encoding="utf-8", errors="replace").strip()
                if text:
                    parts.append(f"## {label}\n{text}")
        return "\n\n".join(parts)

    def load_prompt_block(self, max_chars: int = 2400) -> str:
        text = self.read_all()
        if len(text) <= max_chars:
            return text
        return text[: max_chars - 24] + "\n…（长期记忆已按上限截选）"

    def append_fact(self, note: str, category: str = "general") -> str:
        clean_note = " ".join((note or "").split())
        if not clean_note:
            return "错误：记忆内容不能为空。"
        if len(clean_note) > 500:
            return "错误：单条记忆不能超过 500 字。"
        clean_cat = re.sub(r"[^A-Za-z0-9_\u4e00-\u9fff-]", "", (category or "general"))[:32] or "general"
        cur = self.facts_path.read_text(encoding="utf-8", errors="replace") if self.facts_path.is_file() else "# 长期事实记录\n\n"
        stamp = datetime.now().strftime("%Y-%m-%d")
        line = f"- [{stamp}] ({clean_cat}) {clean_note}\n"
        new_text = cur + ("" if cur.endswith("\n") else "\n") + line
        if len(new_text.encode("utf-8")) > _MAX_MEMORY_BYTES:
            return "错误：facts.md 已达 64 KiB 上限，请先精简旧条目。"
        _atomic_write_text(self.facts_path, new_text)
        return f"已记录长期记忆：{line.strip()}"

    def tools(self) -> list[Tool]:
        return [
            Tool(
                "memory_read",
                "读取当前持久化个人档案与长期记忆（profile.md 和 facts.md）。",
                {},
                self.read_all,
                concurrency="shared",
            ),
            Tool(
                "memory_append",
                "向 facts.md 追加一条经过确认的长期事实或用户偏好（勿存密钥或临时数据）。",
                {
                    "note": Parameter("精炼的一句话事实或偏好（<=500字）。"),
                    "category": Parameter("分类标签，如 cluster、preference、workflow。", required=False),
                },
                self.append_fact,
                concurrency="exclusive",
            ),
        ]


class SessionStore:
    """Separates append-only raw_events.jsonl from compacted model-facing state.json."""

    def __init__(self, state_dir: str | pathlib.Path):
        self.base = pathlib.Path(state_dir) / "sessions"
        self.base.mkdir(parents=True, exist_ok=True)
        self._locks_guard = threading.Lock()
        self._session_locks: dict[str, threading.Lock] = {}

    def _get_session_lock(self, session_id: str) -> threading.Lock:
        key = self._safe_id(session_id)
        with self._locks_guard:
            lock = self._session_locks.get(key)
            if lock is None:
                lock = threading.Lock()
                self._session_locks[key] = lock
            return lock

    def mutate(self, session_id: str, mutator: Callable[[dict], None]) -> dict:
        """Atomically load, mutate, and persist a session's state under a per-session lock."""
        with self._get_session_lock(session_id):
            state = self.load(session_id)
            mutator(state)
            self.save(state)
            return state

    @staticmethod
    def _safe_id(session_id: str) -> str:
        clean = re.sub(r"[^A-Za-z0-9._-]", "_", (session_id or "").strip())
        if not clean or clean in (".", ".."):
            raise ValueError("invalid session_id")
        return clean[:80]

    def _session_dir(self, session_id: str) -> pathlib.Path:
        d = self.base / self._safe_id(session_id)
        d.mkdir(parents=True, exist_ok=True)
        return d

    def load(self, session_id: str) -> dict:
        sdir = self._session_dir(session_id)
        state_file = sdir / "state.json"
        if state_file.is_file():
            try:
                data = json.loads(state_file.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    data.setdefault("session_id", self._safe_id(session_id))
                    data.setdefault("summary", "")
                    data.setdefault("recent_turns", [])
                    data.setdefault("pending_approval", None)
                    return data
            except (OSError, json.JSONDecodeError):
                pass
        return {
            "session_id": self._safe_id(session_id),
            "summary": "",
            "recent_turns": [],
            "pending_approval": None,
            "updated_at": time.time(),
        }

    def save(self, state: dict) -> None:
        sdir = self._session_dir(state["session_id"])
        state["updated_at"] = time.time()
        _atomic_write_text(sdir / "state.json", json.dumps(state, ensure_ascii=False, indent=2) + "\n")

    def append_raw_event(self, session_id: str, kind: str, payload: dict) -> None:
        sdir = self._session_dir(session_id)
        raw_path = sdir / "raw_events.jsonl"
        rec = {"ts": time.time(), "kind": kind, **payload}
        line = json.dumps(rec, ensure_ascii=False) + "\n"
        with raw_path.open("a", encoding="utf-8") as fh:
            fh.write(line)

    def read_raw_events(self, session_id: str) -> list[dict]:
        raw_path = self._session_dir(session_id) / "raw_events.jsonl"
        if not raw_path.is_file():
            return []
        return [json.loads(line) for line in raw_path.read_text(encoding="utf-8").splitlines() if line.strip()]

    @staticmethod
    def _clip_recent(content: str, budget: int) -> str:
        if len(content) <= budget:
            return content
        if budget == 0:
            return ""
        marker = "\n…（历史消息已缩略）…\n"
        if budget <= len(marker) + 1:
            marker = "…"
        available = budget - len(marker)
        head = (available + 1) // 2
        tail = available - head
        return content[:head] + marker + (content[-tail:] if tail else "")

    def compact_if_needed(self, state: dict, *, max_turns: int = 12, max_chars: int = 16000) -> bool:
        """Keep a bounded recent prompt; persist older material as a short summary."""
        if max_turns < 0 or max_chars < 0:
            raise ValueError("compaction limits must be nonnegative")
        turns = state.get("recent_turns") or []
        contents = [str(t.get("content", "")) for t in turns]
        if len(turns) <= max_turns and sum(map(len, contents)) <= max_chars:
            return False

        # Preserve the newest exchange (or just one entry at a one-entry cap).
        # If it fits, use no more than two additional messages from the contiguous
        # tail. If it does not, clip only that exchange, keeping short messages
        # whole and retaining both the beginning and end of oversized ones.
        least = min(2, len(turns), max_turns)
        start = len(turns) - least
        used = sum(len(text) for text in contents[start:])
        trimmed = 0
        if least and used > max_chars:
            kept = []
            remaining = max_chars
            slots = least
            for turn, content in sorted(
                zip(range(start, len(turns)), contents[start:]),
                key=lambda row: (len(row[1]), row[0]),
            ):
                allowance = min(len(content), remaining // slots)
                clipped = self._clip_recent(content, allowance)
                kept.append((turn, {**turns[turn], "content": clipped}))
                trimmed += int(clipped != content)
                remaining -= len(clipped)
                slots -= 1
            kept = [turn for _, turn in sorted(kept)]
        else:
            target = min(4, len(turns), max_turns)
            while start > 0 and len(turns) - start < target and used + len(contents[start - 1]) <= max_chars:
                start -= 1
                used += len(contents[start])
            kept = turns[start:]

        state["recent_turns"] = kept
        if start:
            digests = []
            for turn, content in zip(turns[:start], contents[:start]):
                role = "U" if turn.get("role") == "user" else "A"
                snippet = " ".join(content.split())[:140]
                digests.append(f"- {role}: {snippet}")
            prev = (state.get("summary") or "").strip()
            merged = (prev + "\n" if prev else "") + "\n".join(digests)
            state["summary"] = ("…\n" + merged[-3990:]) if len(merged) > 4000 else merged
        self.append_raw_event(
            state["session_id"],
            "compaction",
            {
                "folded_turns": start,
                "remaining_turns": len(kept),
                "trimmed_turns": trimmed,
            },
        )
        return True

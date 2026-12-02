"""Progressive lazy-loaded Skill store (skill_list / skill_load)."""
from __future__ import annotations

import json
import pathlib
import re

from tool_registry import Parameter, Tool

_SKILL_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")


def _parse_skill_meta(text: str, fallback_name: str) -> tuple[str, str]:
    name = fallback_name
    desc = ""
    if text.startswith("---\n"):
        end = text.find("\n---", 4)
        if end != -1:
            block = text[4:end]
            for line in block.splitlines():
                if line.startswith("name:"):
                    name = line.split(":", 1)[1].strip().strip("\"'") or fallback_name
                elif line.startswith("description:"):
                    desc = line.split(":", 1)[1].strip().strip("\"'")
    if not desc:
        for line in text.splitlines():
            clean = line.strip().lstrip("#").strip()
            if clean and not clean.startswith("---"):
                desc = clean[:120]
                break
    return name, desc


class SkillStore:
    """Lists skill summaries cheaply and loads full SKILL.md on demand."""

    def __init__(self, skills_dir: str | pathlib.Path):
        self.root = pathlib.Path(skills_dir).resolve()

    def _list(self) -> list[dict]:
        if not self.root.is_dir():
            return []
        items = []
        for entry in sorted(self.root.iterdir()):
            if entry.is_symlink() or not entry.is_dir() or not _SKILL_NAME_RE.fullmatch(entry.name):
                continue
            skill_md = entry / "SKILL.md"
            if skill_md.is_symlink() or not skill_md.is_file():
                continue
            text = skill_md.read_text(encoding="utf-8", errors="replace")
            name, desc = _parse_skill_meta(text, entry.name)
            items.append({"name": entry.name, "title": name, "description": desc})
        return items

    def list_json(self) -> str:
        return json.dumps({"skills": self._list()}, ensure_ascii=False)

    def load_skill(self, name: str) -> str:
        if not isinstance(name, str) or not _SKILL_NAME_RE.fullmatch(name.strip()):
            return "错误：非法 skill 名称。"
        clean = name.strip()
        skill_md = self.root / clean / "SKILL.md"
        if skill_md.is_symlink() or not skill_md.is_file():
            return f"错误：未找到 skill {clean!r}。"
        resolved = skill_md.resolve(strict=True)
        if self.root not in resolved.parents:
            return "错误：skill 路径越界。"
        return resolved.read_text(encoding="utf-8", errors="replace")

    def tools(self) -> list[Tool]:
        return [
            Tool(
                "skill_list",
                "列出可用的任务 Skill 目录与简短说明（不加载正文，节省上下文）。",
                {},
                self.list_json,
                concurrency="shared",
            ),
            Tool(
                "skill_load",
                "按精确名称按需加载某项 Skill 的 SKILL.md 操作指南。",
                {"name": Parameter("从 skill_list 获取的 skill 名称。")},
                self.load_skill,
                concurrency="shared",
            ),
        ]

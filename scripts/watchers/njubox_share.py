#!/usr/bin/env python3
"""Read-only Seafile / NJU Box public share-link watcher probe for Wagtail `script` watcher.

Usage:
    python3 njubox_share.py --token <share_token> [--base-url https://box.nju.edu.cn] [--max-depth 2]

Outputs JSON matching Wagtail's `script` watcher contract:
    {"items": [{"id": "...", "title": "...", "summary": "...", "url": "..."}]}
"""
from __future__ import annotations

import argparse
import json
import os
import urllib.parse
import urllib.request
from typing import Any


def fetch_dirents(base_url: str, token: str, path: str, timeout: float = 15.0) -> list[dict[str, Any]]:
    q = urllib.parse.urlencode({"path": path})
    url = f"{base_url.rstrip('/')}/api/v2.1/share-links/{urllib.parse.quote(token, safe='')}/dirents/?{q}"
    req = urllib.request.Request(url, headers={"User-Agent": "wagtail-njubox-probe/1.0", "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read().decode("utf-8", errors="replace")
    parsed = json.loads(raw)
    dirents = parsed.get("dirent_list") if isinstance(parsed, dict) else []
    return dirents if isinstance(dirents, list) else []


def walk_share(base_url: str, token: str, max_depth: int = 2) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    queue: list[tuple[str, int]] = [("/", 0)]
    seen_paths: set[str] = set()
    share_root = f"{base_url.rstrip('/')}/d/{urllib.parse.quote(token, safe='')}/"

    while queue:
        cur_path, depth = queue.pop(0)
        if cur_path in seen_paths:
            continue
        seen_paths.add(cur_path)
        for entry in fetch_dirents(base_url, token, cur_path):
            if not isinstance(entry, dict):
                continue
            is_dir = bool(entry.get("is_dir"))
            mtime = str(entry.get("last_modified") or "")
            if is_dir:
                fpath = str(entry.get("folder_path") or "")
                fname = str(entry.get("folder_name") or fpath).strip("/")
                if not fpath:
                    continue
                items.append({
                    "id": f"dir:{fpath}",
                    "title": f"新目录：{fpath.strip('/')}",
                    "summary": f"目录更新（{mtime}）" if mtime else fname,
                    "url": f"{share_root}?p={urllib.parse.quote(fpath)}",
                })
                if depth + 1 < max_depth:
                    queue.append((fpath, depth + 1))
            else:
                fpath = str(entry.get("file_path") or "")
                fname = str(entry.get("file_name") or fpath)
                size = int(entry.get("size") or 0)
                if not fpath:
                    continue
                size_kb = f"{size / 1024:.1f} KB" if size < 1024 * 1024 else f"{size / (1024 * 1024):.1f} MB"
                items.append({
                    "id": f"file:{fpath}:{mtime}",
                    "title": f"文件更新：{fpath.lstrip('/')}",
                    "summary": f"{fname}（{size_kb}，{mtime}）" if mtime else f"{fname}（{size_kb}）",
                    "url": f"{share_root}files/?p={urllib.parse.quote(fpath)}",
                })
    return items


def main() -> int:
    env_cfg: dict[str, Any] = {}
    raw_cfg = os.environ.get("WAGTAIL_RULE_CONFIG_JSON", "").strip()
    if raw_cfg:
        try:
            parsed = json.loads(raw_cfg)
            if isinstance(parsed, dict):
                env_cfg = parsed
        except Exception:
            pass
    parser = argparse.ArgumentParser(description="Seafile / NJU Box public share probe")
    parser.add_argument("--token", default=str(env_cfg.get("token") or ""), help="Seafile public share link token (from /d/<token>/)")
    parser.add_argument("--base-url", default=str(env_cfg.get("base_url") or "https://box.nju.edu.cn"), help="Seafile server base URL")
    parser.add_argument("--max-depth", type=int, default=int(env_cfg.get("max_depth") or 2), help="Directory recursion depth (default: 2)")
    args = parser.parse_args()
    if not args.token.strip():
        parser.error("--token (or config.token in WAGTAIL_RULE_CONFIG_JSON) is required")
    items = walk_share(args.base_url, args.token.strip(), max_depth=max(1, min(4, args.max_depth)))
    print(json.dumps({"items": items}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

"""Telegram HTML Markdown renderer and message chunker (zero business logic)."""
from __future__ import annotations

import html
import re
import unicodedata

TG_MAX_TEXT_LEN = 3900
TG_EXTRA_SYSTEM_PROMPT = (
    "当前输出渠道为 Telegram（手机与桌面通用）。禁止使用 Markdown 表格（| --- |），"
    "展示多条状态或对比信息时请改用简洁的分层短列表 + 行内代码，保持视觉清爽不折行。"
)

_FENCE_RE = re.compile(r"```([a-zA-Z0-9_+-]*)\n(.*?)```", re.DOTALL)
_INLINE_CODE_RE = re.compile(r"`([^`\n]+)`")
_LINK_RE = re.compile(r"\[([^\]]+)\]\((https?://[^\s)]+)\)")
_BOLD_RE = re.compile(r"\*\*(.+?)\*\*")
_STRIKE_RE = re.compile(r"~~(.+?)~~")
_ITALIC_RE = re.compile(r"(?<!\*)\*([^*\n]+)\*(?!\*)")
_HEADING_RE = re.compile(r"^#{1,6}\s+(.+)$")
_TABLE_SEP_RE = re.compile(r"^\s*\|?\s*:?-{2,}:?\s*(\|\s*:?-{2,}:?\s*)+\|?\s*$")


def _display_width(text: str) -> int:
    w = 0
    for ch in text:
        w += 2 if unicodedata.east_asian_width(ch) in ("W", "F") else 1
    return w


def _pad_cell(text: str, width: int) -> str:
    return text + (" " * max(0, width - _display_width(text)))


def _split_table_row(line: str) -> list[str]:
    stripped = line.strip()
    if stripped.startswith("|"):
        stripped = stripped[1:]
    if stripped.endswith("|"):
        stripped = stripped[:-1]
    return [cell.strip() for cell in stripped.split("|")]


def _format_table_block(headers: list[str], rows: list[list[str]], stash_fn) -> str:
    """Render Markdown tables as clean, mobile-friendly Telegram bullet cards."""
    ncols = max(len(headers), max((len(r) for r in rows), default=0))
    norm_headers = [re.sub(r"\*\*|`", "", h).strip() for h in headers] + [""] * (ncols - len(headers))
    norm_rows = [
        [re.sub(r"\*\*|`", "", c).strip() for c in r] + [""] * (ncols - len(r))
        for r in rows
    ]
    card_lines: list[str] = []
    for r in norm_rows:
        lead = html.escape(r[0]) if r else ""
        details = []
        for c in range(1, ncols):
            val = r[c]
            if not val:
                continue
            hdr = norm_headers[c]
            if hdr:
                details.append(f"{html.escape(hdr)}: <code>{html.escape(val)}</code>")
            else:
                details.append(f"<code>{html.escape(val)}</code>")
        if details:
            card_lines.append(f"• <b>{lead}</b> — {' · '.join(details)}")
        elif lead:
            card_lines.append(f"• <b>{lead}</b>")
    return stash_fn("\n".join(card_lines))


def _convert_markdown_tables(text: str, stash_fn) -> str:
    lines = text.splitlines()
    out: list[str] = []
    i = 0
    n = len(lines)
    while i < n:
        if i + 1 < n and "|" in lines[i] and _TABLE_SEP_RE.match(lines[i + 1]):
            start = i
            headers = _split_table_row(lines[i])
            i += 2
            rows: list[list[str]] = []
            while i < n and "|" in lines[i] and lines[i].strip():
                rows.append(_split_table_row(lines[i]))
                i += 1
            if headers and rows:
                out.append(_format_table_block(headers, rows, stash_fn))
            else:
                # A header-only block (including at a message boundary) is still text.
                out.extend(lines[start:i])
            continue
        out.append(lines[i])
        i += 1
    return "\n".join(out)


def markdown_to_telegram_html(text: str) -> str:
    """Convert common LLM Markdown into safe Telegram Bot API HTML."""
    raw = text or ""
    placeholders: list[str] = []

    def _stash(html_snippet: str) -> str:
        idx = len(placeholders)
        placeholders.append(html_snippet)
        return f"\x00TGPH{idx}\x00"

    # 1. Extract fenced code blocks first so inner markdown is untouched
    def _repl_fence(m: re.Match) -> str:
        lang = (m.group(1) or "").strip()
        code = html.escape(m.group(2).rstrip("\n"))
        if lang:
            return _stash(f'<pre><code class="language-{html.escape(lang, quote=True)}">{code}</code></pre>')
        return _stash(f"<pre>{code}</pre>")

    work = _FENCE_RE.sub(_repl_fence, raw)

    # 1b. Convert Markdown tables into aligned <pre> blocks or mobile-friendly bullet cards
    work = _convert_markdown_tables(work, _stash)

    # 2. Extract inline code spans
    def _repl_code(m: re.Match) -> str:
        return _stash(f"<code>{html.escape(m.group(1))}</code>")

    work = _INLINE_CODE_RE.sub(_repl_code, work)

    # 3. Extract markdown links before escaping HTML
    def _repl_link(m: re.Match) -> str:
        label = html.escape(m.group(1))
        href = html.escape(m.group(2), quote=True)
        return _stash(f'<a href="{href}">{label}</a>')

    work = _LINK_RE.sub(_repl_link, work)

    # 4. Escape remaining HTML entities
    work = html.escape(work)

    # 5. Line-level headings and blockquotes
    out_lines: list[str] = []
    for line in work.splitlines():
        hm = _HEADING_RE.match(line)
        if hm:
            out_lines.append(f"<b>{hm.group(1)}</b>")
        elif line.startswith("&gt; "):
            out_lines.append(f"<blockquote>{line[5:]}</blockquote>")
        else:
            out_lines.append(line)
    work = "\n".join(out_lines)

    # 6. Inline emphasis
    work = _BOLD_RE.sub(r"<b>\1</b>", work)
    work = _STRIKE_RE.sub(r"<s>\1</s>", work)
    work = _ITALIC_RE.sub(r"<i>\1</i>", work)

    # 7. Restore stashed HTML blocks
    for idx, snippet in enumerate(placeholders):
        work = work.replace(f"\x00TGPH{idx}\x00", snippet)
    return work


def chunk_telegram_text(text: str, max_len: int = TG_MAX_TEXT_LEN) -> list[str]:
    """Split long replies on line boundaries so each Telegram message stays <= max_len."""
    body = (text or "").strip()
    if not body:
        return ["(空回复)"]
    if len(body) <= max_len:
        return [body]
    chunks: list[str] = []
    cur: list[str] = []
    cur_len = 0
    for line in body.splitlines(keepends=True):
        if len(line) > max_len:
            if cur:
                chunks.append("".join(cur).rstrip())
                cur, cur_len = [], 0
            for i in range(0, len(line), max_len):
                chunks.append(line[i : i + max_len])
            continue
        if cur_len + len(line) > max_len and cur:
            chunks.append("".join(cur).rstrip())
            cur, cur_len = [], 0
        cur.append(line)
        cur_len += len(line)
    if cur:
        chunks.append("".join(cur).rstrip())
    return [c for c in chunks if c]



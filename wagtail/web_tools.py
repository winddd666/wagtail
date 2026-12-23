"""Pure-stdlib web retrieval (SSRF-guarded web_fetch & web_search) and audio ASR helpers.

Zero third-party Python dependencies (Python 3.11+ stdlib only):
1. ``web_fetch``: validates scheme + resolved IP on every redirect hop (blocking loopback,
   private, link-local, metadata, and CGNAT/Tailscale ranges), extracts clean readable text
   from HTML/Markdown/JSON/plain-text responses.
2. ``web_search``: supports SearXNG JSON (``WAGTAIL_SEARCH_URL``), Brave Search API
   (``BRAVE_SEARCH_API_KEY``), and zero-config DuckDuckGo HTML fallback.
3. ``transcribe_audio_file``: pure-stdlib multipart/form-data client compatible with OpenAI
   ``/v1/audio/transcriptions`` and self-hosted Whisper/FunASR HTTP gateways.
"""

from __future__ import annotations

from html.parser import HTMLParser
import http.client
import ipaddress
import json
import os
import pathlib
import re
import socket
import ssl
import urllib.error
import urllib.parse
import urllib.request
import uuid
from typing import Callable

from tool_registry import Parameter, Tool


DEFAULT_USER_AGENT = "WagtailAgent/3.3 (+https://github.com/winddd666/wagtail)"
MAX_WEB_FETCH_BYTES = 512 * 1024
MAX_WEB_REDIRECTS = 4
_CGNAT_NET = ipaddress.ip_network("100.64.0.0/10")


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: D401
        return None


def _is_forbidden_ip(ip_obj: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    if (
        ip_obj.is_private
        or ip_obj.is_loopback
        or ip_obj.is_link_local
        or ip_obj.is_multicast
        or ip_obj.is_reserved
        or ip_obj.is_unspecified
    ):
        return True
    if isinstance(ip_obj, ipaddress.IPv4Address) and ip_obj in _CGNAT_NET:
        return True
    if isinstance(ip_obj, ipaddress.IPv6Address) and ip_obj.ipv4_mapped is not None:
        return _is_forbidden_ip(ip_obj.ipv4_mapped)
    return False


def resolve_and_validate_public_http_url(
    url: str,
    *,
    resolver: Callable[[str, int], list] | None = None,
) -> tuple[str, str]:
    """Validate an HTTP(S) URL and return ``(clean_url, pinned_public_ip)`` to prevent DNS rebinding."""
    clean = (url or "").strip()
    parsed = urllib.parse.urlparse(clean)
    if parsed.scheme not in ("http", "https"):
        raise ValueError(f"unsupported URL scheme: {parsed.scheme!r} (only http/https allowed)")
    host = (parsed.hostname or "").strip()
    if not host:
        raise ValueError("URL missing hostname")
    if host.lower() in ("localhost", "localhost.localdomain") or host.lower().endswith(".local"):
        raise ValueError(f"refusing local hostname: {host!r}")
    port = parsed.port or (443 if parsed.scheme == "https" else 80)

    # Direct IP literal check first
    try:
        ip_literal = ipaddress.ip_address(host.strip("[]"))
        if _is_forbidden_ip(ip_literal):
            raise ValueError(f"refusing non-public IP address: {ip_literal}")
        return clean, str(ip_literal)
    except ValueError as exc:
        if "non-public" in str(exc):
            raise

    resolve_fn = resolver or (lambda h, p: socket.getaddrinfo(h, p, type=socket.SOCK_STREAM))
    try:
        infos = resolve_fn(host, port)
    except OSError as exc:
        raise ValueError(f"DNS resolution failed for {host!r}: {exc}") from None
    if not infos:
        raise ValueError(f"DNS returned no addresses for {host!r}")
    pinned_ip = ""
    for info in infos:
        addr = info[4][0]
        clean_addr = addr.split("%", 1)[0]
        ip_obj = ipaddress.ip_address(clean_addr)
        if _is_forbidden_ip(ip_obj):
            raise ValueError(f"refusing non-public resolved IP {ip_obj} for {host!r}")
        if not pinned_ip:
            pinned_ip = str(ip_obj)
    return clean, pinned_ip


def validate_public_http_url(
    url: str,
    *,
    resolver: Callable[[str, int], list] | None = None,
) -> str:
    """Validate an HTTP(S) URL and verify all resolved IPs are public (SSRF guard)."""
    clean, _ = resolve_and_validate_public_http_url(url, resolver=resolver)
    return clean


def _build_pinned_opener(pinned_ip: str) -> urllib.request.OpenerDirector:
    """Build a urllib opener that connects directly to ``pinned_ip`` while preserving Host/SNI."""

    class _PinnedHTTPConnection(http.client.HTTPConnection):
        def connect(self) -> None:
            self.sock = socket.create_connection((pinned_ip, self.port), self.timeout, self.source_address)

    class _PinnedHTTPSConnection(http.client.HTTPSConnection):
        def connect(self) -> None:
            raw_sock = socket.create_connection((pinned_ip, self.port), self.timeout, self.source_address)
            ctx = self._context or ssl.create_default_context()
            self.sock = ctx.wrap_socket(raw_sock, server_hostname=self.host)

    class _PinnedHTTPHandler(urllib.request.HTTPHandler):
        def http_open(self, req):
            return self.do_open(_PinnedHTTPConnection, req)

    class _PinnedHTTPSHandler(urllib.request.HTTPSHandler):
        def https_open(self, req):
            return self.do_open(_PinnedHTTPSConnection, req, context=ssl.create_default_context())

    return urllib.request.build_opener(
        urllib.request.ProxyHandler({}),
        _NoRedirectHandler(),
        _PinnedHTTPHandler(),
        _PinnedHTTPSHandler(),
    )


class _ReadableHTMLParser(HTMLParser):
    _SKIP_TAGS = frozenset({"script", "style", "noscript", "svg", "nav", "footer", "iframe"})
    _BLOCK_TAGS = frozenset({"p", "div", "br", "li", "h1", "h2", "h3", "h4", "h5", "h6", "tr", "pre", "blockquote"})

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._skip_depth = 0
        self._in_title = False
        self.title_parts: list[str] = []
        self.text_parts: list[str] = []

    def handle_starttag(self, tag: str, attrs) -> None:
        low = tag.lower()
        if low in self._SKIP_TAGS:
            self._skip_depth += 1
        elif low == "title":
            self._in_title = True
        elif low in self._BLOCK_TAGS and self._skip_depth == 0:
            self.text_parts.append("\n")

    def handle_endtag(self, tag: str) -> None:
        low = tag.lower()
        if low in self._SKIP_TAGS and self._skip_depth > 0:
            self._skip_depth -= 1
        elif low == "title":
            self._in_title = False
        elif low in self._BLOCK_TAGS and self._skip_depth == 0:
            self.text_parts.append("\n")

    def handle_data(self, data: str) -> None:
        if self._skip_depth > 0:
            return
        if self._in_title:
            self.title_parts.append(data)
        else:
            self.text_parts.append(data)


def extract_readable_html(html_text: str) -> tuple[str, str]:
    parser = _ReadableHTMLParser()
    parser.feed(html_text or "")
    parser.close()
    title = re.sub(r"\s+", " ", "".join(parser.title_parts)).strip()
    raw_body = "".join(parser.text_parts)
    lines = [re.sub(r"[ \t]+", " ", line).strip() for line in raw_body.splitlines()]
    compact = "\n".join(line for line in lines if line)
    return title, compact


def web_fetch(
    url: str,
    *,
    max_chars: int = 8000,
    timeout_s: float = 15.0,
    opener: urllib.request.OpenerDirector | None = None,
    resolver: Callable[[str, int], list] | None = None,
) -> dict:
    """Fetch a public HTTP(S) page safely with per-hop SSRF IP checks and DNS-rebinding pinning."""
    eff_limit = max(256, min(24000, int(max_chars or 8000)))
    cur_url, pinned_ip = resolve_and_validate_public_http_url(url, resolver=resolver)

    status = 0
    content_type = ""
    raw_bytes = b""
    for hop in range(MAX_WEB_REDIRECTS + 1):
        eff_opener = opener or _build_pinned_opener(pinned_ip)
        req = urllib.request.Request(
            cur_url,
            headers={"User-Agent": DEFAULT_USER_AGENT, "Accept": "text/html,text/plain,application/json,*/*;q=0.5"},
            method="GET",
        )
        try:
            with eff_opener.open(req, timeout=float(timeout_s)) as resp:
                status = int(getattr(resp, "status", 200))
                content_type = str(resp.headers.get("Content-Type") or "")
                raw_bytes = resp.read(MAX_WEB_FETCH_BYTES + 1)
                break
        except urllib.error.HTTPError as exc:
            if exc.code in (301, 302, 303, 307, 308) and hop < MAX_WEB_REDIRECTS:
                loc = exc.headers.get("Location")
                if not loc:
                    raise RuntimeError(f"HTTP {exc.code} redirect without Location header") from None
                next_url = urllib.parse.urljoin(cur_url, loc)
                cur_url, pinned_ip = resolve_and_validate_public_http_url(next_url, resolver=resolver)
                continue
            raise RuntimeError(f"web_fetch HTTP {exc.code} for {cur_url}") from None
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise RuntimeError(f"web_fetch network error: {exc}") from None

    truncated_bytes = len(raw_bytes) > MAX_WEB_FETCH_BYTES
    if truncated_bytes:
        raw_bytes = raw_bytes[:MAX_WEB_FETCH_BYTES]

    decoded = raw_bytes.decode("utf-8", errors="replace")
    title = ""
    low_ct = content_type.lower()
    if "html" in low_ct or (not low_ct and "<html" in decoded[:512].lower()):
        title, text = extract_readable_html(decoded)
    else:
        text = decoded.strip()

    truncated = truncated_bytes or len(text) > eff_limit
    if len(text) > eff_limit:
        text = text[:eff_limit].rstrip() + "\n...[truncated]"

    return {
        "ok": True,
        "url": cur_url,
        "status": status,
        "content_type": content_type,
        "title": title,
        "text": text,
        "truncated": truncated,
    }


class _DDGResultParser(HTMLParser):
    """Lightweight parser for DuckDuckGo HTML search result pages."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.results: list[dict] = []
        self._in_title_link = False
        self._in_snippet = False
        self._cur_url = ""
        self._cur_title: list[str] = []
        self._cur_snippet: list[str] = []

    def handle_starttag(self, tag: str, attrs) -> None:
        attr_map = dict(attrs)
        cls = str(attr_map.get("class") or "")
        if tag == "a" and "result__a" in cls:
            self._in_title_link = True
            self._cur_url = str(attr_map.get("href") or "")
            self._cur_title = []
        elif "result__snippet" in cls:
            self._in_snippet = True
            self._cur_snippet = []

    def handle_endtag(self, tag: str) -> None:
        if tag == "a" and self._in_title_link:
            self._in_title_link = False
            title = re.sub(r"\s+", " ", "".join(self._cur_title)).strip()
            url = self._unwrap_ddg_url(self._cur_url)
            if title and url:
                self.results.append({"title": title, "url": url, "snippet": ""})
        elif self._in_snippet and tag in ("a", "div", "span"):
            self._in_snippet = False
            snip = re.sub(r"\s+", " ", "".join(self._cur_snippet)).strip()
            if self.results and snip and not self.results[-1]["snippet"]:
                self.results[-1]["snippet"] = snip

    def handle_data(self, data: str) -> None:
        if self._in_title_link:
            self._cur_title.append(data)
        elif self._in_snippet:
            self._cur_snippet.append(data)

    @staticmethod
    def _unwrap_ddg_url(raw: str) -> str:
        parsed = urllib.parse.urlparse(raw)
        if "duckduckgo.com" in (parsed.hostname or "") and parsed.path.startswith("/l/"):
            qs = urllib.parse.parse_qs(parsed.query)
            if qs.get("uddg"):
                return qs["uddg"][0]
        return raw


def web_search(
    query: str,
    *,
    limit: int = 5,
    timeout_s: float = 12.0,
    search_url: str | None = None,
    brave_api_key: str | None = None,
    opener: urllib.request.OpenerDirector | None = None,
) -> dict:
    """Search the web via SearXNG JSON, Brave Search API, or DuckDuckGo HTML fallback."""
    q = (query or "").strip()
    if not q:
        raise ValueError("query must be non-empty")
    cap = max(1, min(10, int(limit or 5)))
    eff_opener = opener or urllib.request.build_opener()

    eff_searx = (search_url or os.environ.get("WAGTAIL_SEARCH_URL") or "").strip()
    if eff_searx:
        sep = "&" if "?" in eff_searx else "?"
        target = f"{eff_searx}{sep}format=json&q={urllib.parse.quote_plus(q)}"
        req = urllib.request.Request(target, headers={"User-Agent": DEFAULT_USER_AGENT}, method="GET")
        with eff_opener.open(req, timeout=float(timeout_s)) as resp:
            body = json.loads(resp.read().decode("utf-8"))
        items = [
            {
                "title": str(r.get("title") or "").strip(),
                "url": str(r.get("url") or "").strip(),
                "snippet": str(r.get("content") or r.get("snippet") or "").strip()[:300],
            }
            for r in (body.get("results") or [])[:cap]
            if isinstance(r, dict) and r.get("url")
        ]
        return {"ok": True, "provider": "searxng", "query": q, "results": items}

    eff_brave = (brave_api_key or os.environ.get("BRAVE_SEARCH_API_KEY") or "").strip()
    if eff_brave:
        target = f"https://api.search.brave.com/res/v1/web/search?q={urllib.parse.quote_plus(q)}&count={cap}"
        req = urllib.request.Request(
            target,
            headers={
                "User-Agent": DEFAULT_USER_AGENT,
                "Accept": "application/json",
                "X-Subscription-Token": eff_brave,
            },
            method="GET",
        )
        with eff_opener.open(req, timeout=float(timeout_s)) as resp:
            body = json.loads(resp.read().decode("utf-8"))
        web_results = ((body.get("web") or {}).get("results") or [])[:cap]
        items = [
            {
                "title": str(r.get("title") or "").strip(),
                "url": str(r.get("url") or "").strip(),
                "snippet": str(r.get("description") or "").strip()[:300],
            }
            for r in web_results
            if isinstance(r, dict) and r.get("url")
        ]
        return {"ok": True, "provider": "brave", "query": q, "results": items}

    # Zero-config DuckDuckGo HTML fallback
    form = urllib.parse.urlencode({"q": q}).encode("utf-8")
    req = urllib.request.Request(
        "https://html.duckduckgo.com/html/",
        data=form,
        headers={
            "User-Agent": DEFAULT_USER_AGENT,
            "Content-Type": "application/x-www-form-urlencoded",
        },
        method="POST",
    )
    with eff_opener.open(req, timeout=float(timeout_s)) as resp:
        html_body = resp.read(MAX_WEB_FETCH_BYTES).decode("utf-8", errors="replace")
    parser = _DDGResultParser()
    parser.feed(html_body)
    parser.close()
    return {"ok": True, "provider": "duckduckgo", "query": q, "results": parser.results[:cap]}


class WebTools:
    """Expose ``web_fetch`` and ``web_search`` to WagtailBrain."""

    def __init__(
        self,
        *,
        fetch_fn: Callable[..., dict] | None = None,
        search_fn: Callable[..., dict] | None = None,
    ):
        self._fetch_fn = fetch_fn or web_fetch
        self._search_fn = search_fn or web_search

    def _handle_fetch(self, url: str, max_chars: int = 8000) -> str:
        try:
            return json.dumps(self._fetch_fn(url, max_chars=max_chars), ensure_ascii=False)
        except Exception as exc:
            return json.dumps({"ok": False, "error": str(exc)[:240]}, ensure_ascii=False)

    def _handle_search(self, query: str, limit: int = 5) -> str:
        try:
            return json.dumps(self._search_fn(query, limit=limit), ensure_ascii=False)
        except Exception as exc:
            return json.dumps({"ok": False, "error": str(exc)[:240]}, ensure_ascii=False)

    def tools(self) -> list[Tool]:
        return [
            Tool(
                name="web_fetch",
                description=(
                    "Fetch a public HTTP(S) web page and return clean readable text (HTML stripped). "
                    "Blocks loopback/private/Tailscale/metadata IPs on every redirect hop."
                ),
                parameters={
                    "url": Parameter("Public http:// or https:// URL to fetch.", required=True),
                    "max_chars": Parameter("Max returned characters (default 8000).", kind="integer", required=False),
                },
                handler=self._handle_fetch,
                concurrency="shared",
            ),
            Tool(
                name="web_search",
                description=(
                    "Search the public web and return top results [{title, url, snippet}]. "
                    "Pair with web_fetch to read specific pages."
                ),
                parameters={
                    "query": Parameter("Search query string.", required=True),
                    "limit": Parameter("Max number of results (1..10, default 5).", kind="integer", required=False),
                },
                handler=self._handle_search,
                concurrency="shared",
            ),
        ]


# ----------------------------------------------------------------------
# Multipart Builder & Generic Audio ASR Client (Voice-to-Text)
# ----------------------------------------------------------------------


def encode_multipart_form_data(
    fields: dict[str, str],
    files: list[tuple[str, str, bytes, str]],
) -> tuple[bytes, str]:
    """Build a standard RFC 7578 ``multipart/form-data`` request body using stdlib only."""
    boundary = f"----WagtailBoundary{uuid.uuid4().hex}"
    parts: list[bytes] = []
    for key, val in fields.items():
        parts.append(f"--{boundary}\r\n".encode("ascii"))
        parts.append(f'Content-Disposition: form-data; name="{key}"\r\n\r\n'.encode("utf-8"))
        parts.append(str(val).encode("utf-8"))
        parts.append(b"\r\n")
    for field_name, filename, content, mime in files:
        safe_fn = filename.replace('"', "_").replace("\r", "").replace("\n", "")
        parts.append(f"--{boundary}\r\n".encode("ascii"))
        parts.append(
            f'Content-Disposition: form-data; name="{field_name}"; filename="{safe_fn}"\r\n'.encode("utf-8")
        )
        parts.append(f"Content-Type: {mime}\r\n\r\n".encode("ascii"))
        parts.append(content)
        parts.append(b"\r\n")
    parts.append(f"--{boundary}--\r\n".encode("ascii"))
    return b"".join(parts), f"multipart/form-data; boundary={boundary}"


def transcribe_audio_file(
    audio_path: str | pathlib.Path,
    *,
    asr_url: str | None = None,
    api_key: str | None = None,
    model: str | None = None,
    fallback_asr_url: str | None = None,
    fallback_api_key: str | None = None,
    fallback_model: str | None = None,
    timeout_s: float = 45.0,
    opener: urllib.request.OpenerDirector | None = None,
) -> str | None:
    """Transcribe a local audio file via an OpenAI-compatible or self-hosted ASR HTTP endpoint.

    Supports optional primary -> fallback failover via ``WAGTAIL_ASR_FALLBACK_URL``
    (and ``WAGTAIL_ASR_FALLBACK_API_KEY`` / ``WAGTAIL_ASR_FALLBACK_MODEL``).
    Returns ``None`` when ``WAGTAIL_ASR_URL`` (and ``asr_url``) is not configured.
    """
    eff_url = (asr_url or os.environ.get("WAGTAIL_ASR_URL") or "").strip()
    fb_url = (fallback_asr_url if fallback_asr_url is not None else (os.environ.get("WAGTAIL_ASR_FALLBACK_URL") or "")).strip()
    if not eff_url and not fb_url:
        return None
    p = pathlib.Path(audio_path)
    raw = p.read_bytes()
    if not raw:
        return ""
    eff_model = (model or os.environ.get("WAGTAIL_ASR_MODEL") or "whisper-1").strip()
    eff_key = (api_key if api_key is not None else (os.environ.get("WAGTAIL_ASR_API_KEY") or "")).strip()
    fb_model = (fallback_model or os.environ.get("WAGTAIL_ASR_FALLBACK_MODEL") or eff_model).strip()
    fb_key = (fallback_api_key if fallback_api_key is not None else (os.environ.get("WAGTAIL_ASR_FALLBACK_API_KEY") or "")).strip()
    ext = p.suffix.lower()
    mime = {
        ".ogg": "audio/ogg",
        ".oga": "audio/ogg",
        ".opus": "audio/opus",
        ".mp3": "audio/mpeg",
        ".wav": "audio/wav",
        ".m4a": "audio/mp4",
        ".silk": "application/octet-stream",
    }.get(ext, "application/octet-stream")
    eff_opener = opener or urllib.request.build_opener()

    def _call_endpoint(target_url: str, target_key: str, target_model: str) -> str:
        body, content_type = encode_multipart_form_data(
            {"model": target_model},
            [("file", p.name, raw, mime)],
        )
        headers = {"Content-Type": content_type, "User-Agent": DEFAULT_USER_AGENT}
        if target_key:
            headers["Authorization"] = f"Bearer {target_key}"
        req = urllib.request.Request(target_url, data=body, headers=headers, method="POST")
        with eff_opener.open(req, timeout=float(timeout_s)) as resp:
            resp_text = resp.read(256 * 1024).decode("utf-8", errors="replace").strip()
        if not resp_text:
            return ""
        try:
            parsed = json.loads(resp_text)
            if isinstance(parsed, dict):
                return str(parsed.get("text") or parsed.get("transcript") or parsed.get("result") or "").strip()
        except json.JSONDecodeError:
            pass
        return resp_text

    endpoints: list[tuple[str, str, str]] = []
    if eff_url:
        endpoints.append((eff_url, eff_key, eff_model))
    if fb_url and fb_url != eff_url:
        endpoints.append((fb_url, fb_key, fb_model))

    last_exc: Exception | None = None
    for idx, (u, k, m) in enumerate(endpoints):
        try:
            return _call_endpoint(u, k, m)
        except (urllib.error.URLError, TimeoutError, OSError, http.client.HTTPException) as exc:
            last_exc = exc
            if idx + 1 >= len(endpoints):
                raise
    assert last_exc is not None
    raise last_exc

"""Keep-Alive HTTP/HTTPS client and proxy resolution for PythonWorker."""
from __future__ import annotations

import http.client
import json
import os
import pathlib
import ssl
import threading
import time
import urllib.parse

from ..protocol import validate_server_url


def _resolve_http_proxy(scheme: str, host: str, proxy_url: str | None = None) -> tuple[str, int] | None:
    """Resolve an HTTP CONNECT proxy (host, port) for non-loopback HTTPS targets."""
    if scheme != "https":
        return None
    norm_host = host.strip().lower().strip("[]")
    if norm_host in ("127.0.0.1", "localhost", "::1"):
        return None
    no_proxy = os.environ.get("NO_PROXY") or os.environ.get("no_proxy") or ""
    for entry in (e.strip().lower() for e in no_proxy.split(",") if e.strip()):
        if entry == "*" or norm_host == entry or (entry.startswith(".") and norm_host.endswith(entry)):
            return None
    raw = proxy_url
    if raw is None:
        raw = (
            os.environ.get("HTTPS_PROXY")
            or os.environ.get("https_proxy")
            or os.environ.get("HTTP_PROXY")
            or os.environ.get("http_proxy")
            or ""
        ).strip()
    if not raw:
        return None
    parsed = urllib.parse.urlparse(raw if "://" in raw else f"http://{raw}")
    if parsed.scheme.lower() != "http" or not parsed.hostname:
        return None
    return parsed.hostname, int(parsed.port or 8080)


class PersistentHTTPClient:
    """Single-connection HTTP(S) Keep-Alive client with strict TLS, optional HTTP CONNECT proxy, and zero forks."""

    def __init__(
        self,
        base_url: str,
        *,
        timeout_s: float = 35.0,
        max_idle_s: float = 45.0,
        allow_insecure_http: bool = False,
        ca_cert: str | pathlib.Path | None = None,
        proxy_url: str | None = None,
    ):
        scheme, host, port, base_path = validate_server_url(base_url, allow_insecure_http=allow_insecure_http)
        self.scheme = scheme
        self.host = host
        self.port = port
        self.base_path = base_path
        self.timeout_s = timeout_s
        self.max_idle_s = float(max_idle_s)
        self._proxy = _resolve_http_proxy(scheme, host, proxy_url=proxy_url)
        if scheme == "https":
            self._ssl_ctx = ssl.create_default_context(cafile=str(ca_cert)) if ca_cert else ssl.create_default_context()
        else:
            self._ssl_ctx = None
        self._conn: http.client.HTTPConnection | None = None
        self._last_used_mono: float = 0.0
        self._lock = threading.Lock()

    def _connect(self, *, use_proxy: bool = True) -> http.client.HTTPConnection:
        if self.scheme == "https":
            if use_proxy and self._proxy is not None:
                proxy_host, proxy_port = self._proxy
                conn = http.client.HTTPSConnection(
                    proxy_host, proxy_port, timeout=self.timeout_s, context=self._ssl_ctx
                )
                conn.set_tunnel(self.host, self.port)
                return conn
            return http.client.HTTPSConnection(
                self.host, self.port, timeout=self.timeout_s, context=self._ssl_ctx
            )
        return http.client.HTTPConnection(self.host, self.port, timeout=self.timeout_s)

    def _drop_conn_locked(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass
            self._conn = None
        self._last_used_mono = 0.0

    def close(self) -> None:
        with self._lock:
            self._drop_conn_locked()

    def post_json(self, path: str, payload: dict, *, token: str) -> tuple[int, dict]:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        full_path = f"{self.base_path}{path}"
        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {token}",
            "Connection": "keep-alive",
        }
        with self._lock:
            if self._conn is not None and (
                self.max_idle_s <= 0 or (time.monotonic() - self._last_used_mono) > self.max_idle_s
            ):
                self._drop_conn_locked()
            last_err: Exception | None = None
            if self._proxy is not None:
                attempts = [True, True, False] if self._conn is not None else [True, False]
            else:
                attempts = [False, False]
            for use_proxy in attempts:
                if self._conn is None:
                    self._conn = self._connect(use_proxy=use_proxy)
                try:
                    self._conn.request("POST", full_path, body=body, headers=headers)
                    resp = self._conn.getresponse()
                    raw = resp.read()
                    self._last_used_mono = time.monotonic()
                    parsed = json.loads(raw.decode("utf-8")) if raw else {}
                    return resp.status, parsed
                except (http.client.HTTPException, OSError, TimeoutError, json.JSONDecodeError) as exc:
                    last_err = exc
                    self._drop_conn_locked()
            assert last_err is not None
            raise last_err



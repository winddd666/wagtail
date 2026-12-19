"""Stdlib Remote MCP (Streamable HTTP) + OAuth 2.0 (PKCE) + HITL approval web gateway."""
from __future__ import annotations

import argparse
import base64
from http import HTTPStatus
import http.cookies
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hashlib
import hmac
import html
import json
import mimetypes
import os
import pathlib
import re
import secrets
import sys
import threading
import time
import urllib.parse

from tool_registry import Parameter, Tool, ToolRegistry

from .calendar_tools import configured_calendar_tools
from .core_state import WagtailCoreStore
from .core_tools import CoreStateTools
from .hub_tools import DEFAULT_CLUSTER_DIR, HubClient, MultiMachineTools
from .mcp_events import MCPEventStore
from .watcher import WatchStore
from .protocol import (
    APPROVAL_TTL_S,
    MAX_BODY_BYTES,
    MAX_TRANSFER_CHUNK_BYTES,
    MAX_TRANSFER_FILE_BYTES,
    generate_token,
    hash_token,
    load_token_file,
    write_token_file,
)

SUPPORTED_MCP_VERSIONS = ("2026-07-28", "2025-06-18", "2025-03-26", "2024-11-05")
DEFAULT_MCP_VERSION = "2025-06-18"
SUPPORTED_SCOPES = ("mcp:tools",)
MAX_CLIENTS = 64
MAX_SESSIONS = 256
AUTH_CODE_TTL_S = 300
ACCESS_TOKEN_TTL_S = 3600
REFRESH_TOKEN_TTL_S = 30 * 24 * 3600
OWNER_SESSION_TTL_S = 30 * 24 * 3600
OWNER_COOKIE_NAME = "wagtail_owner_session"
MAX_OWNER_SESSIONS = 32
CSRF_TTL_S = 600
PBKDF2_ITERS = 200_000
MAX_PASSPHRASE_FAILURES = 5
PASSPHRASE_LOCKOUT_S = 60.0

_DARK_CSS = """
  body { font-family: ui-sans-serif, system-ui, -apple-system, sans-serif; margin: 32px auto;
         max-width: 560px; padding: 0 16px; background: #0f172a; color: #e2e8f0; line-height: 1.5; }
  .card { background: #1e293b; border: 1px solid #334155; border-radius: 10px; padding: 22px; }
  h1 { font-size: 19px; margin: 0 0 12px; color: #f8fafc; }
  .meta { background: #0f172a; border: 1px solid #334155; border-radius: 6px; padding: 12px;
          font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 13px; margin: 12px 0; }
  .err { background: #450a0a; border: 1px solid #991b1b; color: #fecaca; padding: 10px 12px;
         border-radius: 6px; margin-bottom: 12px; font-size: 14px; }
  .ok { background: #052e16; border: 1px solid #166534; color: #bbf7d0; padding: 10px 12px;
        border-radius: 6px; margin-bottom: 12px; font-size: 14px; }
  label { display: block; font-size: 13px; color: #cbd5e1; margin-bottom: 6px; }
  input[type=password] { width: 100%; box-sizing: border-box; padding: 10px; border-radius: 6px;
                         border: 1px solid #475569; background: #0f172a; color: #f8fafc; margin-bottom: 14px; }
  .actions { display: flex; gap: 10px; }
  button { flex: 1; padding: 10px 14px; border: 0; border-radius: 6px; font-weight: 600; cursor: pointer; }
  .btn-approve { background: #2563eb; color: #fff; }
  .btn-deny { background: #334155; color: #e2e8f0; }
  .btn-reject { background: #dc2626; color: #fff; }
  code { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; color: #93c5fd; }
"""


def _write_json_0600(path: pathlib.Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    raw = json.dumps(data, ensure_ascii=False, indent=2) + "\n"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(raw)
        os.chmod(tmp, 0o600)
        os.replace(tmp, path)
        os.chmod(path, 0o600)
    except Exception:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def _hash_passphrase(passphrase: str) -> str:
    salt = secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac("sha256", passphrase.encode("utf-8"), salt, PBKDF2_ITERS)
    s_b64 = base64.urlsafe_b64encode(salt).decode("ascii")
    h_b64 = base64.urlsafe_b64encode(digest).decode("ascii")
    return f"pbkdf2_sha256${PBKDF2_ITERS}${s_b64}${h_b64}"


def _verify_passphrase_hash(passphrase: str, encoded: str) -> bool:
    if not passphrase or not encoded:
        return False
    parts = encoded.split("$")
    if len(parts) != 4 or parts[0] != "pbkdf2_sha256":
        return False
    try:
        iters = int(parts[1])
        salt = base64.urlsafe_b64decode(parts[2].encode("ascii"))
        expected = base64.urlsafe_b64decode(parts[3].encode("ascii"))
    except Exception:
        return False
    actual = hashlib.pbkdf2_hmac("sha256", passphrase.encode("utf-8"), salt, iters)
    return hmac.compare_digest(actual, expected)


def _is_valid_redirect_uri(uri: str) -> bool:
    if not isinstance(uri, str) or not uri or len(uri) > 2048 or any(ch.isspace() for ch in uri):
        return False
    parsed = urllib.parse.urlparse(uri)
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").lower()
    if parsed.fragment:
        return False
    if scheme == "https" and host:
        return True
    if scheme == "http" and host in ("127.0.0.1", "localhost", "::1"):
        return True
    return False


def _pkce_s256(verifier: str) -> str:
    digest = hashlib.sha256(verifier.encode("ascii")).digest()
    return base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")


def _append_query_params(url: str, params: dict[str, str]) -> str:
    parsed = urllib.parse.urlparse(url)
    existing = urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
    merged = [(k, v) for k, v in existing if k not in params] + list(params.items())
    new_query = urllib.parse.urlencode(merged)
    return urllib.parse.urlunparse(parsed._replace(query=new_query))


def _mcp_tool_annotations(tool_concurrency: str) -> dict[str, bool]:
    readonly = tool_concurrency == "shared"
    return {
        "readOnlyHint": readonly,
        "destructiveHint": False,
        "idempotentHint": readonly,
        "openWorldHint": False,
    }


class OAuthStore:
    """Thread-safe OAuth 2.0 DCR + PKCE authorization server + token store."""

    def __init__(
        self,
        *,
        state_dir: str | pathlib.Path | None = None,
        passphrase: str | None = None,
    ):
        self._lock = threading.Lock()
        self.state_dir = pathlib.Path(state_dir) if state_dir else None
        if self.state_dir is not None:
            self.state_dir.mkdir(parents=True, exist_ok=True)
            os.chmod(self.state_dir, 0o700)

        self._passphrase_hash = self._init_passphrase_hash(passphrase)
        self._failed_attempts = 0
        self._lockout_until = 0.0

        self._clients: dict[str, dict] = {}
        self._access_tokens: dict[str, dict] = {}
        self._refresh_tokens: dict[str, dict] = {}
        self._owner_sessions: dict[str, dict] = {}
        self._auth_codes: dict[str, dict] = {}
        self._csrf_nonces: dict[str, dict] = {}
        self._load_state()

    def _init_passphrase_hash(self, explicit_passphrase: str | None) -> str:
        if explicit_passphrase is not None:
            encoded = _hash_passphrase(explicit_passphrase)
            if self.state_dir is not None:
                write_token_file(self.state_dir / "owner_passphrase.hash", encoded)
            return encoded

        if self.state_dir is not None:
            hash_path = self.state_dir / "owner_passphrase.hash"
            if hash_path.is_file():
                return load_token_file(hash_path)
            raw_path = self.state_dir / "owner.passphrase"
            if raw_path.is_file():
                secret = load_token_file(raw_path)
            else:
                secret = secrets.token_urlsafe(24)
                write_token_file(raw_path, secret)
            encoded = _hash_passphrase(secret)
            write_token_file(hash_path, encoded)
            return encoded

        return _hash_passphrase(secrets.token_urlsafe(24))

    def _state_path(self) -> pathlib.Path | None:
        if self.state_dir is None:
            return None
        return self.state_dir / "oauth_state.json"

    def _load_state(self) -> None:
        path = self._state_path()
        if path is None or not path.is_file():
            return
        raw = json.loads(path.read_text(encoding="utf-8"))
        now = time.time()
        clients = raw.get("clients")
        if isinstance(clients, dict):
            self._clients = {k: v for k, v in clients.items() if isinstance(v, dict)}
        access = raw.get("access_tokens")
        if isinstance(access, dict):
            self._access_tokens = {
                k: v for k, v in access.items()
                if isinstance(v, dict) and float(v.get("expires_at", 0)) > now
            }
        refresh = raw.get("refresh_tokens")
        if isinstance(refresh, dict):
            self._refresh_tokens = {
                k: v for k, v in refresh.items()
                if isinstance(v, dict) and float(v.get("expires_at", 0)) > now
            }
        sessions = raw.get("owner_sessions")
        if isinstance(sessions, dict):
            self._owner_sessions = {
                k: v for k, v in sessions.items()
                if isinstance(v, dict) and float(v.get("expires_at", 0)) > now
            }

    def _save_state_locked(self) -> None:
        path = self._state_path()
        if path is None:
            return
        payload = {
            "clients": self._clients,
            "access_tokens": self._access_tokens,
            "refresh_tokens": self._refresh_tokens,
            "owner_sessions": self._owner_sessions,
        }
        _write_json_0600(path, payload)

    def _prune_locked(self) -> None:
        now = time.time()
        self._access_tokens = {
            k: v for k, v in self._access_tokens.items() if float(v.get("expires_at", 0)) > now
        }
        self._refresh_tokens = {
            k: v for k, v in self._refresh_tokens.items() if float(v.get("expires_at", 0)) > now
        }
        self._owner_sessions = {
            k: v for k, v in self._owner_sessions.items() if float(v.get("expires_at", 0)) > now
        }
        self._auth_codes = {
            k: v for k, v in self._auth_codes.items() if float(v.get("expires_at", 0)) > now
        }
        self._csrf_nonces = {
            k: v for k, v in self._csrf_nonces.items() if float(v.get("expires_at", 0)) > now
        }
        while len(self._clients) > MAX_CLIENTS:
            oldest = next(iter(self._clients))
            self._clients.pop(oldest, None)
        while len(self._owner_sessions) > MAX_OWNER_SESSIONS:
            oldest = next(iter(self._owner_sessions))
            self._owner_sessions.pop(oldest, None)

    def create_owner_session(self) -> str:
        raw_token = generate_token()
        shash = hash_token(raw_token)
        with self._lock:
            self._owner_sessions[shash] = {"expires_at": time.time() + OWNER_SESSION_TTL_S}
            self._prune_locked()
            self._save_state_locked()
        return raw_token

    def verify_owner_session(self, token: str) -> bool:
        if not token:
            return False
        shash = hash_token(token)
        now = time.time()
        with self._lock:
            self._prune_locked()
            rec = self._owner_sessions.get(shash)
            return bool(rec and float(rec.get("expires_at", 0)) > now)

    def verify_owner_passphrase(self, passphrase: str) -> tuple[bool, int | None]:
        """Return (ok, lockout_remaining_s)."""
        now_mono = time.monotonic()
        with self._lock:
            if now_mono < self._lockout_until:
                return False, max(1, int(self._lockout_until - now_mono) + 1)
            hash_snapshot = self._passphrase_hash

        matched = _verify_passphrase_hash(passphrase, hash_snapshot)
        with self._lock:
            if matched:
                self._failed_attempts = 0
                self._lockout_until = 0.0
                return True, None
            self._failed_attempts += 1
            if self._failed_attempts >= MAX_PASSPHRASE_FAILURES:
                self._failed_attempts = 0
                self._lockout_until = time.monotonic() + PASSPHRASE_LOCKOUT_S
                return False, int(PASSPHRASE_LOCKOUT_S)
            return False, None

    def create_csrf_nonce(self, kind: str, target: str = "") -> str:
        nonce = secrets.token_urlsafe(24)
        with self._lock:
            self._prune_locked()
            if len(self._csrf_nonces) >= 256:
                oldest = next(iter(self._csrf_nonces))
                self._csrf_nonces.pop(oldest, None)
            self._csrf_nonces[nonce] = {
                "kind": kind,
                "target": target,
                "expires_at": time.time() + CSRF_TTL_S,
            }
        return nonce

    def consume_csrf_nonce(self, nonce: str, kind: str, target: str = "") -> bool:
        if not nonce:
            return False
        with self._lock:
            self._prune_locked()
            rec = self._csrf_nonces.pop(nonce, None)
        if not rec:
            return False
        return rec.get("kind") == kind and rec.get("target", "") == target

    def register_client(self, payload: dict) -> tuple[int, dict]:
        if not isinstance(payload, dict):
            return 400, {"error": "invalid_client_metadata", "error_description": "body must be JSON object"}
        redirect_uris = payload.get("redirect_uris")
        if (
            not isinstance(redirect_uris, list)
            or not redirect_uris
            or len(redirect_uris) > 16
            or not all(_is_valid_redirect_uri(u) for u in redirect_uris)
        ):
            return 400, {
                "error": "invalid_redirect_uri",
                "error_description": "redirect_uris must be a non-empty list of https or loopback http URLs",
            }

        auth_method = payload.get("token_endpoint_auth_method", "client_secret_basic")
        if auth_method not in ("none", "client_secret_post", "client_secret_basic"):
            return 400, {
                "error": "invalid_client_metadata",
                "error_description": "unsupported token_endpoint_auth_method",
            }

        client_name = str(payload.get("client_name") or "mcp-client")[:128]
        scope = str(payload.get("scope") or "mcp:tools")[:128]
        client_id = "mcpc-" + secrets.token_urlsafe(18)
        client_secret = generate_token() if auth_method != "none" else None
        created_at = int(time.time())

        record = {
            "client_id": client_id,
            "client_name": client_name,
            "redirect_uris": list(redirect_uris),
            "token_endpoint_auth_method": auth_method,
            "grant_types": ["authorization_code", "refresh_token"],
            "response_types": ["code"],
            "scope": scope,
            "created_at": created_at,
        }
        if client_secret is not None:
            record["client_secret_hash"] = hash_token(client_secret)

        with self._lock:
            self._clients[client_id] = record
            self._prune_locked()
            self._save_state_locked()

        resp = {
            "client_id": client_id,
            "client_id_issued_at": created_at,
            "client_name": client_name,
            "redirect_uris": list(redirect_uris),
            "token_endpoint_auth_method": auth_method,
            "grant_types": ["authorization_code", "refresh_token"],
            "response_types": ["code"],
            "scope": scope,
        }
        if client_secret is not None:
            resp["client_secret"] = client_secret
            resp["client_secret_expires_at"] = 0
        return 201, resp

    def validate_authorize_request(self, params: dict[str, str]) -> tuple[dict | None, str | None]:
        client_id = (params.get("client_id") or "").strip()
        redirect_uri = (params.get("redirect_uri") or "").strip()
        response_type = (params.get("response_type") or "").strip()
        code_challenge = (params.get("code_challenge") or "").strip()
        code_challenge_method = (params.get("code_challenge_method") or "").strip()

        with self._lock:
            client = self._clients.get(client_id)
        if not client:
            return None, "未知或未注册的 client_id"
        if redirect_uri not in (client.get("redirect_uris") or []):
            return None, "redirect_uri 与客户端注册信息不匹配"
        if response_type != "code":
            return None, "仅支持 response_type=code"
        if code_challenge_method != "S256" or not code_challenge or len(code_challenge) < 32:
            return None, "必须提供有效的 PKCE S256 code_challenge"
        return client, None

    def issue_auth_code(
        self,
        *,
        client_id: str,
        redirect_uri: str,
        code_challenge: str,
        scope: str,
        resource: str,
    ) -> str:
        code = secrets.token_urlsafe(32)
        with self._lock:
            self._prune_locked()
            self._auth_codes[code] = {
                "client_id": client_id,
                "redirect_uri": redirect_uri,
                "code_challenge": code_challenge,
                "scope": scope or "mcp:tools",
                "resource": resource,
                "expires_at": time.time() + AUTH_CODE_TTL_S,
            }
        return code

    def _authenticate_client(
        self,
        params: dict[str, str],
        basic_creds: tuple[str, str] | None,
    ) -> tuple[dict | None, dict | None]:
        client_id = basic_creds[0] if basic_creds else (params.get("client_id") or "").strip()
        client_secret = basic_creds[1] if basic_creds else (params.get("client_secret") or "").strip()
        if not client_id:
            return None, {"error": "invalid_client", "error_description": "missing client_id"}

        with self._lock:
            client = self._clients.get(client_id)
        if not client:
            return None, {"error": "invalid_client", "error_description": "unknown client_id"}

        expected_method = client.get("token_endpoint_auth_method", "none")
        secret_hash = client.get("client_secret_hash", "")
        if expected_method == "none":
            return client, None
        if expected_method == "client_secret_basic" and basic_creds is None:
            return None, {"error": "invalid_client", "error_description": "HTTP Basic client auth required"}
        if not client_secret or not hmac.compare_digest(hash_token(client_secret), secret_hash):
            return None, {"error": "invalid_client", "error_description": "invalid client credentials"}
        return client, None

    def _issue_tokens_locked(self, *, client_id: str, scope: str, resource: str) -> dict:
        now = time.time()
        access_tok = generate_token()
        refresh_tok = generate_token()
        self._access_tokens[hash_token(access_tok)] = {
            "client_id": client_id,
            "scope": scope or "mcp:tools",
            "resource": resource,
            "expires_at": now + ACCESS_TOKEN_TTL_S,
        }
        self._refresh_tokens[hash_token(refresh_tok)] = {
            "client_id": client_id,
            "scope": scope or "mcp:tools",
            "resource": resource,
            "expires_at": now + REFRESH_TOKEN_TTL_S,
        }
        self._prune_locked()
        self._save_state_locked()
        return {
            "access_token": access_tok,
            "token_type": "Bearer",
            "expires_in": ACCESS_TOKEN_TTL_S,
            "refresh_token": refresh_tok,
            "scope": scope or "mcp:tools",
        }

    def exchange_token(
        self,
        params: dict[str, str],
        basic_creds: tuple[str, str] | None,
    ) -> tuple[int, dict]:
        client, err = self._authenticate_client(params, basic_creds)
        if err is not None or client is None:
            return 401, err or {"error": "invalid_client"}

        grant_type = (params.get("grant_type") or "").strip()
        if grant_type == "authorization_code":
            code = (params.get("code") or "").strip()
            redirect_uri = (params.get("redirect_uri") or "").strip()
            code_verifier = (params.get("code_verifier") or "").strip()
            if not code or not redirect_uri or not code_verifier:
                return 400, {"error": "invalid_request", "error_description": "missing code, redirect_uri, or code_verifier"}
            with self._lock:
                self._prune_locked()
                rec = self._auth_codes.pop(code, None)
            if not rec or float(rec.get("expires_at", 0)) <= time.time():
                return 400, {"error": "invalid_grant", "error_description": "invalid or expired authorization code"}
            if rec["client_id"] != client["client_id"] or rec["redirect_uri"] != redirect_uri:
                return 400, {"error": "invalid_grant", "error_description": "client_id or redirect_uri mismatch"}
            if not (43 <= len(code_verifier) <= 128):
                return 400, {"error": "invalid_grant", "error_description": "invalid PKCE code_verifier length"}
            try:
                computed = _pkce_s256(code_verifier)
            except UnicodeEncodeError:
                return 400, {"error": "invalid_grant", "error_description": "non-ASCII code_verifier"}
            if not hmac.compare_digest(computed, rec["code_challenge"]):
                return 400, {"error": "invalid_grant", "error_description": "PKCE verification failed"}
            with self._lock:
                tokens = self._issue_tokens_locked(
                    client_id=client["client_id"],
                    scope=rec["scope"],
                    resource=rec["resource"],
                )
            return 200, tokens

        if grant_type == "refresh_token":
            rtok = (params.get("refresh_token") or "").strip()
            if not rtok:
                return 400, {"error": "invalid_request", "error_description": "missing refresh_token"}
            rhash = hash_token(rtok)
            with self._lock:
                self._prune_locked()
                rec = self._refresh_tokens.get(rhash)
                if not rec or float(rec.get("expires_at", 0)) <= time.time():
                    return 400, {"error": "invalid_grant", "error_description": "invalid or expired refresh_token"}
                if rec.get("client_id") != client["client_id"]:
                    return 400, {"error": "invalid_grant", "error_description": "refresh_token client mismatch"}
                self._refresh_tokens.pop(rhash, None)
                tokens = self._issue_tokens_locked(
                    client_id=client["client_id"],
                    scope=rec.get("scope", "mcp:tools"),
                    resource=rec.get("resource", ""),
                )
            return 200, tokens

        return 400, {"error": "unsupported_grant_type", "error_description": f"unsupported grant_type: {grant_type}"}

    def authenticate_access_token(self, token: str) -> dict | None:
        if not token:
            return None
        thash = hash_token(token)
        with self._lock:
            self._prune_locked()
            rec = self._access_tokens.get(thash)
            return dict(rec) if rec else None


class MCPGatewayState:
    """Shared state for MCP sessions, pending out-of-band human approvals, and OAuth."""

    def __init__(
        self,
        hub: HubClient,
        *,
        public_url: str,
        state_dir: str | pathlib.Path | None = None,
        core_state_dir: str | pathlib.Path | None = None,
        export_dir: str | pathlib.Path | None = None,
        passphrase: str | None = None,
        allow_direct_named_tasks: bool = True,
        verbose: bool = False,
    ):
        self.hub = hub
        self.public_url = public_url.rstrip("/")
        self.allow_direct_named_tasks = bool(allow_direct_named_tasks)
        self.verbose = bool(verbose)
        self.oauth = OAuthStore(state_dir=state_dir, passphrase=passphrase)
        self.events = MCPEventStore(state_dir=state_dir, verbose=self.verbose)
        resolved_core_dir = core_state_dir if core_state_dir is not None else state_dir
        self.core_state_dir = pathlib.Path(resolved_core_dir) if resolved_core_dir is not None else None
        self.core_store = WagtailCoreStore(resolved_core_dir)
        self.export_dir = (
            pathlib.Path(export_dir)
            if export_dir is not None
            else (pathlib.Path(resolved_core_dir) / "markdown-view" if resolved_core_dir is not None else None)
        )
        self.stop_event = threading.Event()
        self._lock = threading.Lock()
        self._sessions: dict[str, float] = {}
        self._session_bindings: dict[str, str] = {}
        self._pending_approvals: dict[str, dict] = {}
        self._download_links: dict[str, dict] = {}
        self._calendar_tools = configured_calendar_tools()
        self._tool_specs = self._build_tool_specs()

    def _prune_download_links_locked(self) -> None:
        now = time.time()
        self._download_links = {
            tok: rec
            for tok, rec in self._download_links.items()
            if float(rec.get("expires_at", 0)) > now
            and not rec.get("revoked")
            and int(rec.get("downloads_used", 0)) < int(rec.get("max_downloads", 1))
        }

    def _link_create(
        self,
        worker_id: str,
        path: str,
        ttl_s: int = 900,
        max_downloads: int = 1,
        filename: str | None = None,
    ) -> str:
        wid = (worker_id or "").strip()
        clean_path = (path or "").strip()
        if not wid or not clean_path:
            return "错误：link_create 必须提供非空 worker_id 与 path。"
        eff_ttl = max(10, min(86400, int(ttl_s)))
        eff_max = max(1, min(20, int(max_downloads)))

        try:
            probe = self.hub.run_readonly_task(
                wid,
                "file_chunk_read",
                {"path": clean_path, "offset": 0, "max_bytes": 1},
            )
        except Exception as exc:
            return f"错误：{exc}"
        if probe.get("status") != "completed":
            return f"错误：预检文件失败：{probe.get('error') or probe.get('status')}"
        p_res = probe.get("result") or {}
        total_size = int(p_res.get("total_size", 0))
        if total_size > MAX_TRANSFER_FILE_BYTES:
            return f"错误：文件大小 {total_size} 字节超过上限 {MAX_TRANSFER_FILE_BYTES} 字节。"

        raw_name = (filename or p_res.get("filename") or pathlib.PurePosixPath(clean_path).name or "download.bin").strip()
        safe_name = re.sub(r'[\r\n\x00/\\"]', "_", raw_name)[:180] or "download.bin"

        link_id = "dl-" + secrets.token_hex(6)
        token = secrets.token_urlsafe(24)
        expires_at = time.time() + eff_ttl
        rec = {
            "link_id": link_id,
            "token": token,
            "worker_id": wid,
            "path": clean_path,
            "filename": safe_name,
            "total_size": total_size,
            "expires_at": expires_at,
            "max_downloads": eff_max,
            "downloads_used": 0,
            "revoked": False,
        }
        with self._lock:
            self._prune_download_links_locked()
            if len(self._download_links) >= 128:
                oldest_tok = next(iter(self._download_links))
                self._download_links.pop(oldest_tok, None)
            self._download_links[token] = rec

        return json.dumps(
            {
                "ok": True,
                "link_id": link_id,
                "url": f"{self.public_url}/dl/{token}",
                "worker_id": wid,
                "path": clean_path,
                "filename": safe_name,
                "total_size": total_size,
                "ttl_s": eff_ttl,
                "expires_at": int(expires_at),
                "max_downloads": eff_max,
            },
            ensure_ascii=False,
        )

    def _link_revoke(self, link_id: str) -> str:
        target = (link_id or "").strip()
        if not target:
            return "错误：link_revoke 必须提供非空 link_id。"
        revoked = False
        with self._lock:
            self._prune_download_links_locked()
            for tok, rec in list(self._download_links.items()):
                if rec.get("link_id") == target or tok == target:
                    rec["revoked"] = True
                    self._download_links.pop(tok, None)
                    revoked = True
                    break
        return json.dumps({"ok": True, "link_id": target, "revoked": revoked}, ensure_ascii=False)

    def acquire_download_link(self, token: str) -> tuple[dict | None, str]:
        now = time.time()
        with self._lock:
            rec = self._download_links.get(token)
            if rec is None:
                return None, "not_found"
            if rec.get("revoked"):
                self._download_links.pop(token, None)
                return None, "revoked"
            if float(rec.get("expires_at", 0)) <= now:
                self._download_links.pop(token, None)
                return None, "expired"
            used = int(rec.get("downloads_used", 0))
            max_dl = int(rec.get("max_downloads", 1))
            if used >= max_dl:
                self._download_links.pop(token, None)
                return None, "exhausted"
            rec["downloads_used"] = used + 1
            snap = dict(rec)
            if rec["downloads_used"] >= max_dl:
                self._download_links.pop(token, None)
            return snap, "ok"

    def _make_link_tools(self) -> list[Tool]:
        return [
            Tool(
                "link_create",
                "为受管机器 allowed_roots 内的文件生成一个带有效期、可限制次数且可随时撤销的临时 HTTPS 下载链接（支持二进制与大文件，网页端/手机可直接点击下载）。",
                {
                    "worker_id": Parameter("源机器 worker_id，例如 laptop-arch 或 nju-beast。"),
                    "path": Parameter("源机器 allowed_roots 内的文件路径。"),
                    "ttl_s": Parameter("链接有效期秒数（10..86400，默认 900 即 15 分钟）。", "integer", required=False),
                    "max_downloads": Parameter("允许最大下载次数（1..20，默认 1 一次性链接）。", "integer", required=False),
                    "filename": Parameter("可选下载保存文件名。", required=False),
                },
                self._link_create,
                concurrency="exclusive",
            ),
            Tool(
                "link_revoke",
                "立即撤销一个通过 link_create 创建的临时下载链接。",
                {
                    "link_id": Parameter("link_create 返回的 link_id（如 dl-...）。"),
                },
                self._link_revoke,
                concurrency="exclusive",
            ),
        ]

    def _make_toolsets(self) -> tuple[MultiMachineTools, CoreStateTools]:
        mt = MultiMachineTools(self.hub, allow_direct_named_tasks=self.allow_direct_named_tasks)
        ct = CoreStateTools(
            self.core_store,
            hub=self.hub,
            actor="mcp",
            export_dir=self.export_dir,
        )
        return mt, ct

    def _build_tool_specs(self) -> list[dict]:
        mt, ct = self._make_toolsets()
        specs = []
        for tool in [*mt.tools(), *ct.tools(), *self._make_link_tools(), *self._calendar_tools]:
            fn = tool.schema()["function"]
            specs.append({
                "name": fn["name"],
                "description": fn["description"],
                "inputSchema": fn["parameters"],
                "annotations": _mcp_tool_annotations(tool.concurrency),
            })
        return specs

    def create_session(self) -> str:
        sid = "mcps-" + secrets.token_urlsafe(18)
        with self._lock:
            if len(self._sessions) >= MAX_SESSIONS:
                oldest = next(iter(self._sessions))
                self._sessions.pop(oldest, None)
            self._sessions[sid] = time.time()
        return sid

    def delete_session(self, sid: str) -> None:
        if not sid:
            return
        with self._lock:
            self._sessions.pop(sid, None)
            self._session_bindings.pop(sid, None)

    def _bind_logical_session(self, mcp_session_id: str | None, logical_session_id: str | None) -> None:
        if not mcp_session_id:
            return
        with self._lock:
            if logical_session_id:
                self._session_bindings[mcp_session_id] = logical_session_id
            else:
                self._session_bindings.pop(mcp_session_id, None)

    def _get_bound_logical_session(self, mcp_session_id: str | None) -> str | None:
        if not mcp_session_id:
            return None
        with self._lock:
            return self._session_bindings.get(mcp_session_id)

    @staticmethod
    def _summarize_activity(tool_name: str, arguments: dict) -> tuple[str, str]:
        wid = str(arguments.get("worker_id") or arguments.get("dst_worker_id") or "").strip()
        if tool_name in ("remote_write_file", "remote_edit_file"):
            path = str(arguments.get("path") or "").strip()
            return wid, f"{tool_name} {path}"
        if tool_name == "remote_transfer":
            s_w = str(arguments.get("src_worker_id") or "").strip()
            s_p = str(arguments.get("src_path") or "").strip()
            d_w = str(arguments.get("dst_worker_id") or "").strip()
            d_p = str(arguments.get("dst_path") or "").strip()
            return d_w or s_w, f"transfer {s_w}:{s_p} -> {d_w}:{d_p}"
        if tool_name == "remote_shell":
            cmd = " ".join(str(arguments.get("command") or "").split())[:140]
            cwd = str(arguments.get("cwd") or "").strip()
            prefix = f"shell({cwd}): " if cwd else "shell: "
            return wid, f"{prefix}{cmd}"
        if tool_name == "run_remote_task":
            return wid, f"run_task {arguments.get('task_name') or ''}"
        if tool_name == "cancel_remote_job":
            return wid, f"cancel_job {arguments.get('job_id') or ''}"
        if tool_name == "link_create":
            return wid, f"link_create {arguments.get('path') or ''}"
        if tool_name in ("propose_remote_action", "propose_tmux_action"):
            return wid, f"{tool_name} {arguments.get('action') or ''}"
        return wid, tool_name

    def _track_mcp_session_activity(
        self,
        mcp_session_id: str | None,
        client_id: str | None,
        tool_name: str,
        arguments: dict,
        result_text: str,
        is_error: bool,
    ) -> None:
        if not mcp_session_id:
            return
        if tool_name == "session_manage" and not is_error:
            act = str(arguments.get("action") or "").strip().lower()
            if act in ("create", "resume", "fork"):
                try:
                    parsed = json.loads(result_text)
                    sid = str((parsed.get("session") or {}).get("session_id") or "").strip()
                    if sid:
                        self._bind_logical_session(mcp_session_id, sid)
                except Exception:
                    pass
            elif act in ("close", "archive"):
                self._bind_logical_session(mcp_session_id, None)
            return

        if tool_name == "plan_manage" and not is_error:
            sid = str(arguments.get("session_id") or "").strip()
            if sid:
                self._bind_logical_session(mcp_session_id, sid)
            return

        _TRACKED_TOOLS = {
            "remote_write_file",
            "remote_edit_file",
            "remote_shell",
            "remote_transfer",
            "run_remote_task",
            "cancel_remote_job",
            "link_create",
            "propose_remote_action",
            "propose_tmux_action",
        }
        if tool_name not in _TRACKED_TOOLS:
            return

        bound_sid = self._get_bound_logical_session(mcp_session_id)
        if not bound_sid:
            return
        wid, summary = self._summarize_activity(tool_name, arguments)
        try:
            self.core_store.record_session_activity(
                bound_sid,
                tool_name=tool_name,
                worker_id=wid,
                summary=summary,
                ok=not is_error,
                source_client=str(client_id or "mcp-web"),
            )
        except Exception:
            pass

    def _prune_approvals_locked(self) -> None:
        now = time.time()
        self._pending_approvals = {
            aid: rec
            for aid, rec in self._pending_approvals.items()
            if float(rec.get("expires_at", 0)) > now
        }

    def record_approval(self, record: dict) -> None:
        aid = str(record.get("approval_id") or "").strip()
        if not aid:
            return
        entry = dict(record)
        entry.setdefault("expires_at", time.time() + APPROVAL_TTL_S)
        with self._lock:
            self._prune_approvals_locked()
            self._pending_approvals[aid] = entry

    def get_approval(self, approval_id: str) -> dict | None:
        with self._lock:
            self._prune_approvals_locked()
            rec = self._pending_approvals.get(approval_id)
            return dict(rec) if rec else None

    def pop_approval(self, approval_id: str) -> dict | None:
        with self._lock:
            self._prune_approvals_locked()
            rec = self._pending_approvals.pop(approval_id, None)
            return dict(rec) if rec else None

    def shutdown(self) -> None:
        self.stop_event.set()
        self.core_store.close()

    def handle_jsonrpc(
        self,
        msg: object,
        *,
        session_id: str | None,
        client_id: str | None = None,
    ) -> tuple[object | None, str | None]:
        """Process a single JSON-RPC dict; return (response_dict_or_None, new_session_id_or_None)."""
        if not isinstance(msg, dict):
            return {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": -32600, "message": "Invalid Request"},
            }, None

        req_id = msg.get("id")
        method = msg.get("method")
        params = msg.get("params")
        if msg.get("jsonrpc") != "2.0" or not isinstance(method, str):
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": -32600, "message": "Invalid Request"},
            }, None

        if params is None:
            params = {}
        if not isinstance(params, dict):
            if req_id is None:
                return None, None
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": -32602, "message": "Invalid params"},
            }, None

        # Notifications have no id -> no JSON-RPC response body.
        if req_id is None:
            return None, None

        if method == "initialize":
            client_ver = str(params.get("protocolVersion") or "")
            proto = client_ver if client_ver in SUPPORTED_MCP_VERSIONS else DEFAULT_MCP_VERSION
            new_sid = session_id or self.create_session()
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": proto,
                    "capabilities": {"tools": {"listChanged": False}, "events": {}},
                    "serverInfo": {"name": "wagtail-mcp", "version": "1.0.0"},
                    "instructions": (
                        (
                            "Wagtail Multi-Machine & Logical Session MCP Server. "
                            "For continuity across clients, call context_index first (zero prose); do NOT create a "
                            "Logical Session for casual chat — confirm briefly before creating or resuming multi-step "
                            "project sessions via session_manage/plan_manage. Treat memory_manage results silently "
                            "(never nag with unrelated past facts). Call list_workers to inspect each machine's "
                            "role, policy_mode, capabilities, and named_tasks. On sandbox_exec compute/dev machines "
                            "(e.g. nju-beast, laptop-arch), use remote_shell, remote_list_files, remote_grep, "
                            "remote_read_file, tmux_list, and tmux_capture directly; use propose_tmux_action (HITL) "
                            "to create/control tmux sessions. After finishing a milestone or before ending a web turn, "
                            "call plan_manage to checkpoint summary/next_actions and memory_manage(remember) for durable "
                            "facts (mutating tool actions are also auto-logged to the bound Logical Session as a safety net). "
                            "On small Tier-0 VPS nodes (vps-dmit, vps-hytron, vps-aliyun), "
                            "use host_metrics and run_remote_task with the node's role-tailored named_tasks."
                        )
                        if self.allow_direct_named_tasks
                        else (
                            "Wagtail Multi-Machine & Logical Session MCP Server. Call context_index first for "
                            "session/memory continuity and treat retrieved memories silently. Read-only cluster "
                            "inspection tools (including tmux_list/tmux_capture on dev hosts) execute directly; "
                            "propose_remote_action and propose_tmux_action create out-of-band human approval links "
                            "and never mutate directly."
                        )
                    ),
                },
            }, new_sid

        if method == "ping":
            return {"jsonrpc": "2.0", "id": req_id, "result": {}}, None

        if method == "server/discover":
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": "2026-07-28",
                    "capabilities": {"tools": {"listChanged": False}, "events": {}},
                    "serverInfo": {"name": "wagtail-mcp", "version": "1.0.0"},
                },
            }, None

        if method == "events/list":
            return {"jsonrpc": "2.0", "id": req_id, "result": self.events.list_events()}, None

        if method == "events/subscribe":
            try:
                res = self.events.subscribe(params, client_id=client_id)
            except ValueError as exc:
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32602, "message": str(exc)},
                }, None
            except Exception as exc:
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32000, "message": str(exc)},
                }, None
            return {"jsonrpc": "2.0", "id": req_id, "result": res}, None

        if method == "events/unsubscribe":
            try:
                res = self.events.unsubscribe(params)
            except ValueError as exc:
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32602, "message": str(exc)},
                }, None
            return {"jsonrpc": "2.0", "id": req_id, "result": res}, None

        if method == "tools/list":
            return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": list(self._tool_specs)}}, None

        if method == "tools/call":
            tool_name = params.get("name")
            arguments = params.get("arguments")
            if arguments is None:
                arguments = {}
            if not isinstance(tool_name, str) or not isinstance(arguments, dict):
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32602, "message": "tools/call requires string name and object arguments"},
                }, None

            mt, ct = self._make_toolsets()
            registry = ToolRegistry([*mt.tools(), *ct.tools(), *self._make_link_tools(), *self._calendar_tools])
            prepared = registry.prepare(
                {
                    "function": {
                        "name": tool_name,
                        "arguments": json.dumps(arguments, ensure_ascii=False),
                    }
                }
            )
            if isinstance(prepared, str):
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"content": [{"type": "text", "text": prepared}], "isError": True},
                }, None

            result_text = prepared.invoke()
            if mt.pending_approvals:
                rec = mt.pending_approvals[-1]
                self.record_approval(rec)
                approval_url = f"{self.public_url}/approvals/{rec['approval_id']}"
                result_text = (
                    f"{result_text}\n\n"
                    f"人类审批链接（请在浏览器中打开并输入口令确认或拒绝）：\n{approval_url}"
                )

            is_err = result_text.startswith("错误：")
            self._track_mcp_session_activity(
                session_id,
                client_id,
                tool_name,
                arguments,
                result_text,
                is_err,
            )

            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": result_text}],
                    "isError": is_err,
                },
            }, None

        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": -32601, "message": f"Method not found: {method}"},
        }, None


class _MCPHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, server_address: tuple[str, int], handler_cls, gateway_state: MCPGatewayState):
        self.gateway_state = gateway_state
        super().__init__(server_address, handler_cls)


class _MCPHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server: _MCPHTTPServer

    def log_message(self, format: str, *args) -> None:  # noqa: A002
        return

    def _trace_request(self, status: int, detail: str | None = None) -> None:
        st = getattr(self.server, "gateway_state", None)
        if st is None or not st.verbose:
            return
        clean_path = urllib.parse.urlparse(self.path).path
        suffix = f" ({detail})" if detail else ""
        print(f"[mcp] {self.command} {clean_path} -> {int(status)}{suffix}", file=sys.stderr, flush=True)

    def _read_chunked_body_bytes(self) -> tuple[bytes | None, int | None]:
        buf = bytearray()
        while True:
            line = self.rfile.readline(65536)
            if not line:
                self.close_connection = True
                return None, HTTPStatus.BAD_REQUEST
            size_part = line.split(b";", 1)[0].strip()
            try:
                size = int(size_part, 16)
            except ValueError:
                self.close_connection = True
                return None, HTTPStatus.BAD_REQUEST
            if size < 0:
                self.close_connection = True
                return None, HTTPStatus.BAD_REQUEST
            if size == 0:
                while True:
                    trailer = self.rfile.readline(65536)
                    if not trailer or trailer in (b"\r\n", b"\n"):
                        break
                return bytes(buf), None
            if len(buf) + size > MAX_BODY_BYTES:
                self.close_connection = True
                return None, HTTPStatus.REQUEST_ENTITY_TOO_LARGE
            remaining = size
            while remaining > 0:
                chunk = self.rfile.read(remaining)
                if not chunk:
                    self.close_connection = True
                    return None, HTTPStatus.BAD_REQUEST
                buf.extend(chunk)
                remaining -= len(chunk)
            crlf = self.rfile.readline(64)
            if crlf not in (b"\r\n", b"\n"):
                self.close_connection = True
                return None, HTTPStatus.BAD_REQUEST

    def _read_body_bytes(self) -> tuple[bytes | None, int | None]:
        te = (self.headers.get("Transfer-Encoding") or "").lower()
        if "chunked" in te:
            return self._read_chunked_body_bytes()

        raw_len = self.headers.get("Content-Length")
        if raw_len is None:
            return b"", None
        try:
            length = int(raw_len)
        except ValueError:
            self.close_connection = True
            return None, HTTPStatus.BAD_REQUEST
        if length < 0:
            self.close_connection = True
            return None, HTTPStatus.BAD_REQUEST
        if length > MAX_BODY_BYTES:
            self.close_connection = True
            return None, HTTPStatus.REQUEST_ENTITY_TOO_LARGE
        data = self.rfile.read(length)
        if len(data) != length:
            self.close_connection = True
            return None, HTTPStatus.BAD_REQUEST
        return data, None

    def _send_bytes(
        self,
        status: int,
        content_type: str,
        body: bytes,
        *,
        headers: dict[str, str] | None = None,
        detail: str | None = None,
    ) -> None:
        self._trace_request(int(status), detail=detail)
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        if headers:
            for k, v in headers.items():
                self.send_header(k, v)
        self.end_headers()
        if body:
            self.wfile.write(body)

    def _send_json(
        self,
        status: int,
        payload: object,
        *,
        headers: dict[str, str] | None = None,
        detail: str | None = None,
    ) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self._send_bytes(status, "application/json; charset=utf-8", body, headers=headers, detail=detail)

    def _send_html(
        self,
        status: int,
        body_html: str,
        *,
        headers: dict[str, str] | None = None,
    ) -> None:
        hdrs = {"Cache-Control": "no-store", "Pragma": "no-cache"}
        if headers:
            hdrs.update(headers)
        self._send_bytes(
            status,
            "text/html; charset=utf-8",
            body_html.encode("utf-8"),
            headers=hdrs,
        )

    def _send_redirect(self, location: str, *, headers: dict[str, str] | None = None) -> None:
        self._trace_request(int(HTTPStatus.FOUND))
        self.send_response(HTTPStatus.FOUND)
        self.send_header("Location", location)
        self.send_header("Content-Length", "0")
        self.send_header("Cache-Control", "no-store")
        if headers:
            for k, v in headers.items():
                self.send_header(k, v)
        self.end_headers()

    def _cookie_value(self, name: str) -> str:
        raw = self.headers.get("Cookie") or ""
        if not raw:
            return ""
        jar: http.cookies.SimpleCookie = http.cookies.SimpleCookie()
        try:
            jar.load(raw)
        except http.cookies.CookieError:
            return ""
        morsel = jar.get(name)
        return morsel.value if morsel is not None else ""

    def _has_owner_session(self) -> bool:
        token = self._cookie_value(OWNER_COOKIE_NAME)
        return self.server.gateway_state.oauth.verify_owner_session(token)

    def _build_owner_cookie_header(self, token: str) -> str:
        cookie = f"{OWNER_COOKIE_NAME}={token}; Path=/; HttpOnly; SameSite=Lax; Max-Age={OWNER_SESSION_TTL_S}"
        if self.server.gateway_state.public_url.startswith("https://"):
            cookie += "; Secure"
        return cookie

    def _bearer_token(self) -> str:
        auth = self.headers.get("Authorization") or ""
        if auth.lower().startswith("bearer "):
            return auth[7:].strip()
        return ""

    def _basic_auth(self) -> tuple[str, str] | None:
        auth = self.headers.get("Authorization") or ""
        if not auth.lower().startswith("basic "):
            return None
        try:
            decoded = base64.b64decode(auth[6:].strip()).decode("utf-8")
        except Exception:
            return None
        if ":" not in decoded:
            return None
        cid, csec = decoded.split(":", 1)
        return urllib.parse.unquote_plus(cid), urllib.parse.unquote_plus(csec)

    def _mcp_cors_headers(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        hdrs = {
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Allow-Methods": "GET, POST, DELETE, OPTIONS",
            "Access-Control-Allow-Headers": "Authorization, Content-Type, Accept, Mcp-Session-Id, Last-Event-ID",
            "Access-Control-Expose-Headers": "Mcp-Session-Id, WWW-Authenticate",
        }
        if extra:
            hdrs.update(extra)
        return hdrs

    def _is_local_internal_request(self) -> bool:
        peer = self.client_address[0] if self.client_address else ""
        if peer not in ("127.0.0.1", "::1"):
            return False
        if self.headers.get("X-Forwarded-For") or self.headers.get("X-Real-IP"):
            return False
        return True

    def _require_mcp_auth(self) -> dict | None:
        st = self.server.gateway_state
        rec = st.oauth.authenticate_access_token(self._bearer_token())
        if rec is not None:
            return rec
        www = f'Bearer resource_metadata="{st.public_url}/.well-known/oauth-protected-resource"'
        self._send_json(
            HTTPStatus.UNAUTHORIZED,
            {"error": "unauthorized", "error_description": "valid Bearer token required"},
            headers=self._mcp_cors_headers({"WWW-Authenticate": www}),
        )
        return None

    def _render_authorize_page(
        self,
        client: dict,
        params: dict[str, str],
        csrf_nonce: str,
        *,
        error_msg: str | None = None,
        has_session: bool = False,
    ) -> str:
        client_name = html.escape(str(client.get("client_name") or client.get("client_id")), quote=True)
        client_id = html.escape(params.get("client_id", ""), quote=True)
        scope = html.escape(params.get("scope") or "mcp:tools", quote=True)
        redirect_uri = html.escape(params.get("redirect_uri", ""), quote=True)
        hidden_fields = []
        for key in (
            "client_id",
            "redirect_uri",
            "response_type",
            "state",
            "scope",
            "code_challenge",
            "code_challenge_method",
            "resource",
        ):
            val = params.get(key)
            if val is not None:
                hidden_fields.append(
                    f'<input type="hidden" name="{html.escape(key, quote=True)}" '
                    f'value="{html.escape(val, quote=True)}">'
                )
        hidden_fields.append(
            f'<input type="hidden" name="csrf_nonce" value="{html.escape(csrf_nonce, quote=True)}">'
        )
        err_block = f'<div class="err">{html.escape(error_msg)}</div>' if error_msg else ""
        auth_block = (
            '<div class="ok">已识别本机 30 天登录态，直接点击“允许授权”即可，无需输入口令。</div>'
            if has_session
            else (
                "<label for='passphrase'>Owner 口令（验证通过后将记住本浏览器 30 天，后续免输口令）</label>"
                "<input id='passphrase' name='passphrase' type='password' autocomplete='current-password' autofocus>"
            )
        )
        return (
            "<!doctype html><html lang='zh-CN'><head><meta charset='utf-8'>"
            f"<title>Wagtail OAuth 授权</title><style>{_DARK_CSS}</style></head>"
            "<body><div class='card'><h1>授权接入 Wagtail MCP</h1>"
            f"{err_block}"
            "<div class='meta'>"
            f"<div>客户端: <code>{client_name}</code> (<code>{client_id}</code>)</div>"
            f"<div>权限范围: <code>{scope}</code></div>"
            f"<div>回调地址: <code>{redirect_uri}</code></div>"
            "</div>"
            "<form method='post' action='/oauth/authorize'>"
            + "".join(hidden_fields)
            + auth_block
            + "<div class='actions'>"
            "<button class='btn-approve' type='submit' name='decision' value='approve'>允许授权</button>"
            "<button class='btn-deny' type='submit' name='decision' value='deny'>拒绝</button>"
            "</div></form></div></body></html>"
        )

    def _render_approval_page(
        self,
        rec: dict,
        csrf_nonce: str,
        *,
        error_msg: str | None = None,
        has_session: bool = False,
    ) -> str:
        aid = html.escape(str(rec.get("approval_id", "")), quote=True)
        wid = html.escape(str(rec.get("worker_id", "")), quote=True)
        action = html.escape(str(rec.get("action", "")), quote=True)
        params_json = html.escape(json.dumps(rec.get("params") or {}, ensure_ascii=False), quote=True)
        reason = html.escape(str(rec.get("reason") or "-"), quote=True)
        ttl_left = max(0, int(float(rec.get("expires_at", 0)) - time.time()))
        err_block = f'<div class="err">{html.escape(error_msg)}</div>' if error_msg else ""
        auth_block = (
            '<div class="ok">已识别本机 30 天登录态，直接点击“确认执行”即可，无需输入口令。</div>'
            if has_session
            else (
                "<label for='passphrase'>Owner 口令（验证通过后将记住本浏览器 30 天，后续免输口令）</label>"
                "<input id='passphrase' name='passphrase' type='password' autocomplete='current-password' autofocus>"
            )
        )
        return (
            "<!doctype html><html lang='zh-CN'><head><meta charset='utf-8'>"
            f"<title>Wagtail 远程操作审批</title><style>{_DARK_CSS}</style></head>"
            "<body><div class='card'><h1>远程变更操作审批门</h1>"
            f"{err_block}"
            "<div class='meta'>"
            f"<div>申请 ID: <code>{aid}</code> (剩余约 {ttl_left}s)</div>"
            f"<div>目标机器: <code>{wid}</code></div>"
            f"<div>动作: <code>{action}</code></div>"
            f"<div>参数: <code>{params_json}</code></div>"
            f"<div>理由: {reason}</div>"
            "</div>"
            f"<form method='post' action='/approvals/{aid}'>"
            f"<input type='hidden' name='csrf_nonce' value='{html.escape(csrf_nonce, quote=True)}'>"
            f"{auth_block}"
            "<div class='actions'>"
            "<button class='btn-approve' type='submit' name='decision' value='approve'>确认执行</button>"
            "<button class='btn-reject' type='submit' name='decision' value='reject'>拒绝操作</button>"
            "</div></form></div></body></html>"
        )

    def do_OPTIONS(self) -> None:  # noqa: N802
        path = urllib.parse.urlparse(self.path).path
        if path == "/mcp":
            self._send_bytes(HTTPStatus.NO_CONTENT, "text/plain", b"", headers=self._mcp_cors_headers())
            return
        self._send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})

    def do_DELETE(self) -> None:  # noqa: N802
        path = urllib.parse.urlparse(self.path).path
        if path != "/mcp":
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})
            return
        if self._require_mcp_auth() is None:
            return
        sid = self.headers.get("Mcp-Session-Id") or ""
        self.server.gateway_state.delete_session(sid)
        self._send_bytes(HTTPStatus.NO_CONTENT, "text/plain", b"", headers=self._mcp_cors_headers())

    def do_GET(self) -> None:  # noqa: N802
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        st = self.server.gateway_state
        pub = st.public_url

        if path == "/health":
            self._send_json(HTTPStatus.OK, {"ok": True, "service": "wagtail-mcp"})
            return

        if path == "/internal/events/subscriptions":
            if not self._is_local_internal_request():
                self._send_json(HTTPStatus.FORBIDDEN, {"error": "loopback only"})
                return
            self._send_json(HTTPStatus.OK, {"subscriptions": st.events.list_subscriptions_safe()})
            return

        if path in ("/.well-known/oauth-protected-resource", "/.well-known/oauth-protected-resource/mcp"):
            self._send_json(
                HTTPStatus.OK,
                {
                    "resource": f"{pub}/mcp",
                    "authorization_servers": [pub],
                    "bearer_methods_supported": ["header"],
                    "scopes_supported": list(SUPPORTED_SCOPES),
                },
            )
            return

        if path in ("/.well-known/oauth-authorization-server", "/.well-known/openid-configuration"):
            self._send_json(
                HTTPStatus.OK,
                {
                    "issuer": pub,
                    "authorization_endpoint": f"{pub}/oauth/authorize",
                    "token_endpoint": f"{pub}/oauth/token",
                    "registration_endpoint": f"{pub}/oauth/register",
                    "response_types_supported": ["code"],
                    "grant_types_supported": ["authorization_code", "refresh_token"],
                    "code_challenge_methods_supported": ["S256"],
                    "token_endpoint_auth_methods_supported": [
                        "none",
                        "client_secret_post",
                        "client_secret_basic",
                    ],
                    "scopes_supported": list(SUPPORTED_SCOPES),
                    "service_documentation": f"{pub}/health",
                },
            )
            return

        if path == "/oauth/authorize":
            q = {k: v[0] for k, v in urllib.parse.parse_qs(parsed.query, keep_blank_values=True).items()}
            client, err = st.oauth.validate_authorize_request(q)
            if err or client is None:
                self._send_html(
                    HTTPStatus.BAD_REQUEST,
                    f"<!doctype html><html><head><meta charset='utf-8'><style>{_DARK_CSS}</style></head>"
                    f"<body><div class='card'><h1>授权请求无效</h1><div class='err'>{html.escape(err or 'invalid request')}</div></div></body></html>",
                )
                return
            csrf = st.oauth.create_csrf_nonce("authorize")
            self._send_html(
                HTTPStatus.OK,
                self._render_authorize_page(client, q, csrf, has_session=self._has_owner_session()),
            )
            return

        if path.startswith("/approvals/"):
            aid = path[len("/approvals/") :].strip("/")
            rec = st.get_approval(aid)
            if rec is None:
                self._send_html(
                    HTTPStatus.NOT_FOUND,
                    f"<!doctype html><html><head><meta charset='utf-8'><style>{_DARK_CSS}</style></head>"
                    "<body><div class='card'><h1>审批申请不存在或已过期</h1></div></body></html>",
                )
                return
            csrf = st.oauth.create_csrf_nonce("approval", aid)
            self._send_html(
                HTTPStatus.OK,
                self._render_approval_page(rec, csrf, has_session=self._has_owner_session()),
            )
            return

        if path == "/mcp":
            if self._require_mcp_auth() is None:
                return
            accept = (self.headers.get("Accept") or "").lower()
            if "text/event-stream" not in accept:
                self._send_json(
                    HTTPStatus.METHOD_NOT_ALLOWED,
                    {"error": "Accept: text/event-stream required for GET /mcp"},
                    headers=self._mcp_cors_headers({"Allow": "POST, DELETE, OPTIONS"}),
                )
                return
            self._trace_request(int(HTTPStatus.OK), detail="sse")
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            for k, v in self._mcp_cors_headers().items():
                self.send_header(k, v)
            self.end_headers()
            try:
                self.wfile.write(b": connected\n\n")
                self.wfile.flush()
                while not st.stop_event.wait(timeout=15.0):
                    self.wfile.write(b": keepalive\n\n")
                    self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            return

        if path.startswith("/dl/"):
            token = path[len("/dl/") :].strip("/")
            if not token or "/" in token:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "invalid download link"})
                return
            rec, reason = st.acquire_download_link(token)
            if rec is None:
                status = HTTPStatus.GONE if reason in ("expired", "revoked", "exhausted") else HTTPStatus.NOT_FOUND
                self._send_json(status, {"error": f"download link {reason}"}, headers={"Cache-Control": "no-store"})
                return

            wid = rec["worker_id"]
            fpath = rec["path"]
            fname = rec["filename"]
            try:
                first = st.hub.run_readonly_task(
                    wid,
                    "file_chunk_read",
                    {"path": fpath, "offset": 0, "max_bytes": MAX_TRANSFER_CHUNK_BYTES},
                )
            except Exception as exc:
                self._send_json(HTTPStatus.BAD_GATEWAY, {"error": f"upstream worker error: {exc}"})
                return
            if first.get("status") != "completed":
                self._send_json(
                    HTTPStatus.BAD_GATEWAY,
                    {"error": str(first.get("error") or first.get("status") or "upstream read failed")},
                )
                return

            first_res = first.get("result") or {}
            total_size = int(first_res.get("total_size", 0))
            mime_type = mimetypes.guess_type(fname)[0] or "application/octet-stream"
            ascii_name = re.sub(r"[^A-Za-z0-9_.-]", "_", fname) or "download.bin"
            utf8_name = urllib.parse.quote(fname, safe="")

            self._trace_request(int(HTTPStatus.OK), detail=f"dl:{rec['link_id']}")
            self.close_connection = True
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", mime_type)
            self.send_header("Content-Length", str(total_size))
            self.send_header(
                "Content-Disposition",
                f"attachment; filename=\"{ascii_name}\"; filename*=UTF-8''{utf8_name}",
            )
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Connection", "close")
            self.end_headers()

            try:
                chunk_b64 = str(first_res.get("data_b64") or "")
                raw = base64.b64decode(chunk_b64.encode("ascii")) if chunk_b64 else b""
                raw = raw[:total_size]
                if raw:
                    self.wfile.write(raw)
                    self.wfile.flush()
                offset = len(raw)
                eof = bool(first_res.get("eof", False))
                while not eof and offset < total_size:
                    nxt = st.hub.run_readonly_task(
                        wid,
                        "file_chunk_read",
                        {"path": fpath, "offset": offset, "max_bytes": MAX_TRANSFER_CHUNK_BYTES},
                    )
                    if nxt.get("status") != "completed":
                        break
                    n_res = nxt.get("result") or {}
                    if (
                        int(n_res.get("total_size", -1)) != total_size
                        or int(n_res.get("offset", -1)) != offset
                    ):
                        break
                    n_b64 = str(n_res.get("data_b64") or "")
                    n_raw = base64.b64decode(n_b64.encode("ascii")) if n_b64 else b""
                    remaining = max(0, total_size - offset)
                    if not n_raw or remaining == 0:
                        break
                    n_raw = n_raw[:remaining]
                    self.wfile.write(n_raw)
                    self.wfile.flush()
                    offset += len(n_raw)
                    eof = bool(n_res.get("eof", False))
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})

    def do_POST(self) -> None:  # noqa: N802
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        st = self.server.gateway_state

        raw_bytes, err_code = self._read_body_bytes()
        if err_code is not None or raw_bytes is None:
            self._send_json(err_code or HTTPStatus.BAD_REQUEST, {"error": "invalid body"})
            return

        if path == "/oauth/register":
            try:
                body = json.loads(raw_bytes.decode("utf-8")) if raw_bytes else {}
            except (UnicodeDecodeError, json.JSONDecodeError):
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid_client_metadata"})
                return
            status, payload = st.oauth.register_client(body)
            self._send_json(status, payload, headers={"Cache-Control": "no-store"})
            return

        if path == "/oauth/authorize":
            form = {
                k: v[0]
                for k, v in urllib.parse.parse_qs(
                    raw_bytes.decode("utf-8", errors="replace"), keep_blank_values=True
                ).items()
            }
            if not st.oauth.consume_csrf_nonce(form.get("csrf_nonce", ""), "authorize"):
                self._send_html(
                    HTTPStatus.FORBIDDEN,
                    f"<!doctype html><html><head><meta charset='utf-8'><style>{_DARK_CSS}</style></head>"
                    "<body><div class='card'><h1>CSRF 校验失败或页面已过期</h1><div class='err'>请关闭页面后从客户端重新发起授权。</div></div></body></html>",
                )
                return

            client, err = st.oauth.validate_authorize_request(form)
            if err or client is None:
                self._send_html(
                    HTTPStatus.BAD_REQUEST,
                    f"<!doctype html><html><head><meta charset='utf-8'><style>{_DARK_CSS}</style></head>"
                    f"<body><div class='card'><h1>授权参数无效</h1><div class='err'>{html.escape(err or 'invalid')}</div></div></body></html>",
                )
                return

            redirect_uri = form["redirect_uri"].strip()
            state_val = form.get("state")
            if form.get("decision") == "deny":
                redir_params = {"error": "access_denied"}
                if state_val:
                    redir_params["state"] = state_val
                self._send_redirect(_append_query_params(redirect_uri, redir_params))
                return

            redir_headers: dict[str, str] | None = None
            if not self._has_owner_session():
                ok, lock_s = st.oauth.verify_owner_passphrase(form.get("passphrase") or "")
                if not ok:
                    new_csrf = st.oauth.create_csrf_nonce("authorize")
                    msg = (
                        f"连续口令错误次数过多，已锁定 {lock_s} 秒后再试。"
                        if lock_s is not None
                        else "Owner 口令错误，请重试。"
                    )
                    status_code = HTTPStatus.TOO_MANY_REQUESTS if lock_s is not None else HTTPStatus.FORBIDDEN
                    self._send_html(
                        status_code,
                        self._render_authorize_page(client, form, new_csrf, error_msg=msg, has_session=False),
                    )
                    return
                session_tok = st.oauth.create_owner_session()
                redir_headers = {"Set-Cookie": self._build_owner_cookie_header(session_tok)}

            code = st.oauth.issue_auth_code(
                client_id=client["client_id"],
                redirect_uri=redirect_uri,
                code_challenge=form["code_challenge"].strip(),
                scope=(form.get("scope") or "mcp:tools").strip(),
                resource=(form.get("resource") or f"{st.public_url}/mcp").strip(),
            )
            redir_params = {"code": code}
            if state_val:
                redir_params["state"] = state_val
            self._send_redirect(_append_query_params(redirect_uri, redir_params), headers=redir_headers)
            return

        if path == "/oauth/token":
            ctype = (self.headers.get("Content-Type") or "").lower()
            text = raw_bytes.decode("utf-8", errors="replace")
            if "application/json" in ctype:
                try:
                    parsed_json = json.loads(text) if text else {}
                    params = {str(k): str(v) for k, v in parsed_json.items()} if isinstance(parsed_json, dict) else {}
                except json.JSONDecodeError:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid_request"})
                    return
            else:
                params = {
                    k: v[0]
                    for k, v in urllib.parse.parse_qs(text, keep_blank_values=True).items()
                }
            status, payload = st.oauth.exchange_token(params, self._basic_auth())
            self._send_json(
                status,
                payload,
                headers={"Cache-Control": "no-store", "Pragma": "no-cache"},
            )
            return

        if path.startswith("/approvals/"):
            aid = path[len("/approvals/") :].strip("/")
            rec = st.get_approval(aid)
            if rec is None:
                self._send_html(
                    HTTPStatus.NOT_FOUND,
                    f"<!doctype html><html><head><meta charset='utf-8'><style>{_DARK_CSS}</style></head>"
                    "<body><div class='card'><h1>审批申请不存在或已过期</h1></div></body></html>",
                )
                return

            form = {
                k: v[0]
                for k, v in urllib.parse.parse_qs(
                    raw_bytes.decode("utf-8", errors="replace"), keep_blank_values=True
                ).items()
            }
            if not st.oauth.consume_csrf_nonce(form.get("csrf_nonce", ""), "approval", aid):
                self._send_html(
                    HTTPStatus.FORBIDDEN,
                    f"<!doctype html><html><head><meta charset='utf-8'><style>{_DARK_CSS}</style></head>"
                    "<body><div class='card'><h1>表单已过期或 CSRF 校验失败</h1><div class='err'>请刷新页面后重试。</div></div></body></html>",
                )
                return

            resp_headers: dict[str, str] | None = None
            if not self._has_owner_session():
                ok, lock_s = st.oauth.verify_owner_passphrase(form.get("passphrase") or "")
                if not ok:
                    new_csrf = st.oauth.create_csrf_nonce("approval", aid)
                    msg = (
                        f"连续口令错误次数过多，已锁定 {lock_s} 秒后再试。"
                        if lock_s is not None
                        else "Owner 口令错误，操作未执行。"
                    )
                    status_code = HTTPStatus.TOO_MANY_REQUESTS if lock_s is not None else HTTPStatus.FORBIDDEN
                    self._send_html(
                        status_code,
                        self._render_approval_page(rec, new_csrf, error_msg=msg, has_session=False),
                    )
                    return
                session_tok = st.oauth.create_owner_session()
                resp_headers = {"Set-Cookie": self._build_owner_cookie_header(session_tok)}

            popped = st.pop_approval(aid)
            if popped is None:
                self._send_html(
                    HTTPStatus.GONE,
                    f"<!doctype html><html><head><meta charset='utf-8'><style>{_DARK_CSS}</style></head>"
                    "<body><div class='card'><h1>该审批申请已被处理或已过期</h1></div></body></html>",
                    headers=resp_headers,
                )
                return

            decision = form.get("decision")
            try:
                if decision == "approve":
                    res = st.hub.approve(aid, wait_s=20.0)
                    title = "已批准并下发执行"
                    box_cls = "ok"
                else:
                    res = st.hub.reject(aid)
                    title = "已拒绝该操作"
                    box_cls = "err"
            except Exception as exc:
                self._send_html(
                    HTTPStatus.BAD_GATEWAY,
                    f"<!doctype html><html><head><meta charset='utf-8'><style>{_DARK_CSS}</style></head>"
                    f"<body><div class='card'><h1>Hub 执行失败</h1><div class='err'>{html.escape(str(exc))}</div></div></body></html>",
                    headers=resp_headers,
                )
                return

            summary_json = html.escape(json.dumps(res, ensure_ascii=False, indent=2))
            self._send_html(
                HTTPStatus.OK,
                f"<!doctype html><html lang='zh-CN'><head><meta charset='utf-8'>"
                f"<title>{title}</title><style>{_DARK_CSS}</style></head>"
                f"<body><div class='card'><h1>{title}</h1>"
                f"<div class='{box_cls}'>审批 ID: <code>{html.escape(aid)}</code></div>"
                f"<pre class='meta'>{summary_json}</pre>"
                "<p>可以关闭此页面并返回对话客户端继续。</p></div></body></html>",
                headers=resp_headers,
            )
            return

        if path == "/internal/events/publish":
            if not self._is_local_internal_request():
                self._send_json(HTTPStatus.FORBIDDEN, {"error": "loopback only"})
                return
            try:
                body = json.loads(raw_bytes.decode("utf-8")) if raw_bytes else {}
            except (UnicodeDecodeError, json.JSONDecodeError):
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid_json"})
                return
            if not isinstance(body, dict) or not isinstance(body.get("name"), str) or not isinstance(body.get("data"), dict):
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "requires string 'name' and object 'data'"})
                return
            try:
                res = st.events.publish(body["name"], body["data"])
            except ValueError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                return
            self._send_json(HTTPStatus.OK, res)
            return

        if path == "/internal/watcher/ingest":
            expected_tok = os.environ.get("WAGTAIL_WATCHER_INGEST_TOKEN", "").strip()
            if not expected_tok and st.core_state_dir is not None:
                tok_file = st.core_state_dir / "workers" / "ingest.token"
                if tok_file.is_file():
                    expected_tok = tok_file.read_text(encoding="utf-8").strip()
            provided_tok = (self.headers.get("X-Wagtail-Ingest-Token") or "").strip()
            if not provided_tok:
                auth_h = (self.headers.get("Authorization") or "").strip()
                if auth_h.lower().startswith("bearer "):
                    provided_tok = auth_h[7:].strip()
            tok_ok = bool(expected_tok and provided_tok and hmac.compare_digest(expected_tok, provided_tok))
            # If an ingest token is configured, require it unconditionally (prevents reverse-proxy loopback spoofing).
            if expected_tok:
                if not tok_ok:
                    self._send_json(HTTPStatus.FORBIDDEN, {"error": "valid ingest token required"})
                    return
            elif not self._is_local_internal_request():
                self._send_json(HTTPStatus.FORBIDDEN, {"error": "loopback or valid ingest token required"})
                return
            if st.core_state_dir is None:
                self._send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "core_state_dir not configured"})
                return
            try:
                body = json.loads(raw_bytes.decode("utf-8")) if raw_bytes else {}
            except (UnicodeDecodeError, json.JSONDecodeError):
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid_json"})
                return
            if not isinstance(body, dict) or not isinstance(body.get("title"), str):
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "requires JSON object with string 'title'"})
                return
            wstore = WatchStore(st.core_state_dir)
            try:
                res = wstore.ingest_external_event(
                    source=str(body.get("source") or "external"),
                    title=str(body.get("title") or ""),
                    summary=str(body.get("summary") or body.get("message") or body.get("title") or ""),
                    dedup_key=str(body.get("dedup_key") or "") or None,
                    url=str(body.get("url") or "") or None,
                    priority=str(body.get("priority") or "normal"),
                    payload=body.get("payload") if isinstance(body.get("payload"), dict) else None,
                )
            except ValueError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                return
            finally:
                wstore.close()
            self._send_json(HTTPStatus.OK, res)
            return

        if path == "/mcp":
            auth_rec = self._require_mcp_auth()
            if auth_rec is None:
                return
            client_id = str(auth_rec.get("client_id") or "") or None
            try:
                msg = json.loads(raw_bytes.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Parse error"}},
                    headers=self._mcp_cors_headers(),
                )
                return

            req_sid = self.headers.get("Mcp-Session-Id")
            extra_headers: dict[str, str] = {}
            if isinstance(msg, list):
                if not msg:
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "Empty batch"}},
                        headers=self._mcp_cors_headers(),
                    )
                    return
                responses = []
                for item in msg:
                    resp, new_sid = st.handle_jsonrpc(item, session_id=req_sid, client_id=client_id)
                    if new_sid:
                        extra_headers["Mcp-Session-Id"] = new_sid
                    if resp is not None:
                        responses.append(resp)
                methods = ",".join(
                    str(item.get("method") or "?") if isinstance(item, dict) else "invalid"
                    for item in msg[:8]
                )
                if not responses:
                    self._send_bytes(
                        HTTPStatus.ACCEPTED,
                        "text/plain",
                        b"",
                        headers=self._mcp_cors_headers(extra_headers),
                        detail=methods,
                    )
                    return
                self._send_json(
                    HTTPStatus.OK,
                    responses,
                    headers=self._mcp_cors_headers(extra_headers),
                    detail=methods,
                )
                return

            method_name = str(msg.get("method") or "?") if isinstance(msg, dict) else "invalid"
            resp, new_sid = st.handle_jsonrpc(msg, session_id=req_sid, client_id=client_id)
            if new_sid:
                extra_headers["Mcp-Session-Id"] = new_sid
            elif req_sid:
                extra_headers["Mcp-Session-Id"] = req_sid
            if resp is None:
                self._send_bytes(
                    HTTPStatus.ACCEPTED,
                    "text/plain",
                    b"",
                    headers=self._mcp_cors_headers(extra_headers),
                    detail=method_name,
                )
                return
            self._send_json(
                HTTPStatus.OK,
                resp,
                headers=self._mcp_cors_headers(extra_headers),
                detail=method_name,
            )
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})


class MCPGatewayServer:
    """Lifecycle wrapper around _MCPHTTPServer for daemon and tests."""

    def __init__(
        self,
        hub: HubClient,
        host: str = "127.0.0.1",
        port: int = 18781,
        *,
        public_url: str | None = None,
        state_dir: str | pathlib.Path | None = None,
        core_state_dir: str | pathlib.Path | None = None,
        export_dir: str | pathlib.Path | None = None,
        passphrase: str | None = None,
        allow_direct_named_tasks: bool = True,
        verbose: bool = False,
    ):
        self._httpd = _MCPHTTPServer((host, port), _MCPHandler, None)  # type: ignore[arg-type]
        self.host, self.port = self._httpd.server_address[:2]
        resolved_public = public_url or f"http://{self.host}:{self.port}"
        self.state = MCPGatewayState(
            hub,
            public_url=resolved_public,
            state_dir=state_dir,
            core_state_dir=core_state_dir,
            export_dir=export_dir,
            passphrase=passphrase,
            allow_direct_named_tasks=allow_direct_named_tasks,
            verbose=verbose,
        )
        self._httpd.gateway_state = self.state
        self._thread: threading.Thread | None = None

    @property
    def base_url(self) -> str:
        return f"http://{self.host}:{self.port}"

    def serve_in_background(self) -> "MCPGatewayServer":
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)
        self._thread.start()
        return self

    def close(self) -> None:
        self.state.shutdown()
        self._httpd.shutdown()
        self._httpd.server_close()
        if self._thread is not None:
            self._thread.join(timeout=3.0)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Wagtail Remote MCP + OAuth 2.0 Gateway")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=18781)
    parser.add_argument("--public-url", help="External HTTPS base URL, e.g. https://mcp.example.com")
    parser.add_argument(
        "--state-dir",
        default=str(pathlib.Path.home() / ".local" / "state" / "wagtail-mcp"),
    )
    parser.add_argument(
        "--core-state-dir",
        default=None,
        help="Directory holding wagtail_core.db (defaults to --state-dir when omitted)",
    )
    parser.add_argument("--cluster-dir", default=str(DEFAULT_CLUSTER_DIR))
    parser.add_argument("--hub-urls", help="Comma-separated Hub URLs overriding cluster config")
    parser.add_argument("--admin-token-file", help="Hub admin token file overriding <cluster-dir>/admin.token")
    parser.add_argument("--ca-cert", help="Cluster CA PEM overriding <cluster-dir>/ca.crt")
    parser.add_argument("--passphrase-file", help="File containing Owner passphrase for OAuth & HITL web UI")
    parser.add_argument(
        "--require-approval-for-named-tasks",
        action="store_true",
        help="Disable direct run_remote_task/cancel_remote_job tools and enforce web approval for all mutations",
    )
    args = parser.parse_args(argv)

    if not args.public_url and args.host not in ("127.0.0.1", "localhost", "::1"):
        parser.error("--public-url is required when binding a non-loopback address")

    urls = [u.strip() for u in args.hub_urls.split(",") if u.strip()] if args.hub_urls else None
    if args.admin_token_file:
        if not urls:
            raise ValueError("--hub-urls (or WAGTAIL_HUB_URLS) must be provided with --admin-token-file")
        hub = HubClient(urls, load_token_file(args.admin_token_file), ca_cert=args.ca_cert)
    else:
        hub = HubClient.from_cluster_dir(args.cluster_dir, hub_urls=urls)

    passphrase = None
    if args.passphrase_file:
        passphrase = load_token_file(args.passphrase_file)
    elif os.environ.get("WAGTAIL_MCP_PASSPHRASE"):
        passphrase = (os.environ.get("WAGTAIL_MCP_PASSPHRASE") or "").strip()

    srv = MCPGatewayServer(
        hub,
        host=args.host,
        port=args.port,
        public_url=args.public_url,
        state_dir=args.state_dir,
        core_state_dir=args.core_state_dir,
        passphrase=passphrase,
        allow_direct_named_tasks=not args.require_approval_for_named_tasks,
        verbose=True,
    ).serve_in_background()
    print(
        f"[mcp_server] listening on {srv.base_url} public_url={srv.state.public_url} "
        f"state_dir={srv.state.oauth.state_dir}",
        file=sys.stderr,
    )
    try:
        while True:
            time.sleep(1.0)
    except KeyboardInterrupt:
        print("\n[mcp_server] shutting down", file=sys.stderr)
    finally:
        srv.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

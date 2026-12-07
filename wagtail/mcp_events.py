"""SEP-3415 MCP Events (webhook delivery) support for Wagtail / Nano Jarvis MCP Server.

Zero external dependencies (Python stdlib only). Implements:
- events/list
- events/subscribe (with Standard Webhooks challenge handshake + persistent storage)
- events/unsubscribe
- publish() with Standard Webhooks HMAC-SHA256 signing
"""
from __future__ import annotations

import base64
import datetime as dt
import hashlib
import hmac
import json
import os
import pathlib
import secrets
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

MIN_TTL_MS = 60_000
MAX_TTL_MS = 7 * 24 * 3600 * 1000
DEFAULT_TTL_MS = 24 * 3600 * 1000
MAX_SUBSCRIPTIONS = 64

EVENT_CATALOG: list[dict[str, Any]] = [
    {
        "name": "wagtail.task.created",
        "description": (
            "Triggered when Wagtail dispatches an asynchronous task to an external worker "
            "(such as dot or qbot) via the configured dispatch forum repository."
        ),
        "deliveryModes": ["webhook"],
        "inputSchema": {
            "type": "object",
            "properties": {
                "worker": {
                    "type": "string",
                    "description": "Optional target worker filter, e.g. 'dot' or 'qbot'.",
                },
                "dispatch_repo": {
                    "type": "string",
                    "description": "Optional dispatch repo filter, e.g. 'owner/wagtail-forum'.",
                },
                "task_type": {
                    "type": "string",
                    "enum": ["coding", "review", "research", "ops"],
                    "description": "Optional task type filter.",
                },
            },
            "additionalProperties": False,
        },
        "payloadSchema": {
            "type": "object",
            "properties": {
                "task_id": {"type": "string"},
                "worker": {"type": "string"},
                "dispatch_repo": {"type": "string"},
                "issue_number": {"type": "integer"},
                "issue_url": {"type": "string"},
                "target_repo": {"type": "string"},
                "task_type": {"type": "string"},
                "message": {"type": "string"},
            },
            "required": ["task_id", "worker", "message"],
        },
    }
]


def _iso_utc(ts: float) -> str:
    return dt.datetime.fromtimestamp(ts, tz=dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _write_json_0600(path: pathlib.Path, data: dict[str, Any]) -> None:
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


def _is_valid_callback_url(url: str) -> bool:
    if not isinstance(url, str) or not url or len(url) > 2048 or any(ch.isspace() for ch in url):
        return False
    parsed = urllib.parse.urlparse(url)
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").lower()
    if parsed.fragment or not host:
        return False
    if scheme == "https":
        return True
    if scheme == "http" and host in ("127.0.0.1", "localhost", "::1"):
        return True
    return False


def _decode_webhook_secret(secret: str) -> bytes:
    if secret.startswith("whsec_"):
        raw_b64 = secret[len("whsec_") :]
        # Pad base64 defensively if client omitted trailing '='
        pad = (-len(raw_b64)) % 4
        try:
            return base64.b64decode(raw_b64 + ("=" * pad))
        except Exception:
            pass
    return secret.encode("utf-8")


def sign_standard_webhook(
    *,
    secret: str,
    webhook_id: str,
    timestamp_s: int,
    raw_body: str,
) -> str:
    """Compute Standard Webhooks v1 HMAC-SHA256 signature header value."""
    key = _decode_webhook_secret(secret)
    to_sign = f"{webhook_id}.{timestamp_s}.{raw_body}".encode("utf-8")
    digest = hmac.new(key, to_sign, hashlib.sha256).digest()
    return "v1," + base64.b64encode(digest).decode("ascii")


def _post_signed_webhook(
    *,
    url: str,
    secret: str,
    subscription_id: str,
    webhook_id: str,
    payload: dict[str, Any],
    timeout_s: float = 15.0,
) -> tuple[int, str]:
    raw_body = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    ts = int(time.time())
    sig = sign_standard_webhook(
        secret=secret,
        webhook_id=webhook_id,
        timestamp_s=ts,
        raw_body=raw_body,
    )
    req = urllib.request.Request(
        url,
        data=raw_body.encode("utf-8"),
        method="POST",
        headers={
            "Content-Type": "application/json",
            "User-Agent": "wagtail-mcp-events/1.0",
            "webhook-id": webhook_id,
            "webhook-timestamp": str(ts),
            "webhook-signature": sig,
            "X-MCP-Subscription-Id": subscription_id,
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            return int(resp.status), resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return int(exc.code), exc.read().decode("utf-8", errors="replace")


def _matches_arguments(sub_args: dict[str, Any], event_data: dict[str, Any]) -> bool:
    for k, expected in sub_args.items():
        if expected is None or expected == "":
            continue
        if event_data.get(k) != expected:
            return False
    return True


class MCPEventStore:
    """Thread-safe persistent store & dispatcher for SEP-3415 MCP Events."""

    def __init__(self, state_dir: str | pathlib.Path | None = None, *, verbose: bool = False):
        self._lock = threading.Lock()
        self.state_dir = pathlib.Path(state_dir) if state_dir else None
        self.verbose = bool(verbose)
        self._subs: dict[str, dict[str, Any]] = {}
        self._seq = 0
        self._load_state()

    def _state_path(self) -> pathlib.Path | None:
        if self.state_dir is None:
            return None
        return self.state_dir / "mcp_events_subs.json"

    def _load_state(self) -> None:
        path = self._state_path()
        if path is None or not path.is_file():
            return
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            return
        now = time.time()
        subs = raw.get("subscriptions")
        if isinstance(subs, dict):
            self._subs = {
                k: v
                for k, v in subs.items()
                if isinstance(v, dict) and float(v.get("expires_at", 0)) > now
            }
        self._seq = int(raw.get("seq", 0) or 0)

    def _save_state_locked(self) -> None:
        path = self._state_path()
        if path is None:
            return
        _write_json_0600(
            path,
            {"seq": self._seq, "subscriptions": self._subs},
        )

    def _prune_locked(self) -> None:
        now = time.time()
        self._subs = {
            k: v for k, v in self._subs.items() if float(v.get("expires_at", 0)) > now
        }

    def list_events(self) -> dict[str, Any]:
        return {
            "resultType": "complete",
            "events": list(EVENT_CATALOG),
        }

    def list_subscriptions_safe(self) -> list[dict[str, Any]]:
        """Return active subscriptions without exposing signing secrets."""
        with self._lock:
            self._prune_locked()
            out = []
            for sub in self._subs.values():
                out.append(
                    {
                        "id": sub["id"],
                        "name": sub["name"],
                        "arguments": sub.get("arguments", {}),
                        "url": sub["url"],
                        "created_at": _iso_utc(float(sub["created_at"])),
                        "refreshBefore": _iso_utc(float(sub["expires_at"])),
                        "client_id": sub.get("client_id"),
                    }
                )
            return out

    def subscribe(
        self,
        params: dict[str, Any],
        *,
        client_id: str | None = None,
    ) -> dict[str, Any]:
        name = str(params.get("name") or "").strip()
        valid_names = {e["name"] for e in EVENT_CATALOG}
        if name not in valid_names:
            raise ValueError(f"Unknown event name: {name!r}")

        arguments = params.get("arguments")
        if arguments is None:
            arguments = {}
        if not isinstance(arguments, dict):
            raise ValueError("params.arguments must be an object")

        delivery = params.get("delivery")
        if not isinstance(delivery, dict):
            raise ValueError("params.delivery must be an object")
        delivery_type = str(delivery.get("type") or "webhook").strip().lower()
        if delivery_type != "webhook":
            raise ValueError(f"Unsupported delivery type: {delivery_type!r} (only 'webhook' is supported)")

        url = str(delivery.get("url") or "").strip()
        secret = str(delivery.get("secret") or "").strip()
        if not _is_valid_callback_url(url):
            raise ValueError("delivery.url must be a valid https:// (or localhost http://) URL")
        if not secret:
            raise ValueError("delivery.secret is required")

        ttl_raw = params.get("ttlMs")
        if ttl_raw is None:
            ttl_ms = DEFAULT_TTL_MS
        else:
            try:
                ttl_ms = int(ttl_raw)
            except (TypeError, ValueError) as exc:
                raise ValueError("ttlMs must be an integer") from exc
            ttl_ms = max(MIN_TTL_MS, min(MAX_TTL_MS, ttl_ms))

        sub_id = "sub_" + secrets.token_hex(12)
        challenge = "ch_" + secrets.token_urlsafe(18)
        status, body = _post_signed_webhook(
            url=url,
            secret=secret,
            subscription_id=sub_id,
            webhook_id=f"chg_{secrets.token_hex(8)}",
            payload={"challenge": challenge},
            timeout_s=10.0,
        )
        if not (200 <= status < 300):
            raise RuntimeError(f"Webhook challenge failed: HTTP {status}: {body[:200]}")
        try:
            resp_json = json.loads(body) if body.strip() else {}
        except json.JSONDecodeError as exc:
            raise RuntimeError(f"Webhook challenge response is not valid JSON: {body[:200]}") from exc
        if not isinstance(resp_json, dict) or resp_json.get("challenge") != challenge:
            raise RuntimeError("Webhook challenge verification mismatch")

        now = time.time()
        expires_at = now + (ttl_ms / 1000.0)
        with self._lock:
            self._prune_locked()
            if len(self._subs) >= MAX_SUBSCRIPTIONS:
                oldest = next(iter(self._subs))
                self._subs.pop(oldest, None)
            self._seq += 1
            cursor = f"cur_{self._seq:06d}"
            self._subs[sub_id] = {
                "id": sub_id,
                "name": name,
                "arguments": dict(arguments),
                "url": url,
                "secret": secret,
                "created_at": now,
                "expires_at": expires_at,
                "client_id": client_id,
            }
            self._save_state_locked()

        return {
            "resultType": "complete",
            "id": sub_id,
            "subscriptionId": sub_id,
            "refreshBefore": _iso_utc(expires_at),
            "cursor": cursor,
            "truncated": False,
        }

    def unsubscribe(self, params: dict[str, Any]) -> dict[str, Any]:
        sub_id = str(params.get("subscriptionId") or params.get("id") or "").strip()
        if not sub_id:
            raise ValueError("subscriptionId (or id) is required")
        with self._lock:
            self._prune_locked()
            self._subs.pop(sub_id, None)
            self._save_state_locked()
        return {"resultType": "complete"}

    def publish(self, name: str, data: dict[str, Any]) -> dict[str, Any]:
        valid_names = {e["name"] for e in EVENT_CATALOG}
        if name not in valid_names:
            raise ValueError(f"Unknown event name: {name!r}")
        if not isinstance(data, dict):
            raise ValueError("data must be a JSON object")

        with self._lock:
            self._prune_locked()
            self._seq += 1
            cursor = f"cur_{self._seq:06d}"
            event_id = f"evt_{secrets.token_hex(10)}"
            targets = [
                dict(sub)
                for sub in self._subs.values()
                if sub["name"] == name and _matches_arguments(sub.get("arguments", {}), data)
            ]
            self._save_state_locked()

        timestamp_iso = _iso_utc(time.time())
        event_body = {
            "eventId": event_id,
            "name": name,
            "timestamp": timestamp_iso,
            "data": data,
            "cursor": cursor,
        }

        deliveries: list[dict[str, Any]] = []
        for sub in targets:
            try:
                status, resp_body = _post_signed_webhook(
                    url=sub["url"],
                    secret=sub["secret"],
                    subscription_id=sub["id"],
                    webhook_id=event_id,
                    payload=event_body,
                    timeout_s=15.0,
                )
                deliveries.append(
                    {
                        "subscription_id": sub["id"],
                        "url": sub["url"],
                        "status": status,
                        "ok": 200 <= status < 300,
                        "response": resp_body[:300],
                    }
                )
            except Exception as exc:
                deliveries.append(
                    {
                        "subscription_id": sub["id"],
                        "url": sub["url"],
                        "status": 0,
                        "ok": False,
                        "error": str(exc),
                    }
                )

        return {
            "eventId": event_id,
            "name": name,
            "cursor": cursor,
            "matched": len(targets),
            "deliveries": deliveries,
        }

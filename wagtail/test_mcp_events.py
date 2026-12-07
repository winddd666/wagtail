"""Unit tests for SEP-3415 MCP Events support in wagtail.mcp_events & mcp_server."""
from __future__ import annotations

import base64
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import pathlib
import tempfile
import threading
import unittest
import urllib.error
import urllib.request

from wagtail.mcp_events import MCPEventStore, sign_standard_webhook
from wagtail.mcp_server import MCPGatewayServer


class _FakeHub:
    def approve(self, aid: str, wait_s: float = 12.0) -> dict:
        return {"ok": True, "approval_id": aid}

    def reject(self, aid: str) -> dict:
        return {"ok": True, "approval_id": aid}


class _WebhookReceiver:
    def __init__(self, secret: str, *, echo_challenge: bool = True):
        self.secret = secret
        self.echo_challenge = echo_challenge
        self.received: list[dict] = []
        parent = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format, *args):  # noqa: A002
                return

            def do_POST(self):  # noqa: N802
                length = int(self.headers.get("Content-Length") or "0")
                raw = self.rfile.read(length).decode("utf-8")
                wid = self.headers.get("webhook-id") or ""
                wts = int(self.headers.get("webhook-timestamp") or "0")
                wsig = self.headers.get("webhook-signature") or ""
                sub_id = self.headers.get("X-MCP-Subscription-Id") or ""
                expected = sign_standard_webhook(
                    secret=parent.secret,
                    webhook_id=wid,
                    timestamp_s=wts,
                    raw_body=raw,
                )
                body = json.loads(raw)
                parent.received.append(
                    {
                        "headers": {
                            "webhook-id": wid,
                            "webhook-timestamp": wts,
                            "webhook-signature": wsig,
                            "X-MCP-Subscription-Id": sub_id,
                        },
                        "sig_ok": wsig == expected,
                        "body": body,
                    }
                )
                if "challenge" in body:
                    resp = {"challenge": body["challenge"] if parent.echo_challenge else "wrong"}
                else:
                    resp = {"ok": True}
                out = json.dumps(resp).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(out)))
                self.end_headers()
                self.wfile.write(out)

        self._httpd = HTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self._httpd.server_address[1]}/callback"
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)
        self._thread.start()

    def close(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()
        self._thread.join(timeout=2.0)


class TestMCPEvents(unittest.TestCase):
    def test_subscribe_challenge_publish_filter_and_unsubscribe(self) -> None:
        secret = "whsec_" + base64.b64encode(b"0123456789abcdef0123456789abcdef").decode("ascii")
        recv = _WebhookReceiver(secret)
        try:
            with tempfile.TemporaryDirectory() as td:
                store = MCPEventStore(state_dir=td)
                listed = store.list_events()
                self.assertEqual(listed["resultType"], "complete")
                self.assertEqual(listed["events"][0]["name"], "wagtail.task.created")

                sub = store.subscribe(
                    {
                        "name": "wagtail.task.created",
                        "arguments": {"worker": "dot"},
                        "delivery": {"type": "webhook", "url": recv.url, "secret": secret},
                        "ttlMs": 300_000,
                    },
                    client_id="client-dot",
                )
                self.assertEqual(sub["id"], sub["subscriptionId"])
                self.assertEqual(len(recv.received), 1)
                self.assertTrue(recv.received[0]["sig_ok"])
                self.assertIn("challenge", recv.received[0]["body"])

                # Non-matching worker should not deliver
                r1 = store.publish(
                    "wagtail.task.created",
                    {"task_id": "t1", "worker": "qbot", "message": "for qbot"},
                )
                self.assertEqual(r1["matched"], 0)
                self.assertEqual(len(recv.received), 1)

                # Matching worker delivers signed event
                r2 = store.publish(
                    "wagtail.task.created",
                    {
                        "task_id": "t2",
                        "worker": "dot",
                        "dispatch_repo": "example/wagtail-forum",
                        "issue_number": 2,
                        "message": "review please",
                    },
                )
                self.assertEqual(r2["matched"], 1)
                self.assertTrue(r2["deliveries"][0]["ok"])
                self.assertEqual(len(recv.received), 2)
                evt = recv.received[1]
                self.assertTrue(evt["sig_ok"])
                self.assertEqual(evt["headers"]["X-MCP-Subscription-Id"], sub["id"])
                self.assertEqual(evt["body"]["name"], "wagtail.task.created")
                self.assertEqual(evt["body"]["data"]["task_id"], "t2")

                # Persists across reload
                reloaded = MCPEventStore(state_dir=td)
                self.assertEqual(len(reloaded.list_subscriptions_safe()), 1)

                # Unsubscribe stops deliveries
                reloaded.unsubscribe({"subscriptionId": sub["id"]})
                r3 = reloaded.publish(
                    "wagtail.task.created",
                    {"task_id": "t3", "worker": "dot", "message": "after unsub"},
                )
                self.assertEqual(r3["matched"], 0)
        finally:
            recv.close()

    def test_challenge_mismatch_rejected(self) -> None:
        secret = "whsec_" + base64.b64encode(b"abcdef0123456789abcdef0123456789").decode("ascii")
        recv = _WebhookReceiver(secret, echo_challenge=False)
        try:
            store = MCPEventStore()
            with self.assertRaises(RuntimeError):
                store.subscribe(
                    {
                        "name": "wagtail.task.created",
                        "delivery": {"type": "webhook", "url": recv.url, "secret": secret},
                    }
                )
        finally:
            recv.close()

    def test_mcp_server_jsonrpc_and_internal_loopback_guard(self) -> None:
        secret = "whsec_" + base64.b64encode(b"fedcba9876543210fedcba9876543210").decode("ascii")
        recv = _WebhookReceiver(secret)
        with tempfile.TemporaryDirectory() as td:
            srv = MCPGatewayServer(
                _FakeHub(),  # type: ignore[arg-type]
                host="127.0.0.1",
                port=0,
                state_dir=pathlib.Path(td),
                passphrase="test-passphrase-123",
            ).serve_in_background()
            try:
                # JSON-RPC initialize negotiates 2026-07-28 and advertises events capability
                init_resp, sid = srv.state.handle_jsonrpc(
                    {
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "initialize",
                        "params": {"protocolVersion": "2026-07-28"},
                    },
                    session_id=None,
                )
                assert isinstance(init_resp, dict)
                self.assertEqual(init_resp["result"]["protocolVersion"], "2026-07-28")
                self.assertIn("events", init_resp["result"]["capabilities"])

                # Subscribe via JSON-RPC
                sub_resp, _ = srv.state.handle_jsonrpc(
                    {
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "events/subscribe",
                        "params": {
                            "name": "wagtail.task.created",
                            "arguments": {"worker": "dot"},
                            "delivery": {"type": "webhook", "url": recv.url, "secret": secret},
                        },
                    },
                    session_id=sid,
                    client_id="chatgpt-dot",
                )
                assert isinstance(sub_resp, dict)
                self.assertIn("subscriptionId", sub_resp["result"])

                # Internal publish via loopback succeeds
                pub_req = urllib.request.Request(
                    f"{srv.base_url}/internal/events/publish",
                    data=json.dumps(
                        {
                            "name": "wagtail.task.created",
                            "data": {"task_id": "via-http", "worker": "dot", "message": "hello dot"},
                        }
                    ).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(pub_req, timeout=5) as resp:
                    pub_out = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(pub_out["matched"], 1)
                self.assertTrue(pub_out["deliveries"][0]["ok"])

                # X-Forwarded-For must be rejected with 403 on internal endpoints
                fwd_req = urllib.request.Request(
                    f"{srv.base_url}/internal/events/subscriptions",
                    headers={"X-Forwarded-For": "1.2.3.4"},
                    method="GET",
                )
                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    urllib.request.urlopen(fwd_req, timeout=5)
                self.assertEqual(ctx.exception.code, 403)
            finally:
                srv.close()
                recv.close()


if __name__ == "__main__":
    unittest.main()

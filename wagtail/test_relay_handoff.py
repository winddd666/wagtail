"""Offline handoff recovery through actual relay, backend and edge state."""
import io
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from wagtail.weixin_channel_api import WeixinOutboxRelay
from wagtail.weixin_daemon import WeixinDaemon
from wagtail.weixin_transport import RemoteBrainHTTPBackend, WeixinStateStore


class RelayHandoffTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.relay = WeixinOutboxRelay("test-only", queue_dir=self.root / "central")
        self.edge = WeixinStateStore(self.root / "edge")
        self.backend = RemoteBrainHTTPBackend("https://example.invalid", "test-only")
        self.lose_response = False
        self.legacy = False
        self.backend._opener = Mock()
        self.backend._opener.open.side_effect = self.respond
        self.daemon = WeixinDaemon.__new__(WeixinDaemon)
        self.daemon.backend = self.backend
        self.daemon.transport = SimpleNamespace(state=self.edge)

    def respond(self, request, **kwargs):
        payload = json.loads(request.data)
        if self.legacy:
            payload.pop("handoff_version", None)
            payload.pop("ack_ids", None)
        code, message = self.relay.handle_http_pull("Bearer test-only", json.dumps(payload).encode())
        self.assertEqual(code, 200)
        if self.lose_response:
            self.lose_response = False
            raise TimeoutError("simulated connection loss after response constructed")
        return io.BytesIO(json.dumps(message).encode())

    def poll(self):
        return self.daemon._pull_central_outbox()

    def restart(self):
        self.edge = WeixinStateStore(self.root / "edge")
        self.daemon.transport.state = self.edge
        self.relay = WeixinOutboxRelay("test-only", queue_dir=self.root / "central")

    def runnable(self):
        return [json.loads(p.read_text()) for p in sorted((self.edge.dir / "outbox").glob("*.json"))]

    def test_lost_initial_response(self):
        self.relay.enqueue("ordinary reminder")
        self.lose_response = True
        self.assertEqual(self.poll(), 0)
        self.assertEqual(self.relay.pending_count(), 1)
        self.assertEqual(self.runnable(), [])
        self.poll()
        self.assertEqual(self.relay.pending_count(), 1)
        self.assertEqual(len(self.edge.pending_relay_ids()), 1)
        self.assertEqual(self.poll(), 1)
        self.assertEqual(self.relay.pending_count(), 0)
        self.assertEqual([x["text"] for x in self.runnable()], ["ordinary reminder"])

    def test_disk_failure_before_local_staging(self):
        self.relay.enqueue("ordinary reminder")
        with patch("wagtail.weixin_transport._atomic_write_json", side_effect=OSError("disk full")):
            with self.assertRaises(OSError):
                self.poll()
        self.assertEqual(self.relay.pending_count(), 1)
        self.assertEqual(self.edge.pending_relay_ids(), [])
        self.assertEqual(self.runnable(), [])
        self.poll()
        self.assertEqual(self.poll(), 1)

    def test_lost_ack_response_then_restart_and_retry(self):
        self.relay.enqueue("first")
        self.assertEqual(self.poll(), 0)
        self.assertEqual(len(self.edge.pending_relay_ids()), 1)
        self.lose_response = True
        self.assertEqual(self.poll(), 0)
        self.assertEqual(self.relay.pending_count(), 0)
        self.assertEqual(self.runnable(), [])
        self.restart()
        self.assertEqual(self.poll(), 1)
        self.assertEqual(self.poll(), 0)
        self.assertEqual(self.edge.pending_relay_ids(), [])
        self.assertEqual([x["text"] for x in self.runnable()], ["first"])
        # Model the existing drainer successfully completing the local item.
        for path in (self.edge.dir / "outbox").glob("*.json"):
            path.unlink()
        self.restart()
        self.assertEqual(self.poll(), 0)
        self.assertEqual(self.runnable(), [])

    def test_promotion_failure_after_confirmed_ack(self):
        self.relay.enqueue("image caption", image_path="picture.png")
        self.poll()
        with patch.object(self.edge, "promote_relay_item", side_effect=OSError("temporary rename failure")):
            with self.assertRaises(OSError):
                self.poll()
        self.assertEqual(self.relay.pending_count(), 0)
        self.assertEqual(len(self.edge.pending_relay_ids()), 1)
        self.assertEqual(self.runnable(), [])
        self.restart()
        self.assertEqual(self.poll(), 1)
        self.assertEqual(self.runnable()[0]["image_path"], "picture.png")
        self.assertEqual(self.poll(), 0)

    def test_partial_batch_staging_then_retry(self):
        self.relay.enqueue("first")
        self.relay.enqueue("second")
        original = self.edge.stage_relay_item
        count = 0
        def fail_second(item):
            nonlocal count
            count += 1
            if count == 2:
                raise OSError("disk full")
            return original(item)
        with patch.object(self.edge, "stage_relay_item", side_effect=fail_second):
            with self.assertRaises(OSError):
                self.poll()
        self.assertEqual(self.relay.pending_count(), 2)
        self.assertEqual(len(self.edge.pending_relay_ids()), 1)
        self.restart()
        self.assertEqual(self.poll(), 1)
        self.assertEqual(self.poll(), 1)
        self.assertEqual(self.poll(), 0)
        self.assertCountEqual([x["text"] for x in self.runnable()], ["first", "second"])

    def test_old_client_and_old_server_keep_legacy_behavior(self):
        self.relay.enqueue("legacy client")
        self.assertEqual(self.backend.pull_outbox()[0]["text"], "legacy client")
        self.assertEqual(self.relay.pending_count(), 0)
        self.legacy = True
        self.relay.enqueue("legacy server")
        self.assertEqual(self.poll(), 1)
        self.assertEqual(self.relay.pending_count(), 0)
        self.assertEqual(self.runnable()[0]["text"], "legacy server")

    def test_memory_relay_supports_same_handoff(self):
        self.relay = WeixinOutboxRelay("test-only")
        self.relay.enqueue("first")
        self.poll()
        self.assertEqual(self.relay.pending_count(), 1)
        self.assertEqual(self.poll(), 1)
        self.assertEqual(self.relay.pending_count(), 0)
        self.assertEqual(self.runnable()[0]["text"], "first")

    def test_unversioned_response_cannot_confirm_staged_item(self):
        self.relay.enqueue("staged reminder")
        self.poll()
        self.lose_response = True
        self.poll()
        self.assertEqual(self.relay.pending_count(), 0)
        self.legacy = True
        self.assertEqual(self.poll(), 0)
        self.assertEqual(len(self.edge.pending_relay_ids()), 1)
        self.assertEqual(self.runnable(), [])
        self.legacy = False
        self.assertEqual(self.poll(), 1)
        self.assertEqual(self.runnable()[0]["text"], "staged reminder")

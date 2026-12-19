import contextlib
import io
import unittest

from wagtail.tg_adapter import WagtailTelegramAdapter


class FakeAPI:
    def __init__(self):
        self.delivered = []
        self.fail = set()

    def send_message(self, chat_id, text, **kwargs):
        if (chat_id, text) in self.fail:
            raise RuntimeError("temporary send failure")
        self.delivered.append((chat_id, text))


class FakeCore:
    def __init__(self, text):
        self.item = {"event_id": "sample", "text": text}
        self.ack_mode = "success"
        self.ack_calls = []

    def pull_outbox(self):
        return [dict(self.item)] if self.item else []

    def ack_outbox(self, ids):
        self.ack_calls.append(list(ids))
        if self.ack_mode == "fail":
            raise RuntimeError("temporary ack failure")
        if self.ack_mode == "zero":
            return 0
        self.item = None
        return len(ids)


class TelegramOutboxRetryTests(unittest.TestCase):
    def adapter(self, text, owners):
        self.api = FakeAPI()
        self.core = FakeCore(text)
        return WagtailTelegramAdapter(self.api, self.core, owners)

    def test_retry_does_not_resend_to_recipient_who_already_received(self):
        adapter = self.adapter("update", {1, 2})
        self.api.fail.add((2, "update"))
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(adapter.poll_outbox_once(), 0)
        self.assertEqual(self.core.ack_calls, [])
        self.api.fail.clear()
        self.assertEqual(adapter.poll_outbox_once(), 1)
        self.assertEqual(self.api.delivered, [(1, "update"), (2, "update")])

    def test_retry_resumes_remaining_chunks_using_first_render(self):
        lines = ("A" * 3000, "B" * 3000)
        adapter = self.adapter("\n".join(lines), {1})
        self.api.fail.add((1, lines[1]))
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(adapter.poll_outbox_once(), 0)
        self.core.item["text"] = "different wording from the next core poll"
        self.api.fail.clear()
        self.assertEqual(adapter.poll_outbox_once(), 1)
        self.assertEqual(self.api.delivered, [(1, lines[0]), (1, lines[1])])

    def test_ack_transport_failure_retries_ack_without_resending(self):
        adapter = self.adapter("update", {1, 2})
        self.core.ack_mode = "fail"
        with self.assertRaisesRegex(RuntimeError, "ack"):
            adapter.poll_outbox_once()
        self.core.ack_mode = "success"
        self.assertEqual(adapter.poll_outbox_once(), 1)
        self.assertEqual(self.core.ack_calls, [["sample"], ["sample"]])
        self.assertEqual(self.api.delivered, [(1, "update"), (2, "update")])

    def test_incomplete_ack_is_not_counted_as_complete(self):
        adapter = self.adapter("update", {1})
        self.core.ack_mode = "zero"
        self.assertEqual(adapter.poll_outbox_once(), 0)
        self.core.ack_mode = "success"
        self.assertEqual(adapter.poll_outbox_once(), 1)
        self.assertEqual(self.api.delivered, [(1, "update")])

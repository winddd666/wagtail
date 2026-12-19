import io
import json
import unittest
from urllib.error import HTTPError, URLError
from unittest.mock import patch

from wagtail.tg_adapter import WagtailTelegramAdapter
from wagtail.tg_api import TelegramAPI


def rejection(code, description):
    data = json.dumps({"ok": False, "error_code": code, "description": description}).encode()
    return HTTPError("https://telegram.invalid/", code, "Rejected", None, io.BytesIO(data))


def success():
    return io.BytesIO(b'{"ok":true,"result":{"message_id":1}}')


class TelegramFormatFallbackTests(unittest.TestCase):
    def send(self, first, *, plain_expected):
        api = TelegramAPI("test-token", api_base="https://telegram.invalid")
        adapter = WagtailTelegramAdapter(api, object(), {1})
        with patch("wagtail.tg_api.urllib.request.urlopen", side_effect=[first, success()]) as mock:
            if plain_expected:
                adapter._send_rendered(1, "**notice**")
            else:
                with self.assertRaises(RuntimeError):
                    adapter._send_rendered(1, "**notice**")
        payloads = [json.loads(call.args[0].data) for call in mock.call_args_list]
        self.assertEqual([p.get("parse_mode") for p in payloads], ["HTML", None] if plain_expected else ["HTML"])
        if plain_expected:
            self.assertEqual(payloads[-1]["text"], "**notice**")

    def test_explicit_html_parse_rejection_retries_as_plain_text(self):
        self.send(rejection(400, "Bad Request: can't parse entities"), plain_expected=True)

    def test_unrelated_bad_request_does_not_retry_as_plain_text(self):
        self.send(rejection(400, "Bad Request: chat not found"), plain_expected=False)

    def test_rate_limit_does_not_send_another_request_immediately(self):
        self.send(rejection(429, "Too Many Requests"), plain_expected=False)

    def test_transport_failure_does_not_assume_telegram_rejected_markup(self):
        self.send(URLError("connection dropped"), plain_expected=False)

    def test_json_api_error_without_http_exception_uses_code(self):
        body = b'{"ok":false,"error_code":400,"description":"Bad Request: can\u0027t parse entities"}'
        self.send(io.BytesIO(body), plain_expected=True)

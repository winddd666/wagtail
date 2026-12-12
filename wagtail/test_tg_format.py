"""Regression tests for Telegram's Markdown table conversion."""
import unittest

from wagtail.tg_format import chunk_telegram_text, markdown_to_telegram_html


class TelegramTableFormatTests(unittest.TestCase):
    def test_header_without_data_is_not_discarded(self):
        raw = "| <Node> | State |\n| --- | --- |\n\nNo nodes yet."
        self.assertEqual(
            markdown_to_telegram_html(raw),
            "| &lt;Node&gt; | State |\n| --- | --- |\n\nNo nodes yet.",
        )

    def test_header_is_preserved_at_message_boundary(self):
        header = "| Node | State |\n| --- | --- |"
        raw = header + "\n| api | ready |"
        chunks = chunk_telegram_text(raw, max_len=len(header) + 1)
        self.assertEqual(chunks, [header, "| api | ready |"])
        self.assertEqual(markdown_to_telegram_html(chunks[0]), header)

    def test_populated_table_still_renders_as_card(self):
        raw = "| Node | State |\n| --- | --- |\n| api | ready |"
        self.assertEqual(
            markdown_to_telegram_html(raw),
            "• <b>api</b> — State: <code>ready</code>",
        )

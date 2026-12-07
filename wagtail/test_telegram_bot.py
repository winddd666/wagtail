"""Unit tests for wagtail.telegram_bot (allowlist, commands, HITL inline buttons, chunking, token redaction)."""

from __future__ import annotations

import pathlib
import sys
import tempfile
import unittest

ROOT_DIR = pathlib.Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from wagtail.brain import BrainReply, WagtailBrain
from wagtail.telegram_bot import WagtailTelegramBot, TelegramAPI, chunk_telegram_text, markdown_to_telegram_html


class _FakeTGAPI:
    def __init__(self):
        self.sent: list[dict] = []
        self.edited: list[dict] = []
        self.deleted: list[tuple[int, int]] = []
        self.actions: list[tuple[int, str]] = []
        self.callbacks: list[tuple[str, str]] = []

    def send_message(
        self,
        chat_id: int,
        text: str,
        *,
        reply_markup: dict | None = None,
        parse_mode: str | None = None,
        disable_notification: bool = False,
    ) -> dict:
        mid = len(self.sent) + 1
        self.sent.append({
            "message_id": mid,
            "chat_id": chat_id,
            "text": text,
            "reply_markup": reply_markup,
            "parse_mode": parse_mode,
            "disable_notification": disable_notification,
        })
        return {"message_id": mid}

    def delete_message(self, chat_id: int, message_id: int) -> bool:
        self.deleted.append((chat_id, message_id))
        return True

    def edit_message_text(
        self,
        chat_id: int,
        message_id: int,
        text: str,
        *,
        reply_markup: dict | None = None,
        parse_mode: str | None = None,
    ) -> dict:
        rec = {"chat_id": chat_id, "message_id": message_id, "text": text, "reply_markup": reply_markup, "parse_mode": parse_mode}
        self.edited.append(rec)
        for m in self.sent:
            if m["message_id"] == message_id:
                m.update(rec)
                break
        return {"message_id": message_id}

    def send_chat_action(self, chat_id: int, action: str = "typing") -> None:
        self.actions.append((chat_id, action))

    def answer_callback_query(self, callback_query_id: str, text: str = "") -> None:
        self.callbacks.append((callback_query_id, text))


class _FakeHub:
    def __init__(self):
        self.approved: list[str] = []
        self.rejected: list[str] = []

    def list_workers(self):
        return []

    def approve(self, approval_id: str, wait_s: float = 12.0):
        self.approved.append(approval_id)
        return {"ok": True, "approval_id": approval_id, "status": "succeeded"}

    def reject(self, approval_id: str):
        self.rejected.append(approval_id)
        return {"ok": True}


class TelegramBotUnitTests(unittest.TestCase):
    def test_chunk_telegram_text_splits_cleanly(self):
        long_text = "\n".join(f"line-{i:04d} " + ("x" * 60) for i in range(100))
        chunks = chunk_telegram_text(long_text, max_len=500)
        self.assertGreater(len(chunks), 5)
        for c in chunks:
            self.assertLessEqual(len(c), 500)

    def test_allowlist_blocks_strangers_and_routes_owner_commands(self):
        calls = []

        def resident_fn(messages, tools=None):
            calls.append(("resident", messages[-1]["content"]))
            return {"role": "assistant", "content": "daily answer"}

        def smart_fn(messages, tools=None):
            calls.append(("smart", messages[-1]["content"]))
            return {"role": "assistant", "content": "smart answer"}

        with tempfile.TemporaryDirectory() as tmp:
            brain = WagtailBrain(
                hub=_FakeHub(),
                state_dir=tmp,
                chat_fn=resident_fn,
                smart_chat_fn=smart_fn,
            )
            try:
                brain.core.upsert_project("wagtail", name="Wagtail")
                brain.core.create_session(session_id="ls-tg-test", project_slug="wagtail", title="TG Test")
                api = _FakeTGAPI()
                bot = WagtailTelegramBot(api, brain, allowed_user_ids={10001})

                # Non-owner must be silently ignored
                handled = bot.handle_update({"message": {"from": {"id": 99999}, "chat": {"id": 99999}, "text": "hi"}})
                self.assertFalse(handled)
                self.assertEqual(api.sent, [])
                self.assertEqual(calls, [])

                # Owner /sessions command
                self.assertTrue(
                    bot.handle_update({"message": {"from": {"id": 10001}, "chat": {"id": 10001}, "text": "/sessions"}})
                )
                self.assertIn("ls-tg-test", api.sent[-1]["text"])

                # Owner daily & /think turns
                self.assertTrue(
                    bot.handle_update({"message": {"from": {"id": 10001}, "chat": {"id": 10001}, "text": "hello"}})
                )
                self.assertTrue(
                    bot.handle_update({"message": {"from": {"id": 10001}, "chat": {"id": 10001}, "text": "/think plan"}})
                )
                self.assertEqual(calls, [("resident", "hello"), ("smart", "plan")])
                self.assertEqual(api.sent[-4]["text"], "思考中…")
                self.assertTrue(api.sent[-4]["disable_notification"])
                self.assertEqual(api.sent[-3]["text"], "daily answer")
                self.assertFalse(api.sent[-3]["disable_notification"])
                self.assertEqual(api.sent[-2]["text"], "思考中…")
                self.assertTrue(api.sent[-2]["disable_notification"])
                self.assertEqual(api.sent[-1]["text"], "smart answer")
                self.assertFalse(api.sent[-1]["disable_notification"])
                self.assertEqual(len(api.deleted), 2)
                self.assertEqual(len(api.edited), 0)
                self.assertTrue(any(act == "typing" for _, act in api.actions))
            finally:
                brain.close()

    def test_hitl_inline_keyboard_and_callback_approve(self):
        with tempfile.TemporaryDirectory() as tmp:
            hub = _FakeHub()
            brain = WagtailBrain(
                hub=hub,
                state_dir=tmp,
                chat_fn=lambda msgs, tools=None: {"role": "assistant", "content": "executed"},
            )
            try:
                # Stub a pending approval reply directly
                orig_turn = brain.turn
                brain.turn = lambda sid, text, **kw: BrainReply(
                    session_id=sid,
                    text="请确认是否执行",
                    pending_approval={"approval_id": "apr-123", "worker_id": "nju-beast", "action": "job_start", "params": {}},
                    tool_trace=[],
                    model_calls=1,
                )
                api = _FakeTGAPI()
                bot = WagtailTelegramBot(api, brain, allowed_user_ids={10001})

                bot.handle_update({"message": {"from": {"id": 10001}, "chat": {"id": 10001}, "text": "run job"}})
                markup = api.sent[-1]["reply_markup"]
                self.assertIsNotNone(markup)
                self.assertEqual(markup["inline_keyboard"][0][0]["callback_data"], "approve:apr-123")
                self.assertEqual(markup["inline_keyboard"][0][1]["callback_data"], "reject:apr-123")

                # Persist pending_approval in session store & restore real turn for followup
                st = brain.sessions.load("tg-10001")
                st["pending_approval"] = {"approval_id": "apr-123", "worker_id": "nju-beast", "action": "job_start", "params": {}}
                brain.sessions.save(st)
                brain.turn = orig_turn

                # Stranger callback ignored
                self.assertFalse(
                    bot.handle_update({
                        "callback_query": {
                            "id": "cb-bad",
                            "from": {"id": 88888},
                            "data": "approve:apr-123",
                            "message": {"chat": {"id": 10001}},
                        }
                    })
                )
                self.assertEqual(hub.approved, [])

                # Owner callback executes approve
                self.assertTrue(
                    bot.handle_update({
                        "callback_query": {
                            "id": "cb-ok",
                            "from": {"id": 10001},
                            "data": "approve:apr-123",
                            "message": {"chat": {"id": 10001}},
                        }
                    })
                )
                self.assertEqual(hub.approved, ["apr-123"])
                self.assertEqual(api.sent[-1]["text"], "executed")
            finally:
                brain.close()

    def test_markdown_to_telegram_html_renders_common_constructs(self):
        md = (
            "## 状态概览\n"
            "- **nju-beast**: `online` <ok>\n"
            "- *延迟*: ~~旧值~~ [文档](https://example.com/a?x=1&y=2)\n"
            "> 提示信息\n"
            "```python\nprint(1 < 2)\n```"
        )
        rendered = markdown_to_telegram_html(md)
        self.assertIn("<b>状态概览</b>", rendered)
        self.assertIn("<b>nju-beast</b>: <code>online</code> &lt;ok&gt;", rendered)
        self.assertIn("<i>延迟</i>: <s>旧值</s>", rendered)
        self.assertIn('<a href="https://example.com/a?x=1&amp;y=2">文档</a>', rendered)
        self.assertIn("<blockquote>提示信息</blockquote>", rendered)
        self.assertIn('<pre><code class="language-python">print(1 &lt; 2)</code></pre>', rendered)

    def test_markdown_table_renders_as_clean_cards(self):
        md = (
            "| 节点 | 状态 | 备注 |\n"
            "| :--- | :--- | :--- |\n"
            "| nju-beast | online | RTX 5060 Ti |\n"
            "| vps-dmit | online | Hub + MCP |\n"
        )
        rendered = markdown_to_telegram_html(md)
        self.assertIn("• <b>nju-beast</b> — 状态: <code>online</code> · 备注: <code>RTX 5060 Ti</code>", rendered)
        self.assertIn("• <b>vps-dmit</b> — 状态: <code>online</code> · 备注: <code>Hub + MCP</code>", rendered)
        self.assertNotIn("| :--- |", rendered)

    def test_telegram_api_redacts_token_on_network_error(self):
        api = TelegramAPI("123456:SUPER_SECRET_TG_TOKEN", api_base="http://127.0.0.1:1", timeout_s=0.2)
        with self.assertRaises(RuntimeError) as ctx:
            api.get_me()
        self.assertNotIn("SUPER_SECRET_TG_TOKEN", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()

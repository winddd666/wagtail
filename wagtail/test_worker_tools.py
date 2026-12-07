"""Unit tests for wagtail.worker_tools and WagtailBrain HITL worker dispatch."""

from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest

from wagtail.brain import WagtailBrain
from wagtail.worker_tools import ExternalWorkerTools


class _DummyHub:
    def list_workers(self):
        return []


class TestExternalWorkerTools(unittest.TestCase):
    def _seed_configs(self, base: Path) -> Path:
        wdir = base / "workers"
        wdir.mkdir(parents=True, exist_ok=True)
        (wdir / "qbot-webhook.json").write_text(
            json.dumps({"name": "qbot", "url": "https://qbot.example.com/hook", "token": "secret-qbot"}),
            encoding="utf-8",
        )
        (wdir / "dot-mail.json").write_text(
            json.dumps({
                "provider": "resend",
                "api_key": "re_secret_123",
                "from": "Wagtail <wagtail@bot.example.com>",
                "to": "inbox@example.com",
            }),
            encoding="utf-8",
        )
        return wdir

    def test_worker_list_redacts_secrets_and_check_ack_parses_pr(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            self._seed_configs(base)

            def fake_http(method, url, headers, body, timeout):
                if url.endswith("/issues/3/reactions?per_page=50"):
                    return 200, json.dumps([{"content": "eyes", "user": {"login": "dot-workerr[bot]"}}])
                if url.endswith("/pulls/3/reviews?per_page=30"):
                    return 200, json.dumps([{"state": "COMMENTED", "user": {"login": "dot-workerr[bot]"}}])
                if url.endswith("/issues/3/comments?per_page=30"):
                    return 200, "[]"
                raise AssertionError(url)

            wt = ExternalWorkerTools(base, config_dirs=[base / "workers"], http_request=fake_http)
            listed = wt.list_workers_status()
            self.assertNotIn("secret-qbot", listed)
            self.assertNotIn("re_secret_123", listed)
            data = json.loads(listed)
            by_name = {w["worker"]: w for w in data["workers"]}
            self.assertEqual(by_name["qbot"]["transport"], "webhook")
            self.assertEqual(by_name["dot"]["transport"], "resend")

            ack = json.loads(wt.check_ack("dot", "winddd666/wagtail", pr_number=3))
            self.assertTrue(ack["acked"])
            self.assertIn("reaction:eyes(dot-workerr[bot])", ack["signals"])
            self.assertIn("pr_review:COMMENTED(dot-workerr[bot])", ack["signals"])

    def test_brain_hitl_approval_and_rejection_for_worker_dispatch(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            self._seed_configs(base)
            sent_posts: list[tuple[str, dict]] = []

            def fake_http(method, url, headers, body, timeout):
                sent_posts.append((url, json.loads(body.decode("utf-8"))))
                return 200, json.dumps({"id": "ok-123"})

            step = {"n": 0}

            def fake_chat(messages, tools=None):
                step["n"] += 1
                if step["n"] == 1:
                    return {
                        "role": "assistant",
                        "content": "",
                        "tool_calls": [{
                            "id": "call-1",
                            "type": "function",
                            "function": {
                                "name": "propose_worker_dispatch",
                                "arguments": json.dumps({
                                    "worker": "dot",
                                    "dispatch_repo": "winddd666/wagtail",
                                    "pr_number": 3,
                                    "message": "Review PR #3",
                                    "reason": "请 Dot 盲审 PR #3",
                                }),
                            },
                        }],
                    }
                if step["n"] == 2:
                    return {"role": "assistant", "content": "已生成 Dot 派单申请，请点击批准。"}
                return {"role": "assistant", "content": "已通过 Resend 唤醒 Dot 审查 PR #3。"}

            brain = WagtailBrain(
                hub=_DummyHub(),  # type: ignore[arg-type]
                state_dir=base,
                chat_fn=fake_chat,
                worker_tools_factory=lambda: ExternalWorkerTools(base, config_dirs=[base / "workers"], http_request=fake_http),
            )
            try:
                r1 = brain.turn("s-worker", "让 Dot 审 PR #3")
                self.assertIsNotNone(r1.pending_approval)
                self.assertEqual(r1.pending_approval["kind"], "worker_dispatch")
                # Must NOT have sent any request before approval
                self.assertEqual(len(sent_posts), 0)

                # Approve -> executes Resend POST
                r2 = brain.resolve_approval("s-worker", approve=True)
                self.assertIsNone(r2.pending_approval)
                self.assertEqual(len(sent_posts), 1)
                self.assertEqual(sent_posts[0][0], "https://api.resend.com/emails")
                self.assertEqual(sent_posts[0][1]["subject"], "[wagtail:dot] PR #3 (winddd666/wagtail)")

                # Verify reject does not call hub or send
                step["n"] = 0
                r3 = brain.turn("s-reject", "再派一次")
                self.assertIsNotNone(r3.pending_approval)
                r4 = brain.resolve_approval("s-reject", approve=False)
                self.assertIn("已取消外部派单申请", r4.text)
                self.assertEqual(len(sent_posts), 1)
            finally:
                brain.close()


if __name__ == "__main__":
    unittest.main()

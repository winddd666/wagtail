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
                if url.endswith("/issues/3/reactions?per_page=100"):
                    return 200, json.dumps([{"content": "eyes", "user": {"login": "dot-workerr[bot]"}}])
                if url.endswith("/pulls/3/reviews?per_page=100"):
                    return 200, json.dumps([{"state": "COMMENTED", "user": {"login": "dot-workerr[bot]"}}])
                if url.endswith("/issues/3/comments?per_page=100"):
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
                self.assertTrue(sent_posts[0][1]["subject"].startswith("[wagtail:dot] PR #3 (winddd666/wagtail) [t:"))

                # Verify stale approval_id is rejected without dropping current pending
                step["n"] = 0
                r3 = brain.turn("s-reject", "再派一次")
                self.assertIsNotNone(r3.pending_approval)
                stale = brain.resolve_approval("s-reject", approve=True, approval_id="wdisp-stale-000")
                self.assertIn("已过期", stale.text)
                self.assertIsNotNone(stale.pending_approval)
                self.assertEqual(len(sent_posts), 1)
                # Real reject succeeds cleanly
                r4 = brain.resolve_approval("s-reject", approve=False, approval_id=r3.pending_approval["approval_id"])
                self.assertIn("已取消外部派单申请", r4.text)
                self.assertEqual(len(sent_posts), 1)
            finally:
                brain.close()

    def test_round_specific_ack_cross_repo_and_incomplete_cfg_validation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            wdir = base / "workers"
            wdir.mkdir(parents=True, exist_ok=True)
            # Incomplete resend config must be rejected cleanly (never KeyError)
            (wdir / "dot-mail.json").write_text(json.dumps({"provider": "resend"}), encoding="utf-8")
            wt_bad = ExternalWorkerTools(base, config_dirs=[wdir])
            listed = json.loads(wt_bad.list_workers_status())
            dot_item = next(w for w in listed["workers"] if w["worker"] == "dot")
            self.assertFalse(dot_item["configured"])

            # Cross-repo target_repo separation
            self._seed_configs(base)
            sent_qbot = []
            wt = ExternalWorkerTools(
                base,
                config_dirs=[wdir],
                http_request=lambda m, u, h, b, t: (sent_qbot.append((u, json.loads(b.decode()))), (202, "{}"))[1],
            )
            wt.execute_dispatch({
                "worker": "qbot",
                "dispatch_repo": "winddd666/wagtail-forum",
                "target_repo": "winddd666/wagtail",
                "pr_number": 4,
                "task_id": "t-round-2",
                "message": "review",
            })
            d = sent_qbot[0][1]["data"]
            self.assertEqual(d["dispatch_repo"], "winddd666/wagtail-forum")
            self.assertEqual(d["target_repo"], "winddd666/wagtail")
            self.assertEqual(d["pr_url"], "https://github.com/winddd666/wagtail/pull/4")

            # Round-specific ACK ignores stale prior eyes/review
            def fake_gh(m, u, h, b, t):
                if "/reactions" in u:
                    return 200, json.dumps([{"content": "eyes", "created_at": "2026-12-07T01:00:00Z", "user": {"login": "dot-workerr[bot]"}}])
                if "/reviews" in u:
                    return 200, json.dumps([{"state": "COMMENTED", "submitted_at": "2026-12-07T01:05:00Z", "body": "<!-- wagtail-task:t-round-1 --> old", "user": {"login": "dot-workerr[bot]"}}])
                return 200, "[]"

            wt_ack = ExternalWorkerTools(base, config_dirs=[wdir], http_request=fake_gh)
            r_old = json.loads(wt_ack.check_ack("dot", "winddd666/wagtail", pr_number=4, task_id="t-round-2", since_iso="2026-12-07T02:00:00Z"))
            self.assertFalse(r_old["acked"])
            self.assertTrue(r_old["hints"])
            r_match = json.loads(wt_ack.check_ack("dot", "winddd666/wagtail", pr_number=4, task_id="t-round-1"))
            self.assertTrue(r_match["acked"])

            # First-round task_id-only check with fresh eyes & no prior review counts as ACK
            def fake_gh_first_round(m, u, h, b, t):
                if "/reactions" in u:
                    return 200, json.dumps([{"content": "eyes", "created_at": "2026-12-07T01:00:00Z", "user": {"login": "dot-workerr[bot]"}}])
                return 200, "[]"

            wt_first = ExternalWorkerTools(base, config_dirs=[wdir], http_request=fake_gh_first_round)
            r_first = json.loads(wt_first.check_ack("dot", "winddd666/wagtail", pr_number=4, task_id="t-first"))
            self.assertTrue(r_first["acked"])

            # Re-review task_id-only check when prior review exists must NOT accept stale eyes
            r_stale_rerev = json.loads(wt_ack.check_ack("dot", "winddd666/wagtail", pr_number=4, task_id="t-round-2"))
            self.assertFalse(r_stale_rerev["acked"])

            # v4 silent re-review ACK:
            # (a) Timestamped task_id auto-infers round floor: eyes @02:10 ACKs round A (02:00),
            #     but MUST NOT ACK round B (02:30) or untimestamped opaque task_id without since_iso!
            def fake_gh_refreshed_eyes(m, u, h, b, t):
                if "/issues/4/reactions" in u:
                    return 200, json.dumps([{"content": "eyes", "created_at": "2026-12-07T02:10:00Z", "user": {"login": "dot-workerr[bot]"}}])
                if "/reviews" in u:
                    return 200, json.dumps([{"state": "COMMENTED", "submitted_at": "2026-12-07T01:05:00Z", "body": "<!-- wagtail-task:20261207-010000-r1 -->", "user": {"login": "dot-workerr[bot]"}}])
                return 200, "[]"

            wt_refreshed = ExternalWorkerTools(base, config_dirs=[wdir], http_request=fake_gh_refreshed_eyes)
            r_round_a = json.loads(wt_refreshed.check_ack("dot", "winddd666/wagtail", pr_number=4, task_id="20261207-020000-r2aaaa"))
            self.assertTrue(r_round_a["acked"])
            self.assertEqual(r_round_a["since_iso"], "2026-12-07T02:00:00Z")
            r_round_b = json.loads(wt_refreshed.check_ack("dot", "winddd666/wagtail", pr_number=4, task_id="20261207-023000-r3bbbb"))
            self.assertFalse(r_round_b["acked"])
            self.assertTrue(any("prior_reaction:eyes" in h for h in r_round_b["hints"]))
            r_opaque = json.loads(wt_refreshed.check_ack("dot", "winddd666/wagtail", pr_number=4, task_id="t-opaque-no-ts"))
            self.assertFalse(r_opaque["acked"])

            # (b) /review dot followed by /review qbot still matches dot's eyes on the /review dot comment
            def fake_gh_cmd_eyes(m, u, h, b, t):
                if "/issues/4/reactions" in u:
                    return 200, json.dumps([{"content": "eyes", "created_at": "2026-12-07T01:00:00Z", "user": {"login": "dot-workerr[bot]"}}])
                if "/reviews" in u:
                    return 200, json.dumps([{"state": "COMMENTED", "submitted_at": "2026-12-07T01:05:00Z", "body": "<!-- wagtail-task:20261207-010000-r1 -->", "user": {"login": "dot-workerr[bot]"}}])
                if "/issues/4/comments" in u:
                    return 200, json.dumps([
                        {"id": 9987, "created_at": "2026-12-07T02:00:00Z", "body": "/review dot\ncheck fix", "user": {"login": "winddd666"}},
                        {"id": 9989, "created_at": "2026-12-07T02:01:00Z", "body": "/review qbot\ncheck tests", "user": {"login": "winddd666"}},
                    ])
                if "/issues/comments/9987/reactions" in u:
                    return 200, json.dumps([{"content": "eyes", "created_at": "2026-12-07T02:00:08Z", "user": {"login": "dot-workerr[bot]"}}])
                return 200, "[]"

            wt_cmd_eyes = ExternalWorkerTools(base, config_dirs=[wdir], http_request=fake_gh_cmd_eyes)
            r_cmd_dot = json.loads(wt_cmd_eyes.check_ack("dot", "winddd666/wagtail", pr_number=4, task_id="20261207-020000-dot2"))
            self.assertTrue(r_cmd_dot["acked"])
            self.assertIn("comment_reaction:eyes(dot-workerr[bot]#c9987)", r_cmd_dot["signals"])

            # (c) execute_dispatch forwards review_round and trigger_comment_id into webhook payload
            sent_qbot.clear()
            wt.execute_dispatch({
                "worker": "qbot",
                "dispatch_repo": "winddd666/wagtail",
                "target_repo": "winddd666/wagtail",
                "pr_number": 9,
                "task_id": "20261209-034327-fbaf61",
                "review_round": "incremental",
                "head_sha": "e4e0f5f",
                "trigger_comment_id": 9989,
                "message": "incremental review",
            })
            d_inc = sent_qbot[0][1]["data"]
            self.assertEqual(d_inc["review_round"], "incremental")
            self.assertEqual(d_inc["trigger_comment_id"], 9989)
            self.assertEqual(d_inc["head_sha"], "e4e0f5f")

    def test_resolve_approval_preserves_pending_on_http_failure_and_partial_multi_worker_retry(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            self._seed_configs(base)
            fail_dot = {"fail": True}
            calls: list[str] = []

            def fake_http(method, url, headers, body, timeout):
                if "resend.com" in url:
                    calls.append("dot")
                    if fail_dot["fail"]:
                        return 502, '{"error":"upstream timeout"}'
                    return 200, '{"id":"em_ok"}'
                calls.append("qbot")
                return 202, '{"ok":true}'

            brain = WagtailBrain(
                hub=_DummyHub(),  # type: ignore[arg-type]
                state_dir=base,
                chat_fn=lambda m, tools=None: {"role": "assistant", "content": "派单已完成。"},
                worker_tools_factory=lambda: ExternalWorkerTools(base, config_dirs=[base / "workers"], http_request=fake_http),
            )
            try:
                # Multi-worker approval: qbot succeeds, dot fails -> must keep ONLY dot for retry
                st = brain.sessions.load("s-multi")
                st["pending_approval"] = {
                    "approval_id": "wdisp-multi-1",
                    "kind": "worker_dispatch",
                    "worker_id": "external:qbot,dot",
                    "action": "worker_dispatch",
                    "params": {
                        "worker": "qbot",
                        "workers": ["qbot", "dot"],
                        "dispatch_repo": "winddd666/wagtail",
                        "target_repo": "winddd666/wagtail",
                        "pr_number": 4,
                        "task_type": "review",
                        "message": "blind review",
                    },
                    "reason": "auto confirm",
                }
                brain.sessions.save(st)

                r1 = brain.resolve_approval("s-multi", approve=True, approval_id="wdisp-multi-1")
                self.assertIn("失败", r1.text)
                self.assertIsNotNone(r1.pending_approval)
                self.assertEqual(r1.pending_approval["params"]["workers"], ["dot"])
                self.assertEqual(calls, ["qbot", "dot"])

                # Retry after dot recovers -> only dot is dispatched (qbot NOT duplicated)
                fail_dot["fail"] = False
                r2 = brain.resolve_approval("s-multi", approve=True, approval_id="wdisp-multi-1")
                self.assertIsNone(r2.pending_approval)
                self.assertEqual(calls, ["qbot", "dot", "dot"])
            finally:
                brain.close()

    def test_dispatch_worker_cli_cross_repo_dot_subject(self) -> None:
        import importlib.util
        spec = importlib.util.spec_from_file_location(
            "dispatch_worker_mod",
            Path(__file__).resolve().parent.parent / "scripts" / "dispatch_worker.py",
        )
        assert spec and spec.loader
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        payload = mod.build_payload(
            event="wagtail.task",
            message="review",
            worker="dot",
            task_id="t-xrepo",
            dispatch_repo="org/forum-repo",
            target_repo="org/code-repo",
            pr_number=7,
            issue_number=None,
            issue_url=None,
            pr_url="https://github.com/org/code-repo/pull/7",
            action="review_pr",
            task_type="review",
            callback_url=None,
            extra_data={},
        )
        self.assertEqual(payload["data"]["dispatch_repo"], "org/forum-repo")
        self.assertEqual(payload["data"]["target_repo"], "org/code-repo")
        subject, body_text = mod._build_dot_doorbell_content(payload)
        self.assertEqual(subject, "[wagtail:dot] PR #7 (org/code-repo) [t:t-xrepo]")
        self.assertIn("target_repo: org/code-repo", body_text)


if __name__ == "__main__":
    unittest.main()

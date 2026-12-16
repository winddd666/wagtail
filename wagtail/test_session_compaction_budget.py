import tempfile
import unittest

from wagtail.session import SessionStore


class TestRecentPromptCompaction(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.store = SessionStore(work.name)
        self.state = self.store.load("synthetic")

    def add(self, role, content):
        self.state["recent_turns"].append({"role": role, "content": content})
        self.store.append_raw_event("synthetic", role, {"content": content})

    def assert_budget(self, turns, chars):
        kept = self.state["recent_turns"]
        self.assertLessEqual(len(kept), turns)
        self.assertLessEqual(sum(len(t["content"]) for t in kept), chars)

    def test_compacts_more_than_one_long_earlier_turn(self):
        for n in range(1, 5):
            self.add("user" if n % 2 else "assistant", str(n) * 30)
        self.add("user", "recent question")
        self.add("assistant", "recent answer")
        self.assertTrue(self.store.compact_if_needed(self.state, max_chars=40))
        self.assert_budget(12, 40)
        self.assertEqual([t["content"] for t in self.state["recent_turns"]],
                         ["recent question", "recent answer"])
        self.assertIn("111", self.state["summary"])
        self.assertIn("444", self.state["summary"])

    def test_caps_oversized_newest_exchange_keeps_both_roles_and_raw(self):
        original = ("先" + "文" * 100 + "后", "前" + "答" * 100 + "末")
        for role, content in zip(("user", "assistant"), original):
            self.add(role, content)
        self.assertTrue(self.store.compact_if_needed(self.state, max_chars=60))
        self.assert_budget(12, 60)
        self.assertEqual([t["role"] for t in self.state["recent_turns"]], ["user", "assistant"])
        self.assertEqual([t["content"][0]+t["content"][-1]
                          for t in self.state["recent_turns"]], ["先后", "前末"])
        self.store.save(self.state)
        self.assertFalse(self.store.compact_if_needed(self.store.load("synthetic"), max_chars=60))
        self.assertEqual([r["content"] for r in self.store.read_raw_events("synthetic")
                          if r["kind"] in ("user", "assistant")], list(original))

    def test_respects_custom_small_turn_limit(self):
        for text in ("one", "two", "three", "four", "five"):
            self.add("user", text)
        self.assertTrue(self.store.compact_if_needed(self.state, max_turns=2))
        self.assert_budget(2, 16000)
        self.assertEqual([t["content"] for t in self.state["recent_turns"]], ["four", "five"])

    def test_keeps_entire_latest_role_when_older_content_needs_truncation(self):
        self.add("user", "a" * 200)
        self.add("assistant", "ok")
        self.store.compact_if_needed(self.state, max_chars=48)
        self.assert_budget(12, 48)
        self.assertEqual(self.state["recent_turns"][-1]["content"], "ok")
        self.assertTrue(self.state["recent_turns"][0]["content"].startswith("a"))

    def test_unchanged_session_is_not_rewritten(self):
        self.add("user", "short")
        self.assertFalse(self.store.compact_if_needed(self.state))
        self.assertEqual([e["kind"] for e in self.store.read_raw_events("synthetic")], ["user"])


if __name__ == "__main__":
    unittest.main()

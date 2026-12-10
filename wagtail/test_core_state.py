"""Tests for WagtailCoreStore, CoreStateTools, consolidation, and WagtailBrain anti-nagging isolation."""

from __future__ import annotations

import json
import pathlib
import sys
import tempfile
import time
import unittest

ROOT_DIR = pathlib.Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from wagtail.brain import WagtailBrain
from wagtail.consolidate import consolidate_store
from wagtail.core_state import (
    ConflictError,
    WagtailCoreStore,
    MAX_ALWAYS_RULES,
    MAX_ALWAYS_RULE_CHARS,
    MAX_PROJECT_SUMMARY_CHARS,
    PolicyViolationError,
    SILENT_FRAMING,
)
from wagtail.core_tools import CoreStateTools


class _DummyHub:
    def list_workers(self):
        return [
            {
                "worker_id": "nju-beast",
                "online": True,
                "status": "idle",
                "role": "GPU compute node",
                "capabilities": ["sandbox_exec"],
            }
        ]

    def run_readonly_task(self, worker_id, task_type, params=None, wait_s=12.0):
        return {"ok": True, "worker_id": worker_id, "task_type": task_type, "params": params}


class CoreStateUnitTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = WagtailCoreStore(self.tmp.name)

    def tearDown(self):
        self.store.close()
        self.tmp.cleanup()

    def test_always_rule_budget_and_confirmation_gate(self):
        with self.assertRaises(PolicyViolationError):
            self.store.add_memory(
                kind="rule",
                scope="global",
                load_policy="always",
                title="Unconfirmed rule",
                content="Should fail without confirm",
                user_explicit_confirm=False,
            )

        with self.assertRaises(PolicyViolationError):
            self.store.add_memory(
                kind="rule",
                scope="global",
                load_policy="always",
                title="Too long",
                content="x" * (MAX_ALWAYS_RULE_CHARS + 1),
                user_explicit_confirm=True,
            )

        with self.assertRaises(PolicyViolationError):
            self.store.add_memory(
                kind="fact",
                scope="global",
                load_policy="always",
                title="Fact cannot be always",
                content="Facts belong in pull_only",
                user_explicit_confirm=True,
            )

        for i in range(MAX_ALWAYS_RULES):
            self.store.add_memory(
                memory_id=f"rule-{i}",
                kind="rule",
                scope="global",
                load_policy="always",
                title=f"Rule {i}",
                content=f"Stay concise {i}",
                user_explicit_confirm=True,
            )

        with self.assertRaises(PolicyViolationError):
            self.store.add_memory(
                kind="rule",
                scope="global",
                load_policy="always",
                title="Overflow",
                content="Exceeds max rules",
                user_explicit_confirm=True,
            )

        with self.assertRaises(PolicyViolationError):
            self.store.forget_memory("rule-0", user_explicit_confirm=False)

        forgotten = self.store.forget_memory("rule-0", user_explicit_confirm=True, reason="cleanup")
        self.assertEqual(forgotten["load_policy"], "archived")

    def test_fts5_cjk_and_special_chars_search_without_crash(self):
        self.store.upsert_project("qqbot", name="QQ Bot", primary_machine="nju-beast")
        self.store.create_session(
            session_id="ls-napcat-24h",
            project_slug="qqbot",
            title="NapCat 24h survival probe on nju-beast",
            summary_md="Verify container stability over 24h.",
            current_phase="24h-soak",
        )
        self.store.add_memory(
            kind="incident",
            scope="project",
            scope_id="qqbot",
            load_policy="pull_only",
            title="NapCat socket hang under host/network-v2",
            content="旧镜像在 systemd + proxy:7890 下出现中文日志断连，升级后恢复。",
            tags=["napcat", "nju-beast"],
        )

        # Special punctuation must not throw OperationalError
        hits_punct = self.store.search_memories("host/network-v2 proxy:7890")
        self.assertEqual(len(hits_punct), 1)

        # CJK fallback search
        hits_cjk = self.store.search_memories("中文日志断连")
        self.assertEqual(len(hits_cjk), 1)
        self.assertIn("NapCat", hits_cjk[0]["title"])

        # Session search
        sess_hits = self.store.search_sessions("napcat-24h")
        self.assertEqual(len(sess_hits), 1)
        self.assertEqual(sess_hits[0]["session_id"], "ls-napcat-24h")

    def test_context_index_zero_prose_and_optimistic_lock(self):
        self.store.upsert_project(
            "wagtail",
            name="Wagtail",
            summary_md="SECRET_PROSE_SHOULD_NOT_APPEAR_IN_INDEX",
            primary_machine="vps-dmit",
        )
        s = self.store.create_session(
            session_id="ls-kernel",
            project_slug="wagtail",
            title="State Kernel",
            summary_md="SESSION_PROSE_SHOULD_NOT_APPEAR_IN_INDEX",
            current_phase="phase-1",
        )
        self.store.add_memory(
            kind="fact",
            scope="project",
            scope_id="wagtail",
            load_policy="pull_only",
            title="Port mapping",
            content="MEMORY_PROSE_SHOULD_NOT_APPEAR_IN_INDEX",
        )

        idx = self.store.context_index()
        idx_dump = json.dumps(idx, ensure_ascii=False)
        self.assertNotIn("SECRET_PROSE_SHOULD_NOT_APPEAR_IN_INDEX", idx_dump)
        self.assertNotIn("SESSION_PROSE_SHOULD_NOT_APPEAR_IN_INDEX", idx_dump)
        self.assertNotIn("MEMORY_PROSE_SHOULD_NOT_APPEAR_IN_INDEX", idx_dump)
        self.assertEqual(idx["sessions"][0]["session_id"], "ls-kernel")
        self.assertEqual(idx["pull_only_memories"][0]["title"], "Port mapping")

        s2 = self.store.update_session("ls-kernel", current_phase="phase-2", expected_version=s["version"])
        self.assertEqual(s2["version"], 2)
        with self.assertRaises(ConflictError):
            self.store.update_session("ls-kernel", current_phase="stale", expected_version=1)

    def test_core_tools_resume_probe_and_graceful_timeout(self):
        self.store.create_session(
            session_id="ls-probe",
            project_slug="qqbot",
            title="Probe test",
            linked_workers=["nju-beast"],
            linked_jobs=["job-42"],
        )
        tools_ok = {t.name: t for t in CoreStateTools(self.store, hub=_DummyHub()).tools()}
        raw = tools_ok["session_manage"].handler(action="resume", session_id="ls-probe", source_client="gemini-web")
        res = json.loads(raw)
        self.assertTrue(res["ok"])
        self.assertEqual(res["framing"], SILENT_FRAMING)
        self.assertTrue(res["live_hub_probe"]["ok"])
        self.assertTrue(res["live_hub_probe"]["workers"]["nju-beast"]["online"])
        self.assertIn("job-42", res["live_hub_probe"]["jobs"])

        # Slow probe must degrade cleanly at timeout without hanging or blocking store
        def _slow_probe(workers, jobs):
            time.sleep(0.5)
            return {"ok": True}

        tools_timeout = {
            t.name: t
            for t in CoreStateTools(
                self.store,
                hub_probe_timeout_s=0.05,
                hub_probe_fn=_slow_probe,
            ).tools()
        }
        raw_to = tools_timeout["session_manage"].handler(action="resume", session_id="ls-probe")
        res_to = json.loads(raw_to)
        self.assertTrue(res_to["ok"])
        self.assertFalse(res_to["live_hub_probe"]["ok"])
        self.assertIn("timed out", res_to["live_hub_probe"]["error"])

    def test_brain_prompt_excludes_legacy_memory_stuffing(self):
        brain = WagtailBrain(hub=_DummyHub(), state_dir=self.tmp.name)
        try:
            # Write legacy facts.md + profile.md directly
            brain.memory.append_fact("USER_PRIVATE_RANDOM_FACT_DO_NOT_STUFF", category="personal")
            (pathlib.Path(self.tmp.name) / "profile.md").write_text("OLD_PROFILE_DUMP", encoding="utf-8")

            # Write one allowed 'always' rule + one 'pull_only' fact into WagtailCoreStore
            brain.core.add_memory(
                memory_id="rule-silent",
                kind="rule",
                scope="global",
                load_policy="always",
                title="No nagging",
                content="Never volunteer unrelated background facts.",
                user_explicit_confirm=True,
            )
            brain.core.add_memory(
                kind="fact",
                scope="global",
                load_policy="pull_only",
                title="Pull-only fact",
                content="PULL_ONLY_SHOULD_NOT_BE_IN_SYSTEM_PROMPT",
            )

            prompt = brain._build_system_prompt("")
            self.assertIn("No nagging", prompt)
            self.assertNotIn("USER_PRIVATE_RANDOM_FACT_DO_NOT_STUFF", prompt)
            self.assertNotIn("OLD_PROFILE_DUMP", prompt)
            self.assertNotIn("PULL_ONLY_SHOULD_NOT_BE_IN_SYSTEM_PROMPT", prompt)
        finally:
            brain.core.close()

    def test_consolidation_skip_dedup_rollup_and_always_protection(self):
        export_dir = pathlib.Path(self.tmp.name) / "md-export"
        self.store.upsert_project("wagtail", name="Wagtail")
        self.store.create_session(
            session_id="ls-done",
            project_slug="wagtail",
            title="Implement State Kernel",
            status="closed",
            summary_md="Built SQLite WAL store + 4 MCP tools.",
        )
        self.store.add_memory(
            memory_id="rule-keep",
            kind="rule",
            scope="global",
            load_policy="always",
            title="Always rule",
            content="Keep always rules untouched.",
            user_explicit_confirm=True,
        )
        self.store.add_memory(
            memory_id="mem-dup-old",
            kind="fact",
            scope="project",
            scope_id="wagtail",
            load_policy="pull_only",
            title="MCP port",
            content="18781 behind Caddy",
        )
        time.sleep(0.01)
        self.store.add_memory(
            memory_id="mem-dup-new",
            kind="fact",
            scope="project",
            scope_id="wagtail",
            load_policy="pull_only",
            title="MCP port",
            content="18781 behind Caddy",
        )

        llm_calls = 0

        def fake_chat(messages):
            nonlocal llm_calls
            llm_calls += 1
            return {
                "content": json.dumps(
                    {
                        "project_summaries": [
                            {"slug": "wagtail", "summary_md": "Wagtail runs on dmit-hk :18781 with SQLite state kernel."}
                        ],
                        # Even if LLM maliciously asks to archive rule-keep, consolidator MUST ignore it!
                        "archive_ids": ["rule-keep"],
                    }
                )
            }

        res1 = consolidate_store(self.store, chat_fn=fake_chat, export_dir=export_dir)
        self.assertTrue(res1["ok"])
        self.assertFalse(res1["skipped"])
        self.assertEqual(llm_calls, 1)
        self.assertEqual(len(res1["duplicates_superseded"]), 1)
        self.assertEqual(res1["duplicates_superseded"][0]["old_id"], "mem-dup-old")
        self.assertEqual(res1["updated_projects"], ["wagtail"])
        self.assertEqual(res1["archived_ids"], [])
        self.assertIsNotNone(self.store.get_memory("rule-keep"))
        self.assertEqual(self.store.get_memory("rule-keep")["load_policy"], "always")
        self.assertLessEqual(len(self.store.get_project("wagtail")["summary_md"]), MAX_PROJECT_SUMMARY_CHARS)
        self.assertTrue((export_dir / "index.md").is_file())
        self.assertTrue((export_dir / "projects" / "wagtail.md").is_file())
        self.assertTrue((export_dir / "sessions" / "ls-done.md").is_file())

        # Second run with no new events MUST skip with 0 LLM calls
        res2 = consolidate_store(self.store, chat_fn=fake_chat, export_dir=export_dir)
        self.assertTrue(res2["skipped"])
        self.assertEqual(llm_calls, 1)

    def test_session_manage_fork_preserves_parent_and_clones_context(self):
        self.store.upsert_project("wagtail", name="Wagtail")
        parent = self.store.create_session(
            session_id="ls-main-track",
            project_slug="wagtail",
            title="主线开发",
            standing_context_md="Layer-1 长期约定",
            summary_md="Layer-2 当前代码进度",
            current_phase="开发收尾",
            decisions=["保留 SQLite WAL"],
            linked_workers=["laptop-arch"],
        )
        tools = {t.name: t for t in CoreStateTools(self.store, actor="test").tools()}
        raw = tools["session_manage"].handler(
            action="fork",
            session_id=parent["session_id"],
            title="并行写文档支线",
            source_client="agyp",
        )
        res = json.loads(raw)
        self.assertTrue(res["ok"])
        self.assertEqual(res["forked_from"], "ls-main-track")
        forked = res["session"]
        self.assertNotEqual(forked["session_id"], "ls-main-track")
        self.assertEqual(forked["project_slug"], "wagtail")
        self.assertEqual(forked["title"], "并行写文档支线")
        self.assertEqual(forked["standing_context_md"], "Layer-1 长期约定")
        self.assertIn("[Forked from ls-main-track: 主线开发]", forked["summary_md"])
        self.assertIn("Layer-2 当前代码进度", forked["summary_md"])
        self.assertEqual(forked["decisions"], ["保留 SQLite WAL"])
        self.assertEqual(forked["linked_workers"], ["laptop-arch"])
        # Parent session remains untouched
        reloaded_parent = self.store.get_session("ls-main-track")
        self.assertEqual(reloaded_parent["title"], "主线开发")
        self.assertEqual(reloaded_parent["summary_md"], "Layer-2 当前代码进度")

    def test_cross_connection_sql_optimistic_lock_prevents_silent_overwrite(self):
        self.store.upsert_project("wagtail", name="Wagtail")
        self.store.create_session(session_id="ls-race", project_slug="wagtail", title="并发锁测试")
        # Open a second independent SQLite connection to the same DB file
        store2 = WagtailCoreStore(self.tmp.name)
        try:
            s1 = self.store.get_session("ls-race")
            s2 = store2.get_session("ls-race")
            self.assertEqual(s1["version"], 1)
            self.assertEqual(s2["version"], 1)

            updated1 = self.store.update_session("ls-race", current_phase="conn1", expected_version=1)
            self.assertEqual(updated1["version"], 2)
            with self.assertRaises(ConflictError):
                store2.update_session("ls-race", current_phase="conn2", expected_version=1)
            self.assertEqual(store2.get_session("ls-race")["current_phase"], "conn1")
        finally:
            store2.close()


if __name__ == "__main__":
    unittest.main()

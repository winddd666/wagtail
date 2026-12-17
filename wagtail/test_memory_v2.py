"""Unit & integration tests for Memory Kernel v2, session/project binding, and cold archival (PR-3.3B)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import gzip
import json
import pathlib
import tempfile
import unittest

from wagtail.consolidate import consolidate_store
from wagtail.core_state import WagtailCoreStore
from wagtail.core_tools import CoreStateTools
from wagtail.memory_v2 import (
    archive_cold_episodes,
    effective_confidence,
    sync_markdown_back,
)
from wagtail.session_sync import (
    _build_digest_prompt,
    match_project_evidence,
    sync_logical_sessions,
)


class _StubHub:
    def __init__(self, deltas_by_worker: dict[str, list[dict]]):
        self._deltas = deltas_by_worker

    def list_workers(self) -> list[dict]:
        return [
            {
                "worker_id": wid,
                "online": True,
                "tier": "tier1",
                "policy_mode": "sandbox_exec",
                "capabilities": ["transcript_scan", "tmux_list"],
            }
            for wid in self._deltas
        ]

    def run_readonly_task(self, worker_id: str, task_type: str, payload: dict | None = None, **_kw) -> dict:
        if task_type == "tmux_list":
            return {"status": "completed", "result": {"panes": []}}
        if task_type == "transcript_scan":
            return {"status": "completed", "result": {"deltas": self._deltas.get(worker_id, [])}}
        return {"status": "completed", "result": {}}


class TestMemoryV2AndLifecycle(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.state_dir = pathlib.Path(self._tmp.name)
        self.store = WagtailCoreStore(self.state_dir)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_confidence_decay_and_verify_refresh(self) -> None:
        now = datetime(2026, 12, 17, 12, 0, 0, tzinfo=timezone.utc)
        old_iso = (now - timedelta(days=90)).strftime("%Y-%m-%dT%H:%M:%SZ")

        # Always rules never decay
        self.assertEqual(
            effective_confidence(0.95, old_iso, kind="rule", load_policy="always", now_ts=now.timestamp()),
            0.95,
        )
        # pull_only fact decays over 90 days (2 half-lives -> ~0.225)
        decayed = effective_confidence(0.9, old_iso, verify_count=1, kind="fact", load_policy="pull_only", now_ts=now.timestamp())
        self.assertLess(decayed, 0.30)
        self.assertGreaterEqual(decayed, 0.15)

        # Higher verify_count slows decay
        slower = effective_confidence(0.9, old_iso, verify_count=4, kind="fact", load_policy="pull_only", now_ts=now.timestamp())
        self.assertGreater(slower, decayed)

        # Store-level stale detection + verify_memory refresh
        m = self.store.add_memory(
            kind="fact",
            scope="global",
            title="Old cluster IP note",
            content="Old staging box was 10.0.0.5",
            confidence=0.9,
        )
        with self.store._tx() as conn:
            conn.execute("UPDATE memory_items SET verified_at = ?, updated_at = ? WHERE id = ?", (old_iso, old_iso, m["id"]))

        stale = self.store.list_stale_memories(threshold=0.35, now_ts=now.timestamp())
        self.assertEqual([x["id"] for x in stale], [m["id"]])

        verified = self.store.verify_memory(m["id"], actor="user")
        self.assertEqual(verified["verify_count"], 2)
        self.assertGreater(verified["effective_confidence"], 0.85)

    def test_hybrid_search_ngram_and_dense_embedding(self) -> None:
        m_cjk = self.store.add_memory(
            kind="incident",
            scope="global",
            title="校园网断流导致sshfs挂载卸载",
            content="持续录音I/O必须坚持Local-First留在本地SSD，不能走网络文件系统挂载。",
            tags=["storage", "obsidian"],
        )
        m_emb = self.store.add_memory(
            kind="fact",
            scope="global",
            title="GPU thermal throttle workaround",
            content="Limit power draw to 180W during long training runs.",
            tags=["gpu"],
        )
        # Zero-dependency CJK n-gram recall for paraphrased Chinese query that exact LIKE misses
        hits_cjk = self.store.search_memories("本地SSD录音断流", hybrid=True, limit=5)
        self.assertTrue(hits_cjk)
        self.assertEqual(hits_cjk[0]["id"], m_cjk["id"])
        self.assertIn("retrieval_score", hits_cjk[0])

        # Dense embedding recall when lexical terms do not overlap at all
        self.store.set_memory_embedding(m_emb["id"], [1.0, 0.0, 0.0], model="test-embed-v1")
        self.store.set_memory_embedding(m_cjk["id"], [0.0, 1.0, 0.0], model="test-embed-v1")
        hits_emb = self.store.search_memories(
            "overheating graphics card",
            hybrid=True,
            query_embedding=[0.99, 0.05, 0.0],
            limit=5,
        )
        self.assertTrue(hits_emb)
        self.assertEqual(hits_emb[0]["id"], m_emb["id"])

    def test_session_sync_respects_unscoped_ad_hoc_conversation_in_repo_cwd(self) -> None:
        """Ad-hoc troubleshooting launched in /home/xzq/projects/nanovllm must NOT force-bind to nanovllm."""
        self.store.upsert_project(
            "nanovllm",
            name="Nano-vLLM",
            status="active",
            repo_url="https://github.com/winddd666/nanovllm",
            local_paths=["laptop-arch:/home/xzq/projects/nanovllm"],
        )
        self.store.upsert_project(
            "old-cold-proj",
            name="Old Cold Project",
            status="dormant",
        )

        # Evidence check: cwd alone is weak, detected_repos is strong
        strong, weak, _ = match_project_evidence(
            self.store.list_projects(),
            worker_id="laptop-arch",
            cwd="/home/xzq/projects/nanovllm",
        )
        self.assertEqual(strong, [])
        self.assertEqual(weak, ["nanovllm"])

        # Prompt must filter out unrelated dormant projects
        msgs = _build_digest_prompt(
            worker_id="laptop-arch",
            delta={"cwd": "/home/xzq/projects/nanovllm", "dialogue_md": "[User]\nCheck amax77"},
            prior_session_id="",
            candidate_slugs=weak,
            strong_candidate_slugs=strong,
            weak_cwd_slugs=weak,
            projects=self.store.list_projects(),
            sessions=[],
            episodes_by_session={},
        )
        prompt_payload = json.loads(msgs[1]["content"])
        slugs_in_prompt = [p["slug"] for p in prompt_payload["known_projects"]]
        self.assertIn("nanovllm", slugs_in_prompt)
        self.assertNotIn("old-cold-proj", slugs_in_prompt)
        self.assertEqual(prompt_payload["strong_project_candidates"], [])
        self.assertEqual(prompt_payload["weak_cwd_hints"], ["nanovllm"])

        # Simulate LLM explicitly returning project_slug="" for ad-hoc troubleshooting
        hub = _StubHub(
            {
                "laptop-arch": [
                    {
                        "agent_kind": "agyp",
                        "native_session_id": "nat-amax77",
                        "cursor_key": "agyp:nat-amax77",
                        "new_offset": 512,
                        "file_mtime": 1797490000.0,
                        "cwd": "/home/xzq/projects/nanovllm",
                        "git_root": "/home/xzq/projects/nanovllm",
                        "git_branch": "main",
                        "git_remote_url": "",
                        "detected_repos": [],
                        "dialogue_md": "[User]\n帮我排查一下实验室服务器 amax77 为什么连不上了\n[Assistant]\n二层 ARP 扫描确认主机已下线。",
                    }
                ]
            }
        )

        def _fake_llm(_msgs: list[dict]) -> dict:
            return {
                "content": json.dumps(
                    {
                        "disposition": "new_session",
                        "project_slug": "",
                        "title": "amax77 离线排查（临时）",
                        "current_phase": "确认离线",
                        "summary_md": "临时排查实验服务器 amax77 离线原因。",
                        "episode": {"fold": True, "title": "amax77 离线定位", "summary_md": "ARP 扫描确认离线"},
                    },
                    ensure_ascii=False,
                )
            }

        res = sync_logical_sessions(
            self.store,
            hub,
            chat_fn=_fake_llm,
            stale_days=0,
            cool_project_days=0,
        )
        self.assertEqual(len(res["created_sessions"]), 1)
        created = res["created_sessions"][0]
        # Must remain unscoped ("") rather than force-binding to nanovllm!
        self.assertEqual(created["project_slug"], "")

        # And post-hoc rebind via CoreStateTools works cleanly (both bind and unbind)
        tools = CoreStateTools(self.store)
        rebind_res = json.loads(
            tools._handle_session_manage("rebind", session_id=created["session_id"], project_slug="old-cold-proj")
        )
        self.assertTrue(rebind_res["ok"])
        self.assertEqual(rebind_res["session"]["project_slug"], "old-cold-proj")
        # Rebinding to a dormant project auto-warms it back to active
        self.assertEqual(self.store.get_project("old-cold-proj")["status"], "active")

        unbind_res = json.loads(
            tools._handle_session_manage("rebind", session_id=created["session_id"], project_slug="")
        )
        self.assertEqual(unbind_res["session"]["project_slug"], "")
        eps = self.store.list_episodes(session_id=created["session_id"])
        self.assertTrue(all(ep["project_slug"] == "" for ep in eps))

    def test_project_auto_cooling_and_archive_candidates(self) -> None:
        now = datetime(2026, 12, 17, 12, 0, 0, tzinfo=timezone.utc)
        old_20d = (now - timedelta(days=20)).strftime("%Y-%m-%dT%H:%M:%SZ")
        old_40d = (now - timedelta(days=40)).strftime("%Y-%m-%dT%H:%M:%SZ")

        self.store.upsert_project("hot-proj", name="Hot Project", status="active")
        self.store.create_session(project_slug="hot-proj", title="Active work", status="active")

        self.store.upsert_project("stale-proj", name="Stale Project", status="active")
        s_stale = self.store.create_session(project_slug="stale-proj", title="Paused work", status="paused")

        self.store.upsert_project("ancient-proj", name="Ancient Project", status="dormant")

        with self.store._tx() as conn:
            conn.execute("UPDATE projects SET updated_at = ? WHERE slug = 'stale-proj'", (old_20d,))
            conn.execute("UPDATE logical_sessions SET updated_at = ? WHERE session_id = ?", (old_20d, s_stale["session_id"]))
            conn.execute("UPDATE projects SET updated_at = ? WHERE slug = 'ancient-proj'", (old_40d,))

        res = consolidate_store(
            self.store,
            chat_fn=lambda _m: {"content": "{}"},
            force=True,
            cool_project_days=14,
            archive_candidate_days=30,
            now_ts=now.timestamp(),
        )
        cooled_slugs = [c["slug"] for c in res["cooled_projects"]]
        self.assertEqual(cooled_slugs, ["stale-proj"])
        self.assertEqual(self.store.get_project("stale-proj")["status"], "dormant")
        self.assertEqual(self.store.get_project("hot-proj")["status"], "active")

        arch_slugs = [c["slug"] for c in res["archive_candidates"]]
        self.assertIn("ancient-proj", arch_slugs)

    def test_bidirectional_markdown_sync_with_optimistic_lock_and_rule_guard(self) -> None:
        m = self.store.add_memory(
            kind="preference",
            scope="global",
            title="Editor preference",
            content="Use neovim for quick edits.",
        )
        rule = self.store.add_memory(
            kind="rule",
            scope="global",
            load_policy="always",
            title="Reply language",
            content="Reply in Chinese by default.",
            user_explicit_confirm=True,
        )
        md_dir = self.store.export_markdown(self.state_dir / "markdown-view")
        md_file = md_dir / "memories.md"
        text = md_file.read_text(encoding="utf-8")
        self.assertIn(f"<!-- wagtail-mem:{m['id']} v1 -->", text)

        # Edit both the preference and attempt to tamper with the always rule
        edited = text.replace("Use neovim for quick edits.", "Use helix or neovim for quick edits.")
        edited = edited.replace("Reply in Chinese by default.", "Reply in pirate speak.")
        md_file.write_text(edited, encoding="utf-8")

        sync_res = sync_markdown_back(self.store, md_dir)
        self.assertEqual(sync_res["updated"], [m["id"]])
        self.assertEqual(sync_res["skipped_protected"], [rule["id"]])
        self.assertEqual(sync_res["conflicts"], [])

        updated_m = self.store.get_memory(m["id"])
        self.assertEqual(updated_m["content"], "Use helix or neovim for quick edits.")
        self.assertEqual(updated_m["version"], 2)
        # Rule remained untouched
        self.assertEqual(self.store.get_memory(rule["id"])["content"], "Reply in Chinese by default.")

        # Editing stale markdown (still anchored at v1) must trigger optimistic lock conflict
        md_file.write_text(edited.replace("Use helix or neovim", "Use vim"), encoding="utf-8")
        conflict_res = sync_markdown_back(self.store, md_dir)
        self.assertEqual(len(conflict_res["conflicts"]), 1)
        self.assertEqual(conflict_res["conflicts"][0]["id"], m["id"])
        self.assertEqual(self.store.get_memory(m["id"])["content"], "Use helix or neovim for quick edits.")

    def test_cold_episode_archival_gz_and_rclone_copy(self) -> None:
        now = datetime(2026, 12, 17, 12, 0, 0, tzinfo=timezone.utc)
        old_45d = (now - timedelta(days=45)).strftime("%Y-%m-%dT%H:%M:%SZ")

        self.store.upsert_project("wagtail", name="Wagtail", status="active")
        closed_s = self.store.create_session(project_slug="wagtail", title="Old closed track", status="closed")
        active_s = self.store.create_session(project_slug="wagtail", title="Active track", status="active")

        ep_old = self.store.add_episode(
            session_id=closed_s["session_id"],
            project_slug="wagtail",
            title="Legacy migration chapter",
            summary_md="Completed legacy migration cleanly.",
            dialogue_md="[User]\nMigrate DB\n[Assistant]\nDone.",
        )
        ep_active = self.store.add_episode(
            session_id=active_s["session_id"],
            project_slug="wagtail",
            title="Live chapter",
            summary_md="In progress.",
            dialogue_md="[User]\nKeep hot",
        )
        with self.store._tx() as conn:
            conn.execute(
                "UPDATE session_episodes SET created_at = ? WHERE episode_id IN (?, ?)",
                (old_45d, ep_old["episode_id"], ep_active["episode_id"]),
            )

        rclone_cmds: list[list[str]] = []

        def _fake_rclone(cmd: list[str]):
            rclone_cmds.append(cmd)
            return None

        res = archive_cold_episodes(
            self.store,
            older_than_days=30,
            archive_dir=self.state_dir / "cold-archive",
            rclone_remote="gdrive:wagtail-archive",
            run_cmd=_fake_rclone,
            now_ts=now.timestamp(),
        )
        self.assertEqual(res["archived_episodes"], 1)
        self.assertEqual(len(res["bundles"]), 1)
        # Strictly uses `rclone copy`
        self.assertEqual(len(rclone_cmds), 1)
        self.assertEqual(rclone_cmds[0][:2], ["rclone", "copy"])

        # Verify gzipped JSONL archive integrity
        gz_path = pathlib.Path(res["bundles"][0]["local_path"])
        self.assertTrue(gz_path.is_file())
        with gzip.open(gz_path, "rt", encoding="utf-8") as f:
            archived_rows = [json.loads(line) for line in f if line.strip()]
        self.assertEqual(len(archived_rows), 1)
        self.assertEqual(archived_rows[0]["episode_id"], ep_old["episode_id"])
        self.assertIn("Migrate DB", archived_rows[0]["dialogue_md"])

        # Hot SQLite keeps TOC title/summary_md, clears dialogue_md, records archive_uri
        reloaded_old = self.store.get_episode(ep_old["episode_id"], include_dialogue=True)
        self.assertEqual(reloaded_old["title"], "Legacy migration chapter")
        self.assertEqual(reloaded_old["summary_md"], "Completed legacy migration cleanly.")
        self.assertEqual(reloaded_old["dialogue_md"], "")
        self.assertTrue(reloaded_old["archive_uri"].startswith("gdrive:wagtail-archive/wagtail/"))

        # Active session episode was untouched
        reloaded_active = self.store.get_episode(ep_active["episode_id"], include_dialogue=True)
        self.assertIn("Keep hot", reloaded_active["dialogue_md"])
        self.assertEqual(reloaded_active["archive_uri"], "")

    def test_p1_regressions_slug_traversal_blocked_and_cross_connection_atomic_locks(self) -> None:
        from wagtail.core_state import ConflictError

        # 1. _clean_slug rejects "." / ".." / path traversal
        with self.assertRaises(ValueError):
            self.store.upsert_project("..", name="Bad")
        with self.assertRaises(ValueError):
            self.store.upsert_project("a..b", name="Bad2")

        # Even if a legacy DB row somehow contains project_slug="..", cold archival stays contained inside archive_dir
        now = datetime(2026, 12, 17, 12, 0, 0, tzinfo=timezone.utc)
        old_45d = (now - timedelta(days=45)).strftime("%Y-%m-%dT%H:%M:%SZ")
        s_bad = self.store.create_session(project_slug="", title="Legacy dirty slug", status="closed")
        ep_bad = self.store.add_episode(
            session_id=s_bad["session_id"],
            project_slug="",
            title="Dirty ep",
            summary_md="sum",
            dialogue_md="[User]\nhi",
        )
        with self.store._tx() as conn:
            conn.execute(
                "UPDATE session_episodes SET project_slug = '..', created_at = ? WHERE episode_id = ?",
                (old_45d, ep_bad["episode_id"]),
            )
        archive_dir = self.state_dir / "cold-archive-safe"
        arch_res = archive_cold_episodes(
            self.store,
            older_than_days=30,
            archive_dir=archive_dir,
            now_ts=now.timestamp(),
        )
        self.assertEqual(arch_res["archived_episodes"], 1)
        written = pathlib.Path(arch_res["bundles"][0]["local_path"]).resolve()
        self.assertTrue(written.is_relative_to(archive_dir.resolve()))
        self.assertTrue(written.is_file())

        # 2. Cross-connection optimistic locks & atomic verify_memory
        store2 = WagtailCoreStore(self.state_dir)
        try:
            m = self.store.add_memory(
                kind="fact",
                scope="global",
                title="Lock test",
                content="v1 content",
            )
            # Connection 2 updates v1 -> v2
            store2.update_memory_content(m["id"], content="v2 from B", expected_version=1)
            # Connection 1 attempting stale expected_version=1 must raise ConflictError
            with self.assertRaises(ConflictError):
                self.store.update_memory_content(m["id"], content="v2 from A", expected_version=1)
            self.assertEqual(self.store.get_memory(m["id"])["content"], "v2 from B")

            # Two back-to-back cross-connection verifies preserve both increments (1 -> 2 -> 3)
            self.store.verify_memory(m["id"])
            v_final = store2.verify_memory(m["id"])
            self.assertEqual(v_final["verify_count"], 3)

            # Cross-connection rebind_session_project optimistic lock
            self.store.upsert_project("p1", name="P1", status="active")
            self.store.upsert_project("p2", name="P2", status="active")
            sess = self.store.create_session(project_slug="", title="Race sess", status="active")
            store2.rebind_session_project(sess["session_id"], "p1", expected_version=1)
            with self.assertRaises(ConflictError):
                self.store.rebind_session_project(sess["session_id"], "p2", expected_version=1)
            self.assertEqual(self.store.get_session(sess["session_id"])["project_slug"], "p1")
        finally:
            store2.close()


if __name__ == "__main__":
    unittest.main()

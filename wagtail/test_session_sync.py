"""Tests for Logical Session Three-Layer LCM Zoom, transcript_scan, and session_sync."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import os
import pathlib
import sqlite3
import sys
import tempfile
import threading
import time
import unittest

ROOT_DIR = pathlib.Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from wagtail.brain import WagtailBrain
from wagtail.control_plane import ControlPlaneServer, ControlPlaneState
from wagtail.core_state import SILENT_FRAMING, WagtailCoreStore
from wagtail.core_tools import CoreStateTools
from wagtail.hub_tools import HubClient
from wagtail.protocol import MUTATING_TASK_TYPES, validate_task_payload
from wagtail.session_sync import sync_logical_sessions
from wagtail.telegram_bot import WagtailTelegramBot
from wagtail.worker_py import PythonWorker


class _FakeTelegramAPI:
    def __init__(self):
        self.sent: list[dict] = []
        self.deleted: list[tuple[int, int]] = []
        self._next_id = 100

    def send_message(self, chat_id: int, text: str, **kwargs) -> dict:
        mid = self._next_id
        self._next_id += 1
        rec = {"message_id": mid, "chat_id": chat_id, "text": text, **kwargs}
        self.sent.append(rec)
        return {"message_id": mid}

    def delete_message(self, chat_id: int, message_id: int) -> bool:
        self.deleted.append((chat_id, message_id))
        return True

    def send_chat_action(self, chat_id: int, action: str = "typing") -> None:
        pass


class _InProcessHubBridge:
    """Routes HubClient-compatible readonly calls directly into an in-process PythonWorker."""

    def __init__(self, worker_id: str, worker: PythonWorker, *, pane_cwd: str = ""):
        self.worker_id = worker_id
        self.worker = worker
        self.pane_cwd = pane_cwd

    def list_workers(self) -> list[dict]:
        return [
            {
                "worker_id": self.worker_id,
                "online": True,
                "tier": "tier1",
                "policy_mode": "sandbox_exec",
                "status": "idle",
                "capabilities": ["shell_exec", "transcript_scan", "tmux_list"],
            }
        ]

    def run_readonly_task(self, worker_id: str, task_type: str, params: dict | None = None, wait_s: float = 10.0) -> dict:
        if worker_id != self.worker_id:
            raise KeyError(worker_id)
        if task_type == "tmux_list":
            panes = []
            if self.pane_cwd:
                panes.append(
                    {
                        "target": "agy-dev:0.0",
                        "cwd": self.pane_cwd,
                        "agent": "agyp",
                        "git_branch": "feat/lcm",
                    }
                )
            return {
                "task_id": "task-tmux",
                "worker_id": worker_id,
                "type": task_type,
                "status": "completed",
                "result": {"running": True, "pane_count": len(panes), "panes": panes},
                "error": "",
            }
        clean = validate_task_payload(task_type, params or {})
        ok, res, err = self.worker.execute_task({"type": task_type, "params": clean})
        if not ok:
            return {
                "task_id": "task-scan",
                "worker_id": worker_id,
                "type": task_type,
                "status": "failed",
                "result": None,
                "error": err,
            }
        return {
            "task_id": "task-scan",
            "worker_id": worker_id,
            "type": task_type,
            "status": "completed",
            "result": res or {},
            "error": "",
        }


class LogicalSessionLCMTests(unittest.TestCase):
    def test_legacy_db_schema_migration_and_three_layer_lcm_roundtrip(self):
        with tempfile.TemporaryDirectory() as tmp:
            legacy_db = pathlib.Path(tmp) / "wagtail_core.db"
            conn = sqlite3.connect(str(legacy_db))
            conn.executescript(
                """
                CREATE TABLE projects (
                    slug TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'active',
                    summary_md TEXT NOT NULL DEFAULT '',
                    repo_url TEXT NOT NULL DEFAULT '',
                    primary_machine TEXT NOT NULL DEFAULT '',
                    tags_json TEXT NOT NULL DEFAULT '[]',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE logical_sessions (
                    session_id TEXT PRIMARY KEY,
                    project_slug TEXT NOT NULL DEFAULT '',
                    title TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'active',
                    summary_md TEXT NOT NULL DEFAULT '',
                    current_phase TEXT NOT NULL DEFAULT '',
                    next_actions_json TEXT NOT NULL DEFAULT '[]',
                    open_questions_json TEXT NOT NULL DEFAULT '[]',
                    decisions_json TEXT NOT NULL DEFAULT '[]',
                    linked_workers_json TEXT NOT NULL DEFAULT '[]',
                    linked_jobs_json TEXT NOT NULL DEFAULT '[]',
                    source_client TEXT NOT NULL DEFAULT '',
                    version INTEGER NOT NULL DEFAULT 1,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                INSERT INTO projects VALUES (
                    'wagtail', 'Wagtail', 'active', 'Phase 1 baseline',
                    'https://github.com/winddd666/wagtail', 'vps-main', '[]',
                    '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z'
                );
                INSERT INTO logical_sessions VALUES (
                    'ls-legacy', 'wagtail', 'Legacy Session', 'active', 'Old summary',
                    'phase-1', '[]', '[]', '[]', '[]', '[]', 'agyp', 1,
                    '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z'
                );
                """
            )
            conn.commit()
            conn.close()

            store = WagtailCoreStore(tmp)
            try:
                proj = store.upsert_project("wagtail", local_paths=["dev-host:/work/wagtail"])
                self.assertEqual(proj["local_paths"], ["dev-host:/work/wagtail"])

                sess = store.update_session(
                    "ls-legacy",
                    standing_context_md="STANDING_SECRET_CONSENSUS: MVP-first, freeze scope into issues.",
                    summary_md="RECENT_HIGH_RES_CONTEXT: Working on LCM episodes.",
                    upsert_bindings=[
                        {
                            "worker_id": "dev-host",
                            "agent": "agyp",
                            "native_id": "conv-1",
                            "branch": "feat/lcm",
                            "tmux_target": "agy:0.0",
                            "last_active_at": "2026-12-09T06:00:00Z",
                        }
                    ],
                )
                self.assertIn("MVP-first", sess["standing_context_md"])
                self.assertEqual(sess["active_bindings"][0]["branch"], "feat/lcm")

                ep = store.add_episode(
                    episode_id="ep-pr6",
                    session_id="ls-legacy",
                    title="PR #6 tmux 托管与 Keep-Alive 45s 断连修复",
                    summary_md="修复空闲连接重连延迟与 30 分钟审批续期。",
                    dialogue_md="[User]\n为什么 gpu-worker 卡在 dispatched？\n\n[Assistant]\n根因是 NAT 丢弃了空闲 Keep-Alive 连接。",
                    worker_id="dev-host",
                    agent_kind="agyp",
                    native_session_id="conv-1",
                    git_branch="feat/tmux",
                )
                self.assertEqual(ep["episode_id"], "ep-pr6")

                # Zero-prose invariant on context_index
                idx = store.context_index()
                idx_json = json.dumps(idx, ensure_ascii=False)
                self.assertNotIn("STANDING_SECRET_CONSENSUS", idx_json)
                self.assertNotIn("RECENT_HIGH_RES_CONTEXT", idx_json)
                self.assertNotIn("NAT 丢弃", idx_json)
                self.assertEqual(idx["sessions"][0]["episode_count"], 1)

                # Search episodes by English FTS5 and Chinese LIKE fallback
                self.assertEqual(len(store.search_episodes("Keep-Alive", session_id="ls-legacy")), 1)
                self.assertEqual(len(store.search_episodes("空闲连接重连", session_id="ls-legacy")), 1)

                # CoreStateTools resume omits raw dialogue_md, while expand retrieves it losslessly
                tools = {t.name: t for t in CoreStateTools(store).tools()}
                resumed = json.loads(tools["session_manage"].handler(action="resume", session_id="ls-legacy"))
                self.assertTrue(resumed["ok"])
                self.assertEqual(resumed["framing"], SILENT_FRAMING)
                self.assertEqual(len(resumed["episodes_toc"]), 1)
                self.assertNotIn("dialogue_md", resumed["episodes_toc"][0])

                expanded = json.loads(tools["session_manage"].handler(action="expand", episode_id="ep-pr6"))
                self.assertTrue(expanded["ok"])
                self.assertIn("NAT 丢弃了空闲 Keep-Alive 连接", expanded["episode"]["dialogue_md"])
            finally:
                store.close()

    def test_worker_transcript_scan_agyp_codexp_redaction_and_git_detection(self):
        self.assertNotIn("transcript_scan", MUTATING_TASK_TYPES)
        with tempfile.TemporaryDirectory() as tmp:
            base = pathlib.Path(tmp)
            token_path = base / "w.tok"
            token_path.write_text("tok-1234567890\n", encoding="utf-8")

            # ControlPlane rejects transcript_scan on tier0 and non-sandbox_exec workers
            cp = ControlPlaneState(state_dir=base / "cp")
            cp.enroll_worker("vps-edge", token="t0")
            cp.register_worker("vps-edge", {"tier": "tier0", "policy_mode": "observe_only", "capabilities": ["host_metrics"]})
            with self.assertRaises(PermissionError):
                cp.request_task("vps-edge", "transcript_scan", {})
            cp.enroll_worker("obs-box", token="t1")
            with self.assertRaises(PermissionError):
                cp.request_task("obs-box", "transcript_scan", {})

            # Set up two fake workspaces: startup 'nova' vs actual target git repo 'wagtail'
            startup_dir = pathlib.Path("/tmp") / f"wagtail-test-nova-{os.getpid()}"
            target_repo = pathlib.Path("/tmp") / f"wagtail-test-repo-{os.getpid()}"
            agy_brain = base / "agy-brain"
            codex_sess = base / "codex-sessions"
            try:
                startup_dir.mkdir(parents=True, exist_ok=True)
                (target_repo / ".git").mkdir(parents=True, exist_ok=True)
                (target_repo / ".git" / "HEAD").write_text("ref: refs/heads/feat/lcm\n", encoding="utf-8")
                (target_repo / ".git" / "config").write_text(
                    '[remote "origin"]\n\turl = git@github.com:winddd666/wagtail.git\n',
                    encoding="utf-8",
                )
                target_file = target_repo / "wagtail" / "core_state.py"
                target_file.parent.mkdir(parents=True, exist_ok=True)
                target_file.write_text("# core\n", encoding="utf-8")

                # 1. agyp transcript with XML tags, SYSTEM_MESSAGE noise, secrets, and partial trailing line
                conv_log = agy_brain / "conv-abc" / ".system_generated" / "logs" / "transcript.jsonl"
                conv_log.parent.mkdir(parents=True, exist_ok=True)
                agy_lines = [
                    json.dumps(
                        {
                            "type": "USER_INPUT",
                            "content": (
                                "<USER_REQUEST>\n我们喜欢在一个 session 里继续，因为规划和偏好不用重复；"
                                "另外测试 token 是 sk-1234567890abcdefghijklmnop 和 ghp_1234567890abcdefghijklmnop\n"
                                "</USER_REQUEST>\n<ADDITIONAL_METADATA>time</ADDITIONAL_METADATA>"
                            ),
                        },
                        ensure_ascii=False,
                    ),
                    json.dumps(
                        {
                            "type": "USER_INPUT",
                            "content": "The following is a <SYSTEM_MESSAGE> background wakeup",
                        }
                    ),
                    json.dumps({"type": "PLANNER_RESPONSE", "content": "先读一下文件。"}),
                    json.dumps(
                        {
                            "type": "PLANNER_RESPONSE",
                            "content": f"已在 file://{target_file} 实现三层 LCM 变焦结构，保留常驻默契与折叠章节。",
                        },
                        ensure_ascii=False,
                    ),
                ]
                partial_tail = '{"type": "USER_INPUT", "content": "<USER_REQUEST>未写完的半行"}'
                conv_log.write_text("\n".join(agy_lines) + "\n" + partial_tail, encoding="utf-8")

                # 2. codexp rollout with session_meta, boilerplate, huge function_call_output, and real dialogue
                rollout = codex_sess / "2026" / "12" / "09" / "rollout-2026-12-09T01-00-00-uuid1.jsonl"
                rollout.parent.mkdir(parents=True, exist_ok=True)
                codex_lines = [
                    json.dumps({"type": "session_meta", "payload": {"id": "uuid1", "cwd": str(target_repo)}}),
                    json.dumps(
                        {
                            "type": "response_item",
                            "payload": {
                                "type": "message",
                                "role": "user",
                                "content": [{"type": "input_text", "text": "<environment_context>skip</environment_context>"}],
                            },
                        }
                    ),
                    json.dumps(
                        {
                            "type": "response_item",
                            "payload": {
                                "type": "function_call_output",
                                "output": "B" * 200000,
                            },
                        }
                    ),
                    json.dumps(
                        {
                            "type": "response_item",
                            "payload": {
                                "type": "message",
                                "role": "user",
                                "content": [{"type": "input_text", "text": "帮我检查 password=mySuperSecretPassword12345 的脱敏"}],
                            },
                        },
                        ensure_ascii=False,
                    ),
                    json.dumps(
                        {
                            "type": "response_item",
                            "payload": {
                                "type": "message",
                                "role": "assistant",
                                "content": [{"type": "output_text", "text": "脱敏规则已补齐并通过验证。"}],
                            },
                        },
                        ensure_ascii=False,
                    ),
                ]
                rollout.write_text("\n".join(codex_lines) + "\n", encoding="utf-8")

                obs_worker = PythonWorker(
                    server_url="http://127.0.0.1:9999",
                    worker_id="obs",
                    token="tok",
                    policy_mode="observe_only",
                    allow_insecure_http=True,
                )
                try:
                    ok_obs, _, err_obs = obs_worker.execute_task({"type": "transcript_scan", "params": {}})
                    self.assertFalse(ok_obs)
                    self.assertIn("policy_denied", err_obs)
                finally:
                    obs_worker.close()

                worker = PythonWorker(
                    server_url="http://127.0.0.1:9999",
                    worker_id="dev-host",
                    token="tok",
                    policy_mode="sandbox_exec",
                    workspace_dir=startup_dir,
                    allow_insecure_http=True,
                    transcript_roots=[
                        {"agent": "agyp", "path": str(agy_brain)},
                        {"agent": "codexp", "path": str(codex_sess)},
                    ],
                )
                try:
                    ok, res, err = worker.execute_task({"type": "transcript_scan", "params": {"max_files": 5}})
                    self.assertTrue(ok, err)
                    by_agent = {d["agent_kind"]: d for d in res["deltas"]}
                    self.assertEqual(set(by_agent), {"agyp", "codexp"})

                    agy_d = by_agent["agyp"]
                    self.assertEqual(agy_d["git_root"], str(target_repo.resolve()))
                    self.assertEqual(agy_d["git_branch"], "feat/lcm")
                    self.assertIn("winddd666/wagtail", agy_d["git_remote_url"])
                    self.assertIn("规划和偏好不用重复", agy_d["dialogue_md"])
                    self.assertNotIn("SYSTEM_MESSAGE", agy_d["dialogue_md"])
                    self.assertNotIn("sk-1234567890", agy_d["dialogue_md"])
                    self.assertNotIn("ghp_1234567890", agy_d["dialogue_md"])
                    self.assertNotIn("未写完的半行", agy_d["dialogue_md"])
                    self.assertLess(agy_d["new_offset"], conv_log.stat().st_size)

                    codex_d = by_agent["codexp"]
                    self.assertNotIn("environment_context", codex_d["dialogue_md"])
                    self.assertNotIn("mySuperSecretPassword12345", codex_d["dialogue_md"])
                    self.assertIn("脱敏规则已补齐", codex_d["dialogue_md"])

                    # Finish writing the trailing newline on agyp transcript; next scan reads ONLY the completed tail
                    with conv_log.open("ab") as fh:
                        fh.write(b"\n")
                    cursors = {
                        agy_d["cursor_key"]: agy_d["new_offset"],
                        codex_d["cursor_key"]: codex_d["new_offset"],
                    }
                    ok2, res2, _ = worker.execute_task({"type": "transcript_scan", "params": {"cursors": cursors}})
                    self.assertTrue(ok2)
                    self.assertEqual(len(res2["deltas"]), 1)
                    self.assertIn("未写完的半行", res2["deltas"][0]["dialogue_md"])
                finally:
                    worker.close()
            finally:
                for cleanup_dir in (startup_dir, target_repo):
                    if cleanup_dir.exists():
                        for p in sorted(cleanup_dir.rglob("*"), reverse=True):
                            if p.is_file() or p.is_symlink():
                                p.unlink(missing_ok=True)
                            elif p.is_dir():
                                p.rmdir()
                        cleanup_dir.rmdir()

    def test_end_to_end_session_sync_metabolism_chapter_folding_and_telegram_commands(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = pathlib.Path(tmp)
            state_dir = base / "state"
            agy_brain = base / "agy-brain"
            repo_dir = pathlib.Path("/tmp") / f"wagtail-sync-repo-{os.getpid()}"
            try:
                (repo_dir / ".git").mkdir(parents=True, exist_ok=True)
                (repo_dir / ".git" / "HEAD").write_text("ref: refs/heads/feat/lcm\n", encoding="utf-8")
                (repo_dir / ".git" / "config").write_text(
                    '[remote "origin"]\n\turl = https://github.com/winddd666/wagtail.git\n',
                    encoding="utf-8",
                )
                sample_py = repo_dir / "wagtail" / "session_sync.py"
                sample_py.parent.mkdir(parents=True, exist_ok=True)
                sample_py.write_text("# sync\n", encoding="utf-8")

                conv_log = agy_brain / "conv-main" / ".system_generated" / "logs" / "transcript.jsonl"
                conv_log.parent.mkdir(parents=True, exist_ok=True)
                conv_log.write_text(
                    "\n".join(
                        [
                            json.dumps(
                                {"type": "USER_INPUT", "content": "<USER_REQUEST>阶段二先打通 Logical Session MVP，冷归档留到 Issue #10</USER_REQUEST>"},
                                ensure_ascii=False,
                            ),
                            json.dumps(
                                {"type": "PLANNER_RESPONSE", "content": f"明白，已在 {sample_py} 启动三层 LCM 结构实现。"},
                                ensure_ascii=False,
                            ),
                        ]
                    )
                    + "\n",
                    encoding="utf-8",
                )

                worker = PythonWorker(
                    server_url="http://127.0.0.1:9999",
                    worker_id="dev-box",
                    token="tok",
                    policy_mode="sandbox_exec",
                    allow_insecure_http=True,
                    transcript_roots=[{"agent": "agyp", "path": str(agy_brain)}],
                )
                hub = _InProcessHubBridge("dev-box", worker, pane_cwd=str(repo_dir))

                digest_responses: list = [
                    # Round 1: create continuous wagtail session
                    {
                        "content": json.dumps(
                            {
                                "disposition": "new_session",
                                "project_slug": "wagtail",
                                "title": "Wagtail 二阶段主线演进",
                                "current_phase": "logical-session-mvp",
                                "standing_context_md": "二阶段走 MVP 优先；新点子冻结进 Issue（#5/#7/#8/#10）；否决按单 PR 切碎工单。",
                                "summary_md": "确定三层 LCM 连续会话方案，开始编写 session_sync.py。",
                                "decisions": ["采用常驻默契 + 近期高清现场 + 历史章节折叠", "完整原文冷归档拆分至 Issue #10"],
                                "next_actions": ["完成 session_sync 单测并提 PR"],
                                "open_questions": [],
                                "episode": {
                                    "fold": False,
                                    "title": "Logical Session 三层 LCM 方案定稿",
                                    "summary_md": "对齐前后台分工与热冷分层存储。",
                                },
                            },
                            ensure_ascii=False,
                        )
                    },
                    # Round 2 attempt 1: transient LLM failure -> must NOT advance cursor!
                    RuntimeError("transient gateway 502"),
                    # Round 2 retry: continuing same sub-topic (fold=False -> appends to ep 1)
                    {
                        "content": json.dumps(
                            {
                                "disposition": "update_session",
                                "target_session_id": "AUTO_FILL",
                                "project_slug": "wagtail",
                                "current_phase": "logical-session-testing",
                                "standing_context_md": "二阶段走 MVP 优先；新点子冻结进 Issue（#5/#7/#8/#10）；否决按单 PR 切碎工单。",
                                "summary_md": "补齐 transcript_scan 脱敏与字节水位幂等测试。",
                                "decisions": ["采用常驻默契 + 近期高清现场 + 历史章节折叠", "完整原文冷归档拆分至 Issue #10"],
                                "next_actions": ["提交 PR 触发 v4 盲审"],
                                "episode": {
                                    "fold": False,
                                    "title": "Logical Session 三层 LCM 方案与单测实现",
                                    "summary_md": "完成核心实现与单测覆盖。",
                                },
                            },
                            ensure_ascii=False,
                        )
                    },
                    # Round 3: milestone wrapped up / shifted to WeChat MVP -> fold=True creates chapter 2 on SAME session
                    {
                        "content": json.dumps(
                            {
                                "disposition": "update_session",
                                "target_session_id": "AUTO_FILL",
                                "project_slug": "wagtail",
                                "current_phase": "wechat-entry-mvp",
                                "standing_context_md": "二阶段走 MVP 优先；新点子冻结进 Issue（#5/#7/#8/#10）；否决按单 PR 切碎工单。",
                                "summary_md": "Logical Session MVP 已合入，切入微信入口 MVP 链路调研。",
                                "next_actions": ["打通微信消息收发最小闭环"],
                                "episode": {
                                    "fold": True,
                                    "title": "PR #11 Logical Session MVP 合入并切入微信入口",
                                    "summary_md": "Logical Session 闭环上线，开启微信入口 MVP。",
                                },
                            },
                            ensure_ascii=False,
                        )
                    },
                ]

                created_sid_holder: list[str] = []

                def _fake_digest_chat(messages: list[dict]) -> dict:
                    nxt = digest_responses.pop(0)
                    if isinstance(nxt, Exception):
                        raise nxt
                    if created_sid_holder and "AUTO_FILL" in nxt["content"]:
                        return {"content": nxt["content"].replace("AUTO_FILL", created_sid_holder[0])}
                    return nxt

                brain = WagtailBrain(hub=hub, state_dir=state_dir, chat_fn=_fake_digest_chat, smart_chat_fn=_fake_digest_chat)
                try:
                    brain.core.upsert_project("wagtail", name="Wagtail", repo_url="https://github.com/winddd666/wagtail")
                    # Seed an 10-day-old active session to test 7-day quiet auto-pause
                    stale_sess = brain.core.create_session(session_id="ls-stale-10d", project_slug="mc", title="Old Sim")
                    with brain.core._tx() as conn:
                        conn.execute(
                            "UPDATE logical_sessions SET updated_at = '2026-11-20T00:00:00Z' WHERE session_id = ?",
                            (stale_sess["session_id"],),
                        )

                    # Round 1 via Telegram /sync
                    api = _FakeTelegramAPI()
                    bot = WagtailTelegramBot(api, brain, allowed_user_ids={10001}, session_sync_interval_s=0)
                    self.assertTrue(
                        bot.handle_update({"message": {"from": {"id": 10001}, "chat": {"id": 10001}, "text": "/sync"}})
                    )
                    self.assertEqual(len(api.deleted), 1)  # placeholder cleaned up
                    sync_reply = api.sent[-1]["text"]
                    self.assertIn("Logical Session 同步完成", sync_reply)
                    self.assertIn("ls-stale-10d", sync_reply)
                    self.assertEqual(brain.core.get_session("ls-stale-10d")["status"], "paused")

                    # Project auto-learned worker local_path from git remote match
                    self.assertIn(f"dev-box:{repo_dir.resolve()}", brain.core.get_project("wagtail")["local_paths"])

                    active_list = brain.core.list_sessions(status="active")
                    self.assertEqual(len(active_list), 1)
                    main_sid = active_list[0]["session_id"]
                    created_sid_holder.append(main_sid)
                    self.assertEqual(active_list[0]["active_bindings"][0]["tmux_target"], "agy-dev:0.0")
                    self.assertEqual(len(brain.core.list_episodes(session_id=main_sid)), 1)

                    # Append new turns to conv_log; Round 2 attempt 1 fails -> cursor must NOT advance
                    with conv_log.open("a", encoding="utf-8") as fh:
                        fh.write(
                            json.dumps({"type": "USER_INPUT", "content": "<USER_REQUEST>补上脱敏单测</USER_REQUEST>"}, ensure_ascii=False)
                            + "\n"
                            + json.dumps({"type": "PLANNER_RESPONSE", "content": "单测已全部变绿。"}, ensure_ascii=False)
                            + "\n"
                        )
                    cur_before_fail = brain.core.list_transcript_cursors(worker_id="dev-box")[0]["byte_offset"]
                    res_fail = sync_logical_sessions(brain.core, hub, chat_fn=_fake_digest_chat, min_idle_s=0)
                    self.assertTrue(res_fail["errors"])
                    self.assertEqual(
                        brain.core.list_transcript_cursors(worker_id="dev-box")[0]["byte_offset"],
                        cur_before_fail,
                    )

                    # Round 2 retry succeeds with fold=False -> appends to episode 1 (still 1 episode!)
                    res_ok2 = sync_logical_sessions(brain.core, hub, chat_fn=_fake_digest_chat, min_idle_s=0)
                    self.assertFalse(res_ok2["errors"])
                    eps_after_r2 = brain.core.list_episodes(session_id=main_sid, include_dialogue=True)
                    self.assertEqual(len(eps_after_r2), 1)
                    self.assertIn("阶段二先打通", eps_after_r2[0]["dialogue_md"])
                    self.assertIn("补上脱敏单测", eps_after_r2[0]["dialogue_md"])

                    # Round 3 with fold=True -> creates chapter 2 while keeping SAME session & standing consensus
                    with conv_log.open("a", encoding="utf-8") as fh:
                        fh.write(
                            json.dumps({"type": "USER_INPUT", "content": "<USER_REQUEST>现在切入微信入口 MVP</USER_REQUEST>"}, ensure_ascii=False)
                            + "\n"
                            + json.dumps({"type": "PLANNER_RESPONSE", "content": "好，开始梳理微信通道接入。"}, ensure_ascii=False)
                            + "\n"
                        )
                    res_ok3 = sync_logical_sessions(brain.core, hub, chat_fn=_fake_digest_chat, min_idle_s=0)
                    self.assertEqual(res_ok3["episodes_recorded"][0]["mode"], "created")
                    eps_after_r3 = brain.core.list_episodes(session_id=main_sid, include_dialogue=False)
                    self.assertEqual(len(eps_after_r3), 2)
                    refreshed_sess = brain.core.get_session(main_sid)
                    self.assertIn("否决按单 PR 切碎工单", refreshed_sess["standing_context_md"])

                    # Telegram /sessions shows active binding + 2 chapters, and Morning Brief includes active session
                    self.assertTrue(
                        bot.handle_update({"message": {"from": {"id": 10001}, "chat": {"id": 10001}, "text": "/sessions"}})
                    )
                    sessions_card = api.sent[-1]["text"]
                    self.assertIn("2章", sessions_card)
                    self.assertIn("dev-box", sessions_card)
                    self.assertIn("agy-dev:0.0", sessions_card)

                    brief_text, _ = brain.watcher.build_brief(
                        "morning",
                        now_dt=datetime(2026, 12, 9, 8, 30, tzinfo=timezone.utc),
                    )
                    self.assertIn("进行中的项目会话", brief_text)
                    self.assertIn(main_sid, brief_text)
                    self.assertIn("wechat-entry-mvp", brief_text)
                finally:
                    brain.core.close()
                    brain.watch_store.close()
                    worker.close()
            finally:
                if repo_dir.exists():
                    for p in sorted(repo_dir.rglob("*"), reverse=True):
                        if p.is_file() or p.is_symlink():
                            p.unlink(missing_ok=True)
                        elif p.is_dir():
                            p.rmdir()
                    repo_dir.rmdir()

    def test_review_p1_regressions_real_hub_batching_cross_store_lock_and_url_redaction(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = pathlib.Path(tmp)
            cp_dir = base / "cp"
            store_dir = base / "state"
            agy_brain = base / "agy-brain"
            repo_dir = pathlib.Path("/tmp") / f"wagtail-p1-repo-{os.getpid()}"
            secret_token = "ghp_ABCDEFGHIJKLMNOPQRSTUVWX0123456789"
            try:
                (repo_dir / ".git").mkdir(parents=True, exist_ok=True)
                (repo_dir / ".git" / "HEAD").write_text("ref: refs/heads/feat/p1\n", encoding="utf-8")
                (repo_dir / ".git" / "config").write_text(
                    f'[remote "origin"]\n\turl = https://x-access-token:{secret_token}@github.com/winddd666/wagtail.git\n',
                    encoding="utf-8",
                )
                sample_py = repo_dir / "wagtail" / "core_state.py"
                sample_py.parent.mkdir(parents=True, exist_ok=True)
                sample_py.write_text("# sample\n", encoding="utf-8")

                conv_log = agy_brain / "conv-p1" / ".system_generated" / "logs" / "transcript.jsonl"
                conv_log.parent.mkdir(parents=True, exist_ok=True)
                conv_log.write_text(
                    "\n".join(
                        [
                            json.dumps(
                                {"type": "USER_INPUT", "content": "<USER_REQUEST>第一轮初始化会话</USER_REQUEST>"},
                                ensure_ascii=False,
                            ),
                            json.dumps(
                                {"type": "PLANNER_RESPONSE", "content": f"已修改 {sample_py} 完成首轮基线。"},
                                ensure_ascii=False,
                            ),
                        ]
                    )
                    + "\n",
                    encoding="utf-8",
                )

                # Start real HTTP ControlPlaneServer + HubClient + live PythonWorker thread
                cp = ControlPlaneState(state_dir=cp_dir)
                wtok = cp.enroll_worker("dev-real")
                srv = ControlPlaneServer("127.0.0.1", 0, state=cp).start()
                stop_ev = threading.Event()
                worker = PythonWorker(
                    server_url=srv.base_url,
                    worker_id="dev-real",
                    token=wtok,
                    policy_mode="sandbox_exec",
                    poll_timeout_s=1,
                    allow_insecure_http=True,
                    enable_tmux=False,
                    transcript_roots=[{"agent": "agyp", "path": str(agy_brain)}],
                )
                w_thread = threading.Thread(target=worker.run_forever, args=(stop_ev,), daemon=True)
                w_thread.start()

                hub = HubClient(hub_urls=[srv.base_url], admin_token=cp.admin_token)
                # Wait briefly for worker registration
                deadline = time.time() + 5.0
                while time.time() < deadline:
                    wlist = hub.list_workers()
                    if wlist and wlist[0].get("online"):
                        break
                    time.sleep(0.05)

                store1 = WagtailCoreStore(store_dir)
                store2 = WagtailCoreStore(store_dir)
                try:
                    store1.upsert_project("wagtail", name="Wagtail", repo_url="https://github.com/winddd666/wagtail")

                    seen_prompts: list[str] = []
                    barrier = threading.Barrier(2, timeout=2.0)

                    def _concurrent_chat(messages: list[dict]) -> dict:
                        prompt_dump = json.dumps(messages, ensure_ascii=False)
                        seen_prompts.append(prompt_dump)
                        # If two stores ever entered LLM digest concurrently, barrier would pass both;
                        # with cross-store lock, only 1 enters at a time (BrokenBarrierError ignored).
                        try:
                            barrier.wait(timeout=0.08)
                        except threading.BrokenBarrierError:
                            pass
                        return {
                            "content": json.dumps(
                                {
                                    "disposition": "new_session",
                                    "project_slug": "wagtail",
                                    "title": "Wagtail 主线",
                                    "current_phase": "init",
                                    "standing_context_md": "常驻默契基线",
                                    "summary_md": "初始化完成",
                                    "episode": {
                                        "fold": "false",
                                        "title": "首轮基线",
                                        "summary_md": "首轮提交",
                                    },
                                    "memory": {"save": "false"},
                                },
                                ensure_ascii=False,
                            )
                        }

                    # 1 & 3 & 4: Two separate store instances over same DB running concurrently over REAL HTTP HubClient
                    results: list[dict] = []

                    def _run_sync(st: WagtailCoreStore) -> None:
                        results.append(sync_logical_sessions(st, hub, chat_fn=_concurrent_chat, min_idle_s=0))

                    t_a = threading.Thread(target=_run_sync, args=(store1,))
                    t_b = threading.Thread(target=_run_sync, args=(store2,))
                    t_a.start()
                    t_b.start()
                    t_a.join(timeout=10.0)
                    t_b.join(timeout=10.0)

                    self.assertEqual(len(results), 2)
                    all_active = store1.list_sessions(status="active")
                    self.assertEqual(len(all_active), 1, f"expected 1 deduplicated session, got {all_active}")
                    main_sid = all_active[0]["session_id"]
                    self.assertEqual(len(store1.list_episodes(session_id=main_sid)), 1)
                    self.assertTrue(seen_prompts)
                    for pd in seen_prompts:
                        self.assertNotIn(secret_token, pd)
                        self.assertNotIn("x-access-token", pd)

                    # Invalid disposition enum must NOT create bogus session or advance cursor
                    with conv_log.open("a", encoding="utf-8") as fh:
                        for idx in range(12):
                            marker = "MIDDLE_DECISION_MARKER_42" if idx == 5 else f"turn-{idx}"
                            fh.write(
                                json.dumps(
                                    {"type": "USER_INPUT", "content": f"<USER_REQUEST>增量讨论 {marker} {'内容填充' * 25}</USER_REQUEST>"},
                                    ensure_ascii=False,
                                )
                                + "\n"
                                + json.dumps(
                                    {"type": "PLANNER_RESPONSE", "content": f"助手结论 {marker} {'详细分析结果' * 25}"},
                                    ensure_ascii=False,
                                )
                                + "\n"
                            )

                    bad_res = sync_logical_sessions(
                        store1,
                        hub,
                        chat_fn=lambda _: {"content": '{"disposition": "bogus_invalid_mode"}'},
                        min_idle_s=0,
                        max_chars_per_file=1400,
                    )
                    self.assertTrue(bad_res["errors"])
                    self.assertEqual(len(store1.list_sessions(status="active")), 1)

                    # 2: Multi-batch tracked incremental sync (> max_chars_per_file=1400) must preserve MIDDLE_DECISION_MARKER_42!
                    def _batch_update_chat(messages: list[dict]) -> dict:
                        return {
                            "content": json.dumps(
                                {
                                    "disposition": "update",
                                    "target_session_id": main_sid,
                                    "project_slug": "wagtail",
                                    "current_phase": "batched-catchup",
                                    "summary_md": "分批消化完成",
                                    "episode": {
                                        "fold": "false",
                                        "title": "长增量分批消化",
                                        "summary_md": "完整保留中部决策",
                                    },
                                },
                                ensure_ascii=False,
                            )
                        }

                    r_batch = sync_logical_sessions(
                        store1,
                        hub,
                        chat_fn=_batch_update_chat,
                        min_idle_s=0,
                        max_chars_per_file=1400,
                        max_batch_passes=6,
                    )
                    self.assertFalse(r_batch["errors"], r_batch["errors"])
                    full_ep = store1.list_episodes(session_id=main_sid, include_dialogue=True)[0]
                    self.assertIn("MIDDLE_DECISION_MARKER_42", full_ep["dialogue_md"])
                    self.assertIn("turn-0", full_ep["dialogue_md"])
                    self.assertIn("turn-11", full_ep["dialogue_md"])
                finally:
                    store1.close()
                    store2.close()
                    stop_ev.set()
                    srv.close()
                    worker.close()
                    w_thread.join(timeout=2.0)
            finally:
                if repo_dir.exists():
                    for p in sorted(repo_dir.rglob("*"), reverse=True):
                        if p.is_file() or p.is_symlink():
                            p.unlink(missing_ok=True)
                        elif p.is_dir():
                            p.rmdir()
                    repo_dir.rmdir()


if __name__ == "__main__":
    unittest.main()

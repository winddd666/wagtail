"""Unit and end-to-end integration tests for tmux perception & HITL session management."""
from __future__ import annotations

import json
import pathlib
import shutil
import subprocess
import tempfile
import threading
import time
import unittest
import uuid

from wagtail.brain import WagtailBrain
from wagtail.control_plane import ControlPlaneServer, ControlPlaneState
from wagtail.hub_tools import HubClient
from wagtail.protocol import MUTATING_TASK_TYPES, validate_task_payload
from wagtail.telegram_bot import WagtailTelegramBot
from wagtail.worker_py import (
    PersistentHTTPClient,
    PythonWorker,
    _detect_git_branch,
    _detect_tui_state,
    _sanitize_terminal_text,
)


class _FakeTG:
    def __init__(self) -> None:
        self.sent: list[tuple[int, str, dict | None]] = []
        self.cb_acks: list[str] = []

    def send_message(self, chat_id: int, text: str, reply_markup=None, parse_mode=None, disable_notification=False):
        self.sent.append((chat_id, text, reply_markup))
        return {"message_id": len(self.sent)}

    def delete_message(self, chat_id: int, message_id: int):
        return True

    def send_chat_action(self, chat_id: int, action: str = "typing"):
        return None

    def answer_callback_query(self, cb_id: str, text: str = ""):
        self.cb_acks.append(text)


class TmuxProtocolAndPolicyTests(unittest.TestCase):
    def test_validate_task_payload_blocks_option_injection_and_multiline_smuggling(self) -> None:
        self.assertIn("tmux_new", MUTATING_TASK_TYPES)
        self.assertIn("tmux_send", MUTATING_TASK_TYPES)
        self.assertIn("tmux_interrupt", MUTATING_TASK_TYPES)
        self.assertIn("tmux_kill", MUTATING_TASK_TYPES)
        self.assertNotIn("tmux_list", MUTATING_TASK_TYPES)
        self.assertNotIn("tmux_capture", MUTATING_TASK_TYPES)

        for bad_target in ("-t", "--help", ";rm -rf /", "dev\n0", ""):
            with self.assertRaises(ValueError):
                validate_task_payload("tmux_capture", {"target": bad_target})
            with self.assertRaises(ValueError):
                validate_task_payload("tmux_send", {"target": bad_target, "text": "ls"})

        for bad_sess in ("-s", ".hidden", "a:b", "a/b", ""):
            with self.assertRaises(ValueError):
                validate_task_payload("tmux_new", {"session": bad_sess})

        # Multiline smuggling rejected in tmux_new and tmux_send
        with self.assertRaises(ValueError):
            validate_task_payload("tmux_send", {"target": "dev:0.0", "text": "echo a\necho b"})
        with self.assertRaises(ValueError):
            validate_task_payload("tmux_new", {"session": "dev", "command": "echo a\recho b"})

        # Unsupported interrupt key rejected
        with self.assertRaises(ValueError):
            validate_task_payload("tmux_interrupt", {"target": "dev:0.0", "key": "rm"})

        # Session kill requires plain session name
        with self.assertRaises(ValueError):
            validate_task_payload("tmux_kill", {"target": "dev:0.0", "scope": "session"})
        clean_pane_kill = validate_task_payload("tmux_kill", {"target": "dev:0.0"})
        self.assertEqual(clean_pane_kill["scope"], "pane")

        # Agent preset validation (strictly agyp & codexp; agy->agyp, codex->codexp aliases; claude rejected)
        clean_agent = validate_task_payload("tmux_new", {"session": "agy-1", "agent": "agyp", "prompt": "check config"})
        self.assertEqual(clean_agent["agent"], "agyp")
        self.assertEqual(clean_agent["prompt"], "check config")
        self.assertEqual(validate_task_payload("tmux_new", {"session": "agy-1", "agent": "agy"})["agent"], "agyp")
        self.assertEqual(validate_task_payload("tmux_new", {"session": "cx-1", "agent": "codex"})["agent"], "codexp")
        self.assertEqual(validate_task_payload("tmux_new", {"session": "cx-1", "agent": "codexp"})["agent"], "codexp")
        with self.assertRaises(ValueError):
            validate_task_payload("tmux_new", {"session": "agy-1", "agent": "claude"})
        with self.assertRaises(ValueError):
            validate_task_payload("tmux_new", {"session": "agy-1", "agent": "unknown_bot"})
        with self.assertRaises(ValueError):
            validate_task_payload("tmux_new", {"session": "agy-1", "prompt": "no agent"})
        with self.assertRaises(ValueError):
            validate_task_payload("tmux_new", {"session": "agy-1", "agent": "codexp", "command": "echo conflict"})
        for nav_key in ("Enter", "Escape", "Up", "Down", "BTab", "C-c"):
            self.assertEqual(validate_task_payload("tmux_interrupt", {"target": "dev:0.0", "key": nav_key})["key"], nav_key)

    def test_tui_state_classifier_and_braille_banner_stripping(self) -> None:
        braille_logo = "   ⣠⣶⣿⣿⣿⣿⣿⣿⣿⣿⣦⣤⣤⣤⣤⣤⣤⡀\n› Ask Codex to do anything\n  ? for shortcuts"
        stripped = _sanitize_terminal_text(braille_logo)
        self.assertNotIn("⣠⣶", stripped)
        self.assertIn("Ask Codex to do anything", stripped)
        self.assertEqual(_detect_tui_state(stripped), "idle_prompt")
        self.assertEqual(
            _detect_tui_state("Do you trust the contents of this project?\n> Yes, I trust this folder\n↑/↓ Navigate · enter Confirm"),
            "modal_trust",
        )
        self.assertEqual(
            _detect_tui_state("Update available · 0.169.0 → 0.172.0\nenter continue · esc skip"),
            "modal_update",
        )
        self.assertEqual(
            _detect_tui_state("Allow command execution?\n↑/↓ Navigate · enter Confirm"),
            "modal_approval",
        )
        self.assertEqual(
            _detect_tui_state("Welcome to the Antigravity CLI. You are currently not signed in.\nSelect login method:\n> 1. Google OAuth"),
            "modal_login",
        )
        self.assertEqual(
            _detect_tui_state("Thinking... (esc to interrupt)"),
            "running",
        )

    def test_sanitizer_redacts_secrets_and_strips_ansi_and_detects_git_branch(self) -> None:
        raw = "\x1b[32mOK\x1b[0m token=sk-1234567890abcdefghijklmnop pat=ghp_ABCDEFGHIJKLMNOPQRSTUVWXYZ1234\r\nAuthorization: Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9"
        cleaned = _sanitize_terminal_text(raw)
        self.assertNotIn("\x1b", cleaned)
        self.assertNotIn("sk-1234567890", cleaned)
        self.assertNotIn("ghp_ABCDEF", cleaned)
        self.assertNotIn("eyJhbGciOi", cleaned)
        self.assertIn("Bearer <REDACTED>", cleaned)

        with tempfile.TemporaryDirectory() as td:
            repo = pathlib.Path(td) / "proj"
            (repo / ".git").mkdir(parents=True)
            (repo / ".git" / "HEAD").write_text("ref: refs/heads/feat/tmux-session-management\n", encoding="utf-8")
            sub = repo / "src" / "deep"
            sub.mkdir(parents=True)
            self.assertEqual(_detect_git_branch(str(sub)), "feat/tmux-session-management")

    def test_tier0_and_non_sandbox_workers_reject_tmux_and_shell_blocks_tmux_bypass(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state = ControlPlaneState(state_dir=td)
            state.enroll_worker("vps-dmit")
            state.register_worker("vps-dmit", {
                "tier": "tier0",
                "policy_mode": "named_tasks",
                "capabilities": ["host_metrics", "job_status"],
                "named_tasks": [],
            })
            with self.assertRaises(PermissionError):
                state.request_task("vps-dmit", "tmux_list", {})
            with self.assertRaises(PermissionError):
                state.request_task("vps-dmit", "tmux_new", {"session": "test"})

            # Non-sandbox PythonWorker refuses tmux; sandbox_exec PythonWorker blocks mutating tmux via shell_exec
            w_obs = PythonWorker(
                server_url="http://127.0.0.1:19999",
                worker_id="obs",
                token="tok",
                tier="tier1",
                policy_mode="named_tasks",
                allow_insecure_http=True,
            )
            try:
                ok, _, err = w_obs.execute_task({"type": "tmux_list", "params": {}})
                self.assertFalse(ok)
                self.assertIn("policy_denied", err)
            finally:
                w_obs.close()

            w_sbx = PythonWorker(
                server_url="http://127.0.0.1:19999",
                worker_id="beast",
                token="tok",
                tier="tier2",
                policy_mode="sandbox_exec",
                allowed_roots=[td],
                workspace_dir=td,
                allow_insecure_http=True,
            )
            try:
                for bypass_cmd in (
                    "tmux send-keys -t dev ls Enter",
                    "echo hi; /usr/bin/tmux new-session -d -s sneaky",
                    "tmux kill-session -t dev",
                    "tmux split-window -t dev",
                    "tmux source-file /tmp/x.conf",
                    "tmux run-shell 'pkill -f tmux'",
                    "tmux rename-session -t dev evil",
                    "tmux set-option -t dev status off",
                    "tmux swap-pane -s 0 -t 1",
                ):
                    ok, _, err = w_sbx.execute_task({"type": "shell_exec", "params": {"command": bypass_cmd}})
                    self.assertFalse(ok, msg=bypass_cmd)
                    self.assertIn("propose_tmux_action", err)

                # Sensitive .ssh / .gnupg cwd blocked in tmux_new, while non-sensitive cwd outside allowed_roots (e.g. .config) resolves cleanly
                ssh_dir = pathlib.Path(td) / ".ssh"
                ssh_dir.mkdir()
                ok_cwd, _, err_cwd = w_sbx.execute_task(
                    {"type": "tmux_new", "params": {"session": "badcwd", "cwd": str(ssh_dir)}}
                )
                self.assertFalse(ok_cwd)
                self.assertIn("sensitive cwd blocked", err_cwd)
                with tempfile.TemporaryDirectory() as ext_cfg:
                    resolved = w_sbx._resolve_tmux_cwd(ext_cfg)
                    self.assertEqual(resolved, pathlib.Path(ext_cfg).resolve())
            finally:
                w_sbx.close()

    def test_batch_approval_edge_cases_p1_dispatched_409_failed_and_binding_hint(self) -> None:
        from wagtail.hub_tools import HubHTTPError

        class _FakeHub:
            def __init__(self) -> None:
                self.approved: list[str] = []
                self.polled: list[str] = []
                self.rejected: list[str] = []
                self.approve_map: dict[str, object] = {}
                self.task_map: dict[str, dict] = {}
                self.reject_fail: set[str] = set()

            def approve(self, aid: str, *, wait_s: float = 12.0) -> dict:
                self.approved.append(aid)
                val = self.approve_map[aid]
                if isinstance(val, Exception):
                    raise val
                assert isinstance(val, dict)
                return val

            def get_task(self, tid: str, *, wait_s: float = 0.0) -> dict:
                self.polled.append(tid)
                return self.task_map[tid]

            def reject(self, aid: str) -> dict:
                self.rejected.append(aid)
                if aid in self.reject_fail:
                    raise RuntimeError("hub 500 reject error")
                return {"approval_id": aid, "status": "rejected"}

        with tempfile.TemporaryDirectory() as td:
            # Verify ControlPlaneState.approve returns task_id on duplicate 409 for already-approved approval
            cp = ControlPlaneState(state_dir=pathlib.Path(td) / "cp")
            cp.enroll_worker("laptop-arch")
            cp.register_worker("laptop-arch", {"tier": "tier1", "policy_mode": "sandbox_exec", "capabilities": ["tmux_kill"]})
            _, req_apr = cp.request_task("laptop-arch", "tmux_kill", {"target": "agy", "scope": "session"}, require_approval=True)
            c1, v1 = cp.approve(req_apr["approval_id"])
            c2, v2 = cp.approve(req_apr["approval_id"])
            self.assertEqual(c1, 201)
            self.assertEqual(c2, 409)
            self.assertEqual(v2.get("task_id"), v1["task_id"])

            hub = _FakeHub()
            brain = WagtailBrain(hub, pathlib.Path(td) / "brain", chat_fn=lambda m, tools=None: {"role": "assistant", "content": "ok"})  # type: ignore[arg-type]
            try:
                # 1. P1: step 1 returns dispatched -> MUST NOT approve step 2; retry polls get_task(task_id) and then runs step 2
                s1 = {"approval_id": "a1", "worker_id": "laptop-arch", "action": "tmux_kill", "params": {"target": "agy", "scope": "session"}}
                s2 = {"approval_id": "a2", "worker_id": "laptop-arch", "action": "tmux_new", "params": {"session": "agy", "agent": "agyp"}}
                st = brain.sessions.load("s-p1")
                st["pending_approval"] = {**s1, "steps": [s1, s2]}
                brain.sessions.save(st)
                hub.approve_map["a1"] = {"task_id": "t-1", "status": "dispatched"}
                hub.approve_map["a2"] = {"task_id": "t-2", "status": "completed", "result": {"created": True, "target": "agy:0.0", "agent": "agyp", "cwd": "/tmp", "tui_state": "idle_prompt", "preview": "ok"}}
                hub.task_map["t-1"] = {"task_id": "t-1", "status": "completed", "result": {"killed": True, "target": "agy", "scope": "session"}}

                r1 = brain.resolve_approval("s-p1", approve=True, approval_id="a1")
                self.assertEqual(hub.approved, ["a1"])
                self.assertIsNotNone(r1.pending_approval)
                self.assertEqual(r1.pending_approval["steps"][0].get("task_id"), "t-1")
                self.assertIn("仍在执行中", r1.text)

                r2 = brain.resolve_approval("s-p1", approve=True, approval_id="a1")
                self.assertEqual(hub.approved, ["a1", "a2"])
                self.assertEqual(hub.polled, ["t-1"])
                self.assertIsNone(r2.pending_approval)
                self.assertIn("已创建", r2.text)

                # 1b. P1 lost-response recovery: retry hits 409 WITH task_id -> recovers via get_task and advances to step 2!
                st_rec = brain.sessions.load("s-rec")
                st_rec["pending_approval"] = {**s1, "steps": [dict(s1), dict(s2)]}
                brain.sessions.save(st_rec)
                hub.approve_map["a1"] = HubHTTPError(409, "approve HTTP 409: approval already consumed", {"error": "approval already consumed", "task_id": "t-1"})
                r_rec = brain.resolve_approval("s-rec", approve=True, approval_id="a1")
                self.assertIsNone(r_rec.pending_approval)
                self.assertIn("已创建", r_rec.text)

                # 1c. P2 cancel while step 1 is in-flight -> rejects ONLY unrun step 2 and reports step 1 cannot be recalled
                st_can = brain.sessions.load("s-can")
                st_can["pending_approval"] = {**s1, "task_id": "t-1", "steps": [{**s1, "task_id": "t-1"}, dict(s2)]}
                brain.sessions.save(st_can)
                hub.rejected.clear()
                r_can = brain.resolve_approval("s-can", approve=False, approval_id="a1")
                self.assertEqual(hub.rejected, ["a2"])
                self.assertIn("无法撤回", r_can.text)
                self.assertIn("已取消其余未执行步骤", r_can.text)

                # 2. P2: step 1 completed then step 2 hits terminal 409 (no task_id) -> preserves step 1 result & bound_tmux
                st2 = brain.sessions.load("s-409")
                s3 = {"approval_id": "b1", "worker_id": "laptop-arch", "action": "tmux_new", "params": {"session": "dev"}}
                s4 = {"approval_id": "b2", "worker_id": "laptop-arch", "action": "tmux_send", "params": {"target": "dev:0.0", "text": "ls"}}
                st2["pending_approval"] = {**s3, "steps": [s3, s4]}
                brain.sessions.save(st2)
                hub.approve_map["b1"] = {"task_id": "t-3", "status": "completed", "result": {"created": True, "target": "dev:0.0", "cwd": "/tmp", "tui_state": "active", "preview": ""}}
                hub.approve_map["b2"] = HubHTTPError(409, "approve HTTP 409: approval already consumed")
                r409 = brain.resolve_approval("s-409", approve=True, approval_id="b1")
                self.assertIsNone(r409.pending_approval)
                self.assertIn("已创建", r409.text)
                self.assertIn("勿再次提交", r409.text)
                self.assertEqual(brain.sessions.load("s-409").get("bound_tmux"), {"worker_id": "laptop-arch", "target": "dev:0.0"})

                # 3. P2: step 1 failed -> reports skipped step 2 & surfaces reject failure
                st3 = brain.sessions.load("s-fail")
                s5 = {"approval_id": "c1", "worker_id": "laptop-arch", "action": "tmux_kill", "params": {"target": "dev", "scope": "session"}}
                s6 = {"approval_id": "c2", "worker_id": "laptop-arch", "action": "tmux_new", "params": {"session": "dev"}}
                st3["pending_approval"] = {**s5, "steps": [s5, s6]}
                brain.sessions.save(st3)
                hub.approve_map["c1"] = {"task_id": "t-5", "status": "failed", "error": "boom"}
                hub.reject_fail.add("c2")
                rfail = brain.resolve_approval("s-fail", approve=True, approval_id="c1")
                self.assertIsNone(rfail.pending_approval)
                self.assertIn("c2", rfail.text)
                self.assertIn("自动取消失败", rfail.text)

                # 4. P2: same-batch tmux_new then tmux_kill clears bound_tmux and omits auto-bound hint
                st4: dict = {}
                rendered = WagtailBrain._format_tmux_approval_result(
                    st4,
                    [
                        {"worker_id": "laptop-arch", "action": "tmux_new", "params": {"session": "tmp"}, "result": {"status": "completed", "result": {"target": "tmp:0.0", "cwd": "/tmp", "tui_state": "active", "preview": ""}}},
                        {"worker_id": "laptop-arch", "action": "tmux_kill", "params": {"target": "tmp", "scope": "session"}, "result": {"status": "completed", "result": {"target": "tmp", "scope": "session"}}},
                    ],
                )
                self.assertIsNone(st4.get("bound_tmux"))
                self.assertNotIn("已自动绑定", rendered)
            finally:
                brain.close()


@unittest.skipUnless(shutil.which("tmux"), "tmux binary not installed")
class TmuxEndToEndIntegrationTests(unittest.TestCase):
    def test_hitl_tmux_lifecycle_and_telegram_bind_commands(self) -> None:
        sock = f"wagtail-ut-{uuid.uuid4().hex[:10]}"
        tmux_bin = shutil.which("tmux")
        assert tmux_bin is not None
        with tempfile.TemporaryDirectory() as td:
            base = pathlib.Path(td)
            ws = base / "workspace"
            (ws / ".git").mkdir(parents=True)
            (ws / ".git" / "HEAD").write_text("ref: refs/heads/feat/scx-lab\n", encoding="utf-8")

            cp_state = ControlPlaneState(state_dir=base / "hub")
            worker_token = cp_state.enroll_worker("nju-beast")
            srv = ControlPlaneServer("127.0.0.1", 0, state=cp_state).start()

            worker = PythonWorker(
                server_url=srv.base_url,
                worker_id="nju-beast",
                token=worker_token,
                tier="tier2",
                policy_mode="sandbox_exec",
                allowed_roots=[ws],
                workspace_dir=ws,
                poll_timeout_s=2,
                allow_insecure_http=True,
                tmux_socket=sock,
            )
            stop_ev = threading.Event()
            w_thread = threading.Thread(target=worker.run_forever, args=(stop_ev,), daemon=True)
            w_thread.start()

            hub = HubClient([srv.base_url], cp_state.admin_token)
            # Wait briefly for worker registration
            for _ in range(30):
                wlist = hub.list_workers()
                if wlist and wlist[0].get("online") and "tmux_list" in (wlist[0].get("capabilities") or []):
                    break
                time.sleep(0.05)

            step = {"mode": "new", "n": 0}
            seen_system_prompts: list[str] = []

            def fake_chat(messages, tools=None):
                if messages and messages[0].get("role") == "system":
                    seen_system_prompts.append(messages[0]["content"])
                step["n"] += 1
                if step["mode"] == "new" and step["n"] == 1:
                    return {
                        "role": "assistant",
                        "content": "",
                        "tool_calls": [{
                            "id": "tc-1",
                            "type": "function",
                            "function": {
                                "name": "propose_tmux_action",
                                "arguments": json.dumps({
                                    "worker_id": "nju-beast",
                                    "action": "tmux_new",
                                    "session": "scx-lab",
                                    "command": "echo READY_TMUX_42 && echo sk-1234567890abcdefghijklmnop",
                                    "reason": "创建 scx 实验 tmux 会话",
                                }),
                            },
                        }],
                    }
                if step["mode"] == "send" and step["n"] == 1:
                    return {
                        "role": "assistant",
                        "content": "",
                        "tool_calls": [{
                            "id": "tc-2",
                            "type": "function",
                            "function": {
                                "name": "propose_tmux_action",
                                "arguments": json.dumps({
                                    "worker_id": "nju-beast",
                                    "action": "tmux_send",
                                    "target": "scx-lab:0.0",
                                    "text": "echo SECOND_CMD_OK",
                                    "reason": "在绑定窗格运行下一步验证",
                                }),
                            },
                        }],
                    }
                if step["mode"] == "kill" and step["n"] == 1:
                    return {
                        "role": "assistant",
                        "content": "",
                        "tool_calls": [{
                            "id": "tc-3",
                            "type": "function",
                            "function": {
                                "name": "propose_tmux_action",
                                "arguments": json.dumps({
                                    "worker_id": "nju-beast",
                                    "action": "tmux_kill",
                                    "target": "scx-lab",
                                    "scope": "session",
                                    "reason": "清理测试会话",
                                }),
                            },
                        }],
                    }
                return {"role": "assistant", "content": "操作完成。"}

            brain = WagtailBrain(
                hub=hub,
                state_dir=base / "brain",
                chat_fn=fake_chat,
                allow_direct_named_tasks=True,  # Even with direct mode on, tmux mutations MUST require HITL!
            )
            api = _FakeTG()
            bot = WagtailTelegramBot(api, brain, allowed_user_ids={1001}, polish_notifications=False)  # type: ignore[arg-type]

            try:
                # 1. Before approval: no tmux server running
                init_list = hub.run_readonly_task("nju-beast", "tmux_list", {})
                self.assertFalse(init_list["result"]["running"])

                bot.handle_update({"message": {"chat": {"id": 1001, "type": "private"}, "from": {"id": 1001}, "text": "建一个 scx-lab 会话"}})
                card = api.sent[-1]
                self.assertIsNotNone(card[2])
                cb_approve = card[2]["inline_keyboard"][0][0]["callback_data"]
                # Still NOT created before owner approves!
                pre_list = hub.run_readonly_task("nju-beast", "tmux_list", {})
                self.assertFalse(pre_list["result"]["running"])

                # 2. Owner approves -> session created, command runs, secret redacted in capture
                bot.handle_update({
                    "callback_query": {
                        "id": "cb-1",
                        "from": {"id": 1001},
                        "data": cb_approve,
                        "message": {"chat": {"id": 1001}},
                    }
                })
                # Poll briefly until shell echoes READY_TMUX_42
                cap_content = ""
                for _ in range(25):
                    cap = hub.run_readonly_task("nju-beast", "tmux_capture", {"target": "scx-lab:0.0", "lines": 40})
                    cap_content = cap["result"]["content"]
                    if "READY_TMUX_42" in cap_content:
                        break
                    time.sleep(0.1)
                self.assertIn("READY_TMUX_42", cap_content)
                self.assertNotIn("sk-1234567890abcdefghijklmnop", cap_content)

                live_list = hub.run_readonly_task("nju-beast", "tmux_list", {})
                self.assertTrue(live_list["result"]["running"])
                pane0 = live_list["result"]["panes"][0]
                self.assertEqual(pane0["session"], "scx-lab")
                self.assertEqual(pane0["git_branch"], "feat/scx-lab")

                # 3. Telegram /bind + guard against typo/tier0/hub-failure overwriting existing binding
                bot.handle_update({"message": {"chat": {"id": 1001}, "from": {"id": 1001}, "text": "/bind nju-beast:scx-lab:0.0"}})
                self.assertIn("已将当前对话绑定到", api.sent[-1][1])
                # Typo worker or nonexistent pane must NOT overwrite existing valid binding!
                bot.handle_update({"message": {"chat": {"id": 1001}, "from": {"id": 1001}, "text": "/bind typo-node:scx-lab:0.0"}})
                self.assertIn("未修改当前绑定", api.sent[-1][1])
                bot.handle_update({"message": {"chat": {"id": 1001}, "from": {"id": 1001}, "text": "/bind nju-beast:no-such-pane:0.0"}})
                self.assertIn("未修改当前绑定", api.sent[-1][1])
                # Hub transient error must NOT overwrite or allow tier0 bind
                orig_list = hub.list_workers
                hub.list_workers = lambda: (_ for _ in ()).throw(ConnectionError("hub down"))  # type: ignore[assignment]
                try:
                    bot.handle_update({"message": {"chat": {"id": 1001}, "from": {"id": 1001}, "text": "/bind vps-dmit:dev:0.0"}})
                    self.assertIn("节点列表暂不可用", api.sent[-1][1])
                finally:
                    hub.list_workers = orig_list  # type: ignore[assignment]

                bot.handle_update({"message": {"chat": {"id": 1001}, "from": {"id": 1001}, "text": "/new"}})
                bot.handle_update({"message": {"chat": {"id": 1001}, "from": {"id": 1001}, "text": "/tmux"}})
                self.assertIn("scx-lab:0.0", api.sent[-1][1])
                self.assertIn("📌 绑定窗格", api.sent[-1][1])

                # 4. HITL tmux_send on bound pane
                step["mode"] = "send"
                step["n"] = 0
                seen_system_prompts.clear()
                bot.handle_update({"message": {"chat": {"id": 1001, "type": "private"}, "from": {"id": 1001}, "text": "跑下一步"}})
                self.assertTrue(any("nju-beast" in p and "scx-lab:0.0" in p for p in seen_system_prompts))
                cb_send = api.sent[-1][2]["inline_keyboard"][0][0]["callback_data"]
                bot.handle_update({
                    "callback_query": {"id": "cb-2", "from": {"id": 1001}, "data": cb_send, "message": {"chat": {"id": 1001}}}
                })
                for _ in range(25):
                    cap2 = hub.run_readonly_task("nju-beast", "tmux_capture", {"target": "scx-lab:0.0", "lines": 40})
                    if "SECOND_CMD_OK" in cap2["result"]["content"]:
                        break
                    time.sleep(0.1)
                self.assertIn("SECOND_CMD_OK", cap2["result"]["content"])

                # 5. HITL tmux_kill cleans up session + /unbind clears binding
                step["mode"] = "kill"
                step["n"] = 0
                bot.handle_update({"message": {"chat": {"id": 1001, "type": "private"}, "from": {"id": 1001}, "text": "关掉 scx-lab"}})
                cb_kill = api.sent[-1][2]["inline_keyboard"][0][0]["callback_data"]
                bot.handle_update({
                    "callback_query": {"id": "cb-3", "from": {"id": 1001}, "data": cb_kill, "message": {"chat": {"id": 1001}}}
                })
                after_kill = hub.run_readonly_task("nju-beast", "tmux_list", {})
                self.assertEqual(after_kill["result"]["panes"], [])

                bot.handle_update({"message": {"chat": {"id": 1001}, "from": {"id": 1001}, "text": "/unbind"}})
                self.assertIn("已解除", api.sent[-1][1])

                # 6. Expired HTTP 410 approval auto-renews a fresh card instead of looping on dead 410,
                #    AND allows cwd outside allowed_roots (e.g. ~/.config)
                cfg_dir = base / ".config"
                cfg_dir.mkdir()
                apr_old = hub.request_approval(
                    "nju-beast",
                    "tmux_new",
                    {"session": "cfg-agy", "cwd": str(cfg_dir), "command": "echo CFG_DIR_OK"},
                )
                old_aid = apr_old["approval_id"]
                cp_state.approvals[old_aid]["expires_at"] = time.time() - 5.0
                sid = bot._session_id_for_chat(1001)
                st = brain.sessions.load(sid)
                st["pending_approval"] = {
                    "approval_id": old_aid,
                    "worker_id": "nju-beast",
                    "action": "tmux_new",
                    "params": {"session": "cfg-agy", "cwd": str(cfg_dir), "command": "echo CFG_DIR_OK"},
                }
                brain.sessions.save(st)

                # First tap on expired card mints a fresh approval_id
                renew_reply = brain.resolve_approval(sid, approve=True, approval_id=old_aid)
                self.assertIsNotNone(renew_reply.pending_approval)
                new_aid = renew_reply.pending_approval["approval_id"]
                self.assertNotEqual(new_aid, old_aid)
                self.assertIn("已自动为你续期", renew_reply.text)

                # Second tap (or Chinese text "批准") executes immediately and succeeds in .config outside allowed_roots
                step["mode"] = "send"  # post-approval turn summary response
                step["n"] = 1
                bot.handle_update({"message": {"chat": {"id": 1001}, "from": {"id": 1001}, "text": "批准"}})
                self.assertIsNone(brain.sessions.load(sid).get("pending_approval"))
                cfg_list = hub.run_readonly_task("nju-beast", "tmux_list", {"session": "cfg-agy"})
                self.assertEqual(len(cfg_list["result"]["panes"]), 1)

                # 7. Multi-proposal batch in single turn (tmux_kill -> tmux_new same session name) runs sequentially!
                a_kill = hub.request_approval("nju-beast", "tmux_kill", {"target": "cfg-agy", "scope": "session"})
                a_new = hub.request_approval(
                    "nju-beast",
                    "tmux_new",
                    {"session": "cfg-agy", "cwd": str(cfg_dir), "command": "echo RECREATED_BATCH_OK"},
                )
                step_kill = {
                    "approval_id": a_kill["approval_id"],
                    "worker_id": "nju-beast",
                    "action": "tmux_kill",
                    "params": {"target": "cfg-agy", "scope": "session"},
                }
                step_new = {
                    "approval_id": a_new["approval_id"],
                    "worker_id": "nju-beast",
                    "action": "tmux_new",
                    "params": {"session": "cfg-agy", "cwd": str(cfg_dir), "command": "echo RECREATED_BATCH_OK"},
                }
                st_b = brain.sessions.load(sid)
                st_b["pending_approval"] = {**step_kill, "steps": [step_kill, step_new]}
                brain.sessions.save(st_b)
                step["mode"] = "send"
                step["n"] = 1
                batch_rep = brain.resolve_approval(sid, approve=True, approval_id=a_new["approval_id"])
                self.assertIsNone(batch_rep.pending_approval)
                self.assertEqual(batch_rep.model_calls, 0)  # 0-LLM instant post-approval formatting!
                self.assertEqual(brain.sessions.load(sid).get("bound_tmux"), {"worker_id": "nju-beast", "target": "cfg-agy:0.0"})
                for _ in range(25):
                    cap_b = hub.run_readonly_task("nju-beast", "tmux_capture", {"target": "cfg-agy:0.0", "lines": 30})
                    if "RECREATED_BATCH_OK" in cap_b["result"]["content"]:
                        break
                    time.sleep(0.1)
                self.assertIn("RECREATED_BATCH_OK", cap_b["result"]["content"])

                # 8. 0-LLM direct /send and /key commands on auto-bound pane
                bot.handle_update({"message": {"chat": {"id": 1001}, "from": {"id": 1001}, "text": "/send echo ZERO_LLM_DIRECT_77"}})
                self.assertIn("⚡ 已发送到", api.sent[-1][1])
                for _ in range(25):
                    cap_d = hub.run_readonly_task("nju-beast", "tmux_capture", {"target": "cfg-agy:0.0", "lines": 30})
                    if "ZERO_LLM_DIRECT_77" in cap_d["result"]["content"]:
                        break
                    time.sleep(0.1)
                self.assertIn("ZERO_LLM_DIRECT_77", cap_d["result"]["content"])
                bot.handle_update({"message": {"chat": {"id": 1001}, "from": {"id": 1001}, "text": "/key c-c"}})
                self.assertIn("⌨️ 已发送", api.sent[-1][1])
            finally:
                stop_ev.set()
                w_thread.join(timeout=3.0)
                srv.close()
                brain.close()
                subprocess.run([tmux_bin, "-L", sock, "kill-server"], capture_output=True, check=False)

    def test_idle_persistent_client_eviction_and_idempotent_result_retry(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cp_state = ControlPlaneState(state_dir=td)
            w_tok = cp_state.enroll_worker("laptop-arch")
            cp_state.register_worker("laptop-arch", {
                "tier": "tier1",
                "policy_mode": "sandbox_exec",
                "capabilities": ["host_metrics"],
                "named_tasks": [],
            })
            srv = ControlPlaneServer("127.0.0.1", 0, state=cp_state).start()
            client = PersistentHTTPClient(srv.base_url, timeout_s=5.0, max_idle_s=0.05, allow_insecure_http=True)
            try:
                st1, _ = client.post_json("/api/v1/worker/poll", {"timeout_s": 0}, token=w_tok)
                self.assertEqual(st1, 200)
                first_conn = client._conn
                self.assertIsNotNone(first_conn)

                # Exceed max_idle_s -> old Keep-Alive socket is dropped proactively before request
                time.sleep(0.08)
                st2, _ = client.post_json("/api/v1/worker/poll", {"timeout_s": 0}, token=w_tok)
                self.assertEqual(st2, 200)
                self.assertIsNot(client._conn, first_conn)

                # Duplicate submit_result is idempotent and does not duplicate audit log entries
                _, queued = cp_state.request_task("laptop-arch", "host_metrics", {}, require_approval=False)
                tid = queued["task_id"]
                cp_state.poll_worker("laptop-arch", {}, 0.0)
                v1 = cp_state.submit_result("laptop-arch", {"task_id": tid, "ok": True, "data": {"cpu": 1}})
                v2 = cp_state.submit_result("laptop-arch", {"task_id": tid, "ok": True, "data": {"cpu": 99}})
                self.assertEqual(v1["status"], "completed")
                self.assertEqual(v2["result"], {"cpu": 1})
            finally:
                client.close()
                srv.close()


if __name__ == "__main__":
    unittest.main()

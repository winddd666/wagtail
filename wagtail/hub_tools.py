"""HTTPS Hub client and nano-agent ToolRegistry tools for the multi-machine cluster."""
from __future__ import annotations

import base64
import hashlib
import json
import os
import pathlib
import secrets
import ssl
import time
import urllib.error
import urllib.request

from tool_registry import Parameter, Tool
from .protocol import (
    MAX_TRANSFER_CHUNK_BYTES,
    MAX_TRANSFER_FILE_BYTES,
    TMUX_AGENT_PRESETS,
    TMUX_INTERRUPT_KEYS,
    TMUX_SESSION_RE,
    TMUX_TARGET_RE,
    normalize_tmux_agent,
)

DEFAULT_CLUSTER_DIR = pathlib.Path.home() / ".local" / "state" / "wagtail-cluster"
DEFAULT_HUB_URLS = ("https://127.0.0.1:18780",)


class HubHTTPError(RuntimeError):
    """HTTP status error returned by the control-plane Hub."""

    def __init__(self, http_status: int, message: str, payload: dict | None = None):
        super().__init__(message)
        self.http_status = int(http_status)
        self.payload = payload if isinstance(payload, dict) else {}


class HubClient:
    """Admin API client with CA pinning and automatic multi-hub failover."""

    def __init__(
        self,
        hub_urls: list[str] | tuple[str, ...],
        admin_token: str,
        *,
        ca_cert: str | pathlib.Path | None = None,
        timeout_s: float = 25.0,
    ):
        self.hub_urls = [u.strip().rstrip("/") for u in hub_urls if u and u.strip()]
        if not self.hub_urls:
            raise ValueError("hub_urls cannot be empty")
        if not admin_token or not admin_token.strip():
            raise ValueError("admin_token cannot be empty")
        self.admin_token = admin_token.strip()
        self.timeout_s = float(timeout_s)
        self._ssl_ctx = ssl.create_default_context(cafile=str(ca_cert)) if ca_cert else ssl.create_default_context()

    @classmethod
    def from_cluster_dir(
        cls,
        cluster_dir: str | pathlib.Path = DEFAULT_CLUSTER_DIR,
        hub_urls: list[str] | tuple[str, ...] | None = None,
    ) -> "HubClient":
        base = pathlib.Path(cluster_dir)
        tok = (base / "admin.token").read_text(encoding="utf-8").strip()
        ca = base / "ca.crt"
        resolved_urls: list[str] | tuple[str, ...] | None = hub_urls
        if not resolved_urls:
            env_urls = os.environ.get("WAGTAIL_HUB_URLS", "")
            parsed_env = [u.strip() for u in env_urls.split(",") if u.strip()]
            if parsed_env:
                resolved_urls = parsed_env
        if not resolved_urls:
            hubs_file = base / "hubs.json"
            if hubs_file.is_file():
                raw_hubs = json.loads(hubs_file.read_text(encoding="utf-8"))
                candidates = raw_hubs.get("hub_urls") if isinstance(raw_hubs, dict) else raw_hubs
                if isinstance(candidates, list):
                    parsed_file = [str(u).strip() for u in candidates if isinstance(u, str) and u.strip()]
                    if parsed_file:
                        resolved_urls = parsed_file
        return cls(
            resolved_urls or DEFAULT_HUB_URLS,
            tok,
            ca_cert=ca if ca.is_file() else None,
        )

    def _request(
        self,
        method: str,
        path: str,
        payload: dict | None = None,
        *,
        timeout_s: float | None = None,
    ) -> tuple[int, dict]:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8") if payload is not None else None
        headers = {"Authorization": f"Bearer {self.admin_token}"}
        if data is not None:
            headers["Content-Type"] = "application/json"
        eff_timeout = max(self.timeout_s, float(timeout_s)) if timeout_s is not None else self.timeout_s

        last_err: Exception | None = None
        for base in self.hub_urls:
            req = urllib.request.Request(f"{base}{path}", data=data, method=method, headers=headers)
            ctx = self._ssl_ctx if base.startswith("https://") else None
            try:
                with urllib.request.urlopen(req, timeout=eff_timeout, context=ctx) as resp:
                    raw = resp.read().decode("utf-8")
                    return resp.status, (json.loads(raw) if raw else {})
            except urllib.error.HTTPError as exc:
                raw = exc.read().decode("utf-8", errors="replace")
                try:
                    parsed = json.loads(raw) if raw else {}
                except json.JSONDecodeError:
                    parsed = {"error": raw}
                return exc.code, parsed
            except (urllib.error.URLError, OSError, TimeoutError, json.JSONDecodeError) as exc:
                last_err = exc
                continue
        raise RuntimeError(f"所有控制面 Hub 不可达: {last_err}")

    def list_workers(self) -> list[dict]:
        code, data = self._request("GET", "/api/v1/workers")
        if code != 200:
            raise RuntimeError(f"list_workers failed HTTP {code}: {data}")
        return data.get("workers") or []

    def run_readonly_task(
        self,
        worker_id: str,
        task_type: str,
        params: dict | None = None,
        *,
        wait_s: float = 12.0,
    ) -> dict:
        code, data = self._request(
            "POST",
            f"/api/v1/workers/{worker_id}/tasks",
            {
                "type": task_type,
                "params": params or {},
                "require_approval": False,
                "wait_s": wait_s,
            },
            timeout_s=float(wait_s) + 5.0,
        )
        if code not in (200, 201):
            raise HubHTTPError(code, f"{task_type} @ {worker_id} HTTP {code}: {data.get('error', data)}", data)
        return data

    def run_approved_task(
        self,
        worker_id: str,
        task_type: str,
        params: dict | None = None,
        *,
        wait_s: float = 12.0,
    ) -> dict:
        code, data = self._request(
            "POST",
            f"/api/v1/workers/{worker_id}/tasks",
            {
                "type": task_type,
                "params": params or {},
                "require_approval": False,
                "approved": True,
                "wait_s": wait_s,
            },
            timeout_s=float(wait_s) + 5.0,
        )
        if code not in (200, 201):
            raise HubHTTPError(code, f"{task_type} @ {worker_id} HTTP {code}: {data.get('error', data)}", data)
        return data

    def request_approval(self, worker_id: str, task_type: str, params: dict | None = None) -> dict:
        code, data = self._request(
            "POST",
            f"/api/v1/workers/{worker_id}/tasks",
            {
                "type": task_type,
                "params": params or {},
                "require_approval": True,
                "approved": False,
            },
        )
        if code != 202:
            raise HubHTTPError(code, f"request_approval HTTP {code}: {data.get('error', data)}", data)
        return data

    def approve(self, approval_id: str, *, wait_s: float = 12.0) -> dict:
        code, data = self._request(
            "POST",
            f"/api/v1/approvals/{approval_id}/approve",
            {"wait_s": wait_s},
            timeout_s=float(wait_s) + 5.0,
        )
        if code not in (200, 201):
            raise HubHTTPError(code, f"approve HTTP {code}: {data.get('error', data)}", data)
        return data

    def reject(self, approval_id: str) -> dict:
        code, data = self._request("POST", f"/api/v1/approvals/{approval_id}/reject", {})
        if code != 200:
            raise HubHTTPError(code, f"reject HTTP {code}: {data.get('error', data)}", data)
        return data

    def get_task(self, task_id: str, *, wait_s: float = 0.0) -> dict:
        qs = f"?wait_s={float(wait_s):.2f}" if wait_s and float(wait_s) > 0 else ""
        code, data = self._request(
            "GET",
            f"/api/v1/tasks/{task_id}{qs}",
            timeout_s=float(wait_s) + 5.0 if wait_s else None,
        )
        if code != 200:
            raise HubHTTPError(code, f"get_task HTTP {code}: {data.get('error', data)}", data)
        return data


class MultiMachineTools:
    """Exposes read-only multi-machine tools, optional direct named-task tools, and HITL proposals."""

    def __init__(self, hub: HubClient, *, allow_direct_named_tasks: bool = False):
        self.hub = hub
        self.allow_direct_named_tasks = bool(allow_direct_named_tasks)
        self.pending_approvals: list[dict] = []

    def _list_workers(self) -> str:
        try:
            workers = self.hub.list_workers()
        except Exception as exc:
            return f"错误：{exc}"
        summary = []
        for w in workers:
            m = w.get("metrics") or {}
            rss_kb = m.get("rss_kb")
            summary.append({
                "worker_id": w.get("worker_id"),
                "online": w.get("online"),
                "tier": w.get("tier"),
                "policy_mode": w.get("policy_mode"),
                "role": w.get("role") or "",
                "capabilities": w.get("capabilities") or [],
                "rss_mb": round(rss_kb / 1024, 2) if isinstance(rss_kb, (int, float)) else None,
                "load1": m.get("load1"),
                "named_tasks": w.get("named_tasks") or [],
                "active_jobs": w.get("active_jobs") or [],
            })
        return json.dumps({"workers": summary}, ensure_ascii=False)

    @staticmethod
    def _format_task_error(worker_id: str, task_type: str, res: dict) -> str:
        err = str(res.get("error") or "").strip()
        status = str(res.get("status") or "").strip()
        if not err and status in ("queued", "dispatched"):
            return (
                f"错误：worker_busy ({status}) — 节点 {worker_id} 当前正忙或上一个任务未在超时内返回"
                f"（本次 {task_type} 未完成）。请勿立即重复相同调用，建议缩小路径/范围、改查其他节点，"
                "或先向用户汇报现状。"
            )
        return f"错误：{err or status}"

    def _call_readonly(self, worker_id: str, task_type: str, params: dict | None = None) -> str:
        try:
            res = self.hub.run_readonly_task(worker_id, task_type, params or {})
        except Exception as exc:
            return f"错误：{exc}"
        if res.get("status") != "completed":
            return self._format_task_error(worker_id, task_type, res)
        payload = res.get("result")
        if isinstance(payload, dict):
            return json.dumps({"worker_id": worker_id, **payload}, ensure_ascii=False)
        return json.dumps({"worker_id": worker_id, "result": payload}, ensure_ascii=False)

    def _host_metrics(
        self,
        worker_id: str,
        detailed: bool = False,
        units: list[str] | None = None,
    ) -> str:
        params: dict = {"detailed": bool(detailed)}
        if units:
            params["units"] = list(units)
        return self._call_readonly(worker_id, "host_metrics", params)

    def _remote_read_file(
        self,
        worker_id: str,
        path: str,
        max_bytes: int = 16384,
        start_line: int | None = None,
        end_line: int | None = None,
    ) -> str:
        params: dict = {"path": path, "max_bytes": max_bytes}
        if start_line is not None:
            params["start_line"] = int(start_line)
        if end_line is not None:
            params["end_line"] = int(end_line)
        return self._call_readonly(worker_id, "read_file", params)

    def _remote_tree(
        self,
        worker_id: str,
        path: str = ".",
        max_depth: int = 3,
        max_entries: int = 200,
    ) -> str:
        return self._call_readonly(
            worker_id,
            "tree_files",
            {
                "path": path,
                "max_depth": max(1, min(6, int(max_depth))),
                "max_entries": max(1, min(500, int(max_entries))),
            },
        )

    def _remote_secret_scan(
        self,
        worker_id: str,
        path: str = ".",
        max_results: int = 50,
    ) -> str:
        return self._call_readonly(
            worker_id,
            "secret_scan",
            {"path": path, "max_results": max(1, min(200, int(max_results)))},
        )

    def _remote_write_file(
        self,
        worker_id: str,
        path: str,
        content: str,
        overwrite: bool = False,
        append: bool = False,
        create_dirs: bool = True,
    ) -> str:
        if not path or not path.strip():
            return "错误：remote_write_file 必须提供非空 path。"
        if overwrite and append:
            return "错误：overwrite 与 append 不能同时为 true。"
        params = {
            "path": path.strip(),
            "content": content,
            "overwrite": bool(overwrite),
            "append": bool(append),
            "create_dirs": bool(create_dirs),
        }
        try:
            res = self.hub.run_approved_task(worker_id, "write_file", params)
        except Exception as exc:
            return f"错误：{exc}"
        if res.get("status") != "completed":
            return self._format_task_error(worker_id, "write_file", res)
        payload = res.get("result")
        if isinstance(payload, dict):
            return json.dumps({"worker_id": worker_id, **payload}, ensure_ascii=False)
        return json.dumps({"worker_id": worker_id, "result": payload}, ensure_ascii=False)

    def _remote_edit_file(
        self,
        worker_id: str,
        path: str,
        target: str | None = None,
        replacement: str | None = None,
        edits_json: str | None = None,
        replace_all: bool = False,
        expected_sha256: str | None = None,
    ) -> str:
        if not path or not path.strip():
            return "错误：remote_edit_file 必须提供非空 path。"
        params: dict = {"path": path.strip(), "replace_all": bool(replace_all)}
        if edits_json and edits_json.strip():
            try:
                parsed = json.loads(edits_json)
            except json.JSONDecodeError as exc:
                return f"错误：edits_json 不是合法 JSON：{exc}"
            if not isinstance(parsed, list) or not parsed:
                return "错误：edits_json 必须是非空 JSON 数组。"
            params["edits"] = parsed
        else:
            if not target:
                return "错误：必须提供 target + replacement，或提供 edits_json。"
            params["target"] = target
            params["replacement"] = "" if replacement is None else replacement
        if expected_sha256 and expected_sha256.strip():
            params["expected_sha256"] = expected_sha256.strip()
        try:
            res = self.hub.run_approved_task(worker_id, "edit_file", params)
        except Exception as exc:
            return f"错误：{exc}"
        if res.get("status") != "completed":
            return self._format_task_error(worker_id, "edit_file", res)
        payload = res.get("result")
        if isinstance(payload, dict):
            return json.dumps({"worker_id": worker_id, **payload}, ensure_ascii=False)
        return json.dumps({"worker_id": worker_id, "result": payload}, ensure_ascii=False)

    def _remote_list_files(
        self,
        worker_id: str,
        path: str = ".",
        max_entries: int = 120,
        max_depth: int = 2,
    ) -> str:
        return self._call_readonly(
            worker_id,
            "list_files",
            {"path": path, "max_entries": max_entries, "max_depth": max_depth},
        )

    def _remote_grep(
        self,
        worker_id: str,
        pattern: str,
        path: str = ".",
        max_matches: int = 50,
    ) -> str:
        return self._call_readonly(
            worker_id,
            "grep_files",
            {"pattern": pattern, "path": path, "max_matches": max_matches},
        )

    def _remote_transfer(
        self,
        src_worker_id: str,
        src_path: str,
        dst_worker_id: str,
        dst_path: str,
        overwrite: bool = False,
        max_bytes: int = MAX_TRANSFER_FILE_BYTES,
    ) -> str:
        s_wid = (src_worker_id or "").strip()
        d_wid = (dst_worker_id or "").strip()
        s_path = (src_path or "").strip()
        d_path = (dst_path or "").strip()
        if not s_wid or not d_wid or not s_path or not d_path:
            return "错误：remote_transfer 必须提供 src_worker_id、src_path、dst_worker_id、dst_path。"
        cap = max(1, min(MAX_TRANSFER_FILE_BYTES, int(max_bytes)))
        transfer_id = "xf-" + secrets.token_hex(8)
        hasher = hashlib.sha256()
        offset = 0
        total_size: int | None = None
        chunks_sent = 0
        final_res: dict = {}

        try:
            while True:
                r_res = self.hub.run_readonly_task(
                    s_wid,
                    "file_chunk_read",
                    {"path": s_path, "offset": offset, "max_bytes": MAX_TRANSFER_CHUNK_BYTES},
                )
                if r_res.get("status") != "completed":
                    return self._format_task_error(s_wid, "file_chunk_read", r_res)
                r_payload = r_res.get("result") or {}
                if total_size is None:
                    total_size = int(r_payload.get("total_size", 0))
                    if total_size > cap:
                        return f"错误：源文件大小 {total_size} 字节超过上限 {cap} 字节。"
                data_b64 = str(r_payload.get("data_b64") or "")
                raw_chunk = base64.b64decode(data_b64.encode("ascii")) if data_b64 else b""
                hasher.update(raw_chunk)
                eof = bool(r_payload.get("eof", False))

                w_params: dict = {
                    "path": d_path,
                    "transfer_id": transfer_id,
                    "offset": offset,
                    "data_b64": data_b64,
                    "final": eof,
                    "overwrite": bool(overwrite),
                    "create_dirs": True,
                }
                if eof:
                    w_params["expected_sha256"] = hasher.hexdigest()

                w_res = self.hub.run_approved_task(d_wid, "file_chunk_write", w_params, wait_s=30.0)
                if w_res.get("status") != "completed":
                    return self._format_task_error(d_wid, "file_chunk_write", w_res)
                final_res = w_res.get("result") or {}
                chunks_sent += 1
                offset += len(raw_chunk)
                if eof:
                    break
        except Exception as exc:
            return f"错误：{exc}"

        return json.dumps(
            {
                "ok": True,
                "transfer_id": transfer_id,
                "src_worker_id": s_wid,
                "src_path": s_path,
                "dst_worker_id": d_wid,
                "dst_path": d_path,
                "resolved_dst_path": final_res.get("resolved_path"),
                "total_bytes": offset,
                "chunks": chunks_sent,
                "sha256": final_res.get("sha256") or hasher.hexdigest(),
            },
            ensure_ascii=False,
        )

    def _remote_shell(
        self,
        worker_id: str,
        command: str,
        cwd: str | None = None,
        timeout_s: int = 15,
        max_bytes: int = 32768,
        persist_on_timeout: bool = False,
        idempotency_key: str | None = None,
    ) -> str:
        clean_cmd = (command or "").strip()
        if not clean_cmd:
            return "错误：remote_shell 必须提供非空 command。"
        max_timeout = 25 if persist_on_timeout else 30
        params: dict = {
            "command": command,
            "timeout_s": max(1, min(max_timeout, int(timeout_s))),
            "max_bytes": max(1, min(65536, int(max_bytes))),
            "persist_on_timeout": bool(persist_on_timeout),
        }
        if cwd and cwd.strip():
            params["cwd"] = cwd.strip()
        if idempotency_key and idempotency_key.strip():
            params["idempotency_key"] = idempotency_key.strip()
        try:
            res = self.hub.run_approved_task(
                worker_id,
                "shell_exec",
                params,
                wait_s=float(params["timeout_s"]) + 5.0,
            )
        except Exception as exc:
            return f"错误：{exc}"
        if res.get("status") != "completed":
            return self._format_task_error(worker_id, "shell_exec", res)
        payload = res.get("result")
        if isinstance(payload, dict):
            return json.dumps({"worker_id": worker_id, **payload}, ensure_ascii=False)
        return json.dumps({"worker_id": worker_id, "result": payload}, ensure_ascii=False)

    def _remote_job_status(self, worker_id: str, job_id: str) -> str:
        return self._call_readonly(worker_id, "job_status", {"job_id": job_id})

    def _remote_job_logs(
        self,
        worker_id: str,
        job_id: str,
        offset: int = 0,
        max_bytes: int = 16384,
    ) -> str:
        return self._call_readonly(
            worker_id,
            "job_logs",
            {"job_id": job_id, "offset": offset, "max_bytes": max_bytes},
        )

    def _remote_job_inspect(self, worker_id: str, job_id: str) -> str:
        return self._call_readonly(worker_id, "job_inspect", {"job_id": job_id})

    def _tmux_list(self, worker_id: str, session: str | None = None) -> str:
        params: dict = {}
        if session is not None and session.strip():
            clean_s = session.strip()
            if not TMUX_SESSION_RE.fullmatch(clean_s):
                return "错误：session 名称格式非法（仅限字母、数字、_、.、-，且不能以符号开头）。"
            params["session"] = clean_s
        return self._call_readonly(worker_id, "tmux_list", params)

    def _tmux_capture(
        self,
        worker_id: str,
        target: str,
        lines: int = 80,
        max_bytes: int = 12288,
    ) -> str:
        clean_t = (target or "").strip()
        if not TMUX_TARGET_RE.fullmatch(clean_t):
            return "错误：target 格式非法（示例：'dev'、'dev:0.0' 或 '%1'）。"
        clamped_lines = max(1, min(400, int(lines)))
        clamped_bytes = max(256, min(32768, int(max_bytes)))
        return self._call_readonly(
            worker_id,
            "tmux_capture",
            {"target": clean_t, "lines": clamped_lines, "max_bytes": clamped_bytes},
        )

    def _propose_tmux_action(
        self,
        worker_id: str,
        action: str,
        reason: str,
        target: str | None = None,
        session: str | None = None,
        agent: str | None = None,
        prompt: str | None = None,
        command: str | None = None,
        text: str | None = None,
        cwd: str | None = None,
        window_name: str | None = None,
        press_enter: bool = True,
        key: str = "C-c",
        scope: str | None = None,
    ) -> str:
        act = (action or "").strip()
        if act not in ("tmux_new", "tmux_send", "tmux_interrupt", "tmux_kill"):
            return "错误：action 只能是 tmux_new、tmux_send、tmux_interrupt 或 tmux_kill。"
        clean_reason = (reason or "").strip()
        if not clean_reason:
            return "错误：必须提供清晰的操作理由 reason。"

        params: dict = {}
        if act == "tmux_new":
            clean_s = (session or "").strip()
            if not TMUX_SESSION_RE.fullmatch(clean_s):
                return "错误：tmux_new 必须提供合法的 session 名称（如 'scx-bench'）。"
            params["session"] = clean_s
            if agent is not None and agent.strip():
                try:
                    params["agent"] = normalize_tmux_agent(agent)
                except ValueError:
                    return f"错误：agent 预设只能是 {TMUX_AGENT_PRESETS} 之一（固定仅使用 Plus 账号预设 'agyp' 或 'codexp'）。"
            if command is not None and command.strip():
                if params.get("agent"):
                    return "错误：指定 agent 预设时请勿同时传 raw command（如需首条任务请填在 prompt 参数中）。"
                if "\r" in command or "\n" in command or "\x00" in command:
                    return "错误：command 必须是单行命令（禁止包含换行符）。"
                params["command"] = command.strip()
            if prompt is not None and prompt.strip():
                if not params.get("agent"):
                    return "错误：prompt 参数仅在指定 agent（'agyp' 或 'codexp'）时可用。"
                if "\r" in prompt or "\n" in prompt or "\x00" in prompt:
                    return "错误：prompt 必须是单行文本（禁止包含换行符）。"
                params["prompt"] = prompt.strip()
            if cwd is not None and cwd.strip():
                params["cwd"] = cwd.strip()
            if window_name is not None and window_name.strip():
                if not TMUX_SESSION_RE.fullmatch(window_name.strip()):
                    return "错误：window_name 格式非法。"
                params["window_name"] = window_name.strip()
        else:
            clean_t = (target or "").strip()
            if not TMUX_TARGET_RE.fullmatch(clean_t):
                return f"错误：{act} 必须提供合法的 target（如 'dev'、'dev:0.0' 或 '%1'）。"
            params["target"] = clean_t
            if act == "tmux_send":
                if text is None or not text or "\r" in text or "\n" in text or "\x00" in text:
                    return "错误：tmux_send 的 text 必须是非空单行文本（禁止包含换行符）。"
                params["text"] = text
                params["press_enter"] = bool(press_enter)
            elif act == "tmux_interrupt":
                clean_k = (key or "C-c").strip()
                if clean_k not in TMUX_INTERRUPT_KEYS:
                    return f"错误：key 只能是 {TMUX_INTERRUPT_KEYS} 之一。"
                params["key"] = clean_k
            elif act == "tmux_kill":
                eff_scope = (scope or ("pane" if (clean_t.startswith("%") or ":" in clean_t) else "session")).strip()
                if eff_scope not in ("session", "pane"):
                    return "错误：scope 只能是 'session' 或 'pane'。"
                if eff_scope == "session" and not TMUX_SESSION_RE.fullmatch(clean_t):
                    return "错误：scope='session' 时 target 必须是纯会话名。"
                params["scope"] = eff_scope

        try:
            apr = self.hub.request_approval(worker_id, act, params)
        except Exception as exc:
            return f"错误：{exc}"

        record = {
            "approval_id": apr["approval_id"],
            "worker_id": worker_id,
            "action": act,
            "params": params,
            "reason": clean_reason,
            "expires_at": apr.get("expires_at"),
        }
        self.pending_approvals.append(record)
        return (
            f"已创建待确认 tmux 终端操作申请（approval_id={record['approval_id']}，尚未执行）：\n"
            f"- 目标机器: {worker_id}\n"
            f"- 动作: {act} {json.dumps(params, ensure_ascii=False)}\n"
            f"- 理由: {clean_reason}\n"
            "请立即停止调用任何工具，用不超过 5 行的极简要点向用户展示待确认动作（不要输出长篇前置核查报告），等待用户点批准或回复“批准/ok”。"
        )

    def _run_remote_task(self, worker_id: str, task_name: str, wait_seconds: int = 4) -> str:
        clean_name = (task_name or "").strip()
        if not clean_name:
            return "错误：run_remote_task 必须提供白名单 task_name。"
        try:
            res = self.hub.run_approved_task(worker_id, "job_start", {"task_name": clean_name})
        except Exception as exc:
            return f"错误：{exc}"
        if res.get("status") != "completed":
            return self._format_task_error(worker_id, str(res.get("type") or "job_start"), res)

        payload = res.get("result") or {}
        job_id = payload.get("job_id")
        wait_clamped = max(0, min(15, int(wait_seconds)))
        if job_id and wait_clamped > 0:
            deadline = time.monotonic() + wait_clamped
            last_logs: dict | None = None
            while True:
                try:
                    log_res = self.hub.run_readonly_task(
                        worker_id,
                        "job_logs",
                        {"job_id": job_id, "offset": 0, "max_bytes": 16384},
                    )
                    if log_res.get("status") == "completed" and isinstance(log_res.get("result"), dict):
                        last_logs = log_res["result"]
                        if last_logs.get("status") in ("succeeded", "failed", "cancelled", "timed_out"):
                            if last_logs.get("total_bytes", 0) == 0:
                                time.sleep(0.08)
                                try:
                                    retry_res = self.hub.run_readonly_task(
                                        worker_id,
                                        "job_logs",
                                        {"job_id": job_id, "offset": 0, "max_bytes": 16384},
                                    )
                                    if retry_res.get("status") == "completed" and isinstance(retry_res.get("result"), dict):
                                        last_logs = retry_res["result"]
                                except Exception:
                                    pass
                            return json.dumps(
                                {
                                    "worker_id": worker_id,
                                    "task_name": clean_name,
                                    "job_id": job_id,
                                    "status": last_logs.get("status"),
                                    "chunk": last_logs.get("chunk", ""),
                                    "total_bytes": last_logs.get("total_bytes", 0),
                                    "dropped_bytes": last_logs.get("dropped_bytes", 0),
                                },
                                ensure_ascii=False,
                            )
                except Exception:
                    break
                if time.monotonic() >= deadline:
                    if last_logs is not None:
                        return json.dumps(
                            {
                                "worker_id": worker_id,
                                "task_name": clean_name,
                                "job_id": job_id,
                                "status": last_logs.get("status", "running"),
                                "chunk": last_logs.get("chunk", ""),
                                "total_bytes": last_logs.get("total_bytes", 0),
                                "dropped_bytes": last_logs.get("dropped_bytes", 0),
                            },
                            ensure_ascii=False,
                        )
                    break
                time.sleep(0.25)

        if isinstance(payload, dict):
            return json.dumps({"worker_id": worker_id, **payload}, ensure_ascii=False)
        return json.dumps({"worker_id": worker_id, "result": payload}, ensure_ascii=False)

    def _cancel_remote_job(self, worker_id: str, job_id: str) -> str:
        clean_jid = (job_id or "").strip()
        if not clean_jid:
            return "错误：cancel_remote_job 必须提供 job_id。"
        try:
            res = self.hub.run_approved_task(worker_id, "job_cancel", {"job_id": clean_jid})
        except Exception as exc:
            return f"错误：{exc}"
        if res.get("status") != "completed":
            return self._format_task_error(worker_id, str(res.get("type") or "job_cancel"), res)
        payload = res.get("result") or {}
        if isinstance(payload, dict):
            return json.dumps({"worker_id": worker_id, **payload}, ensure_ascii=False)
        return json.dumps({"worker_id": worker_id, "result": payload}, ensure_ascii=False)

    def _propose_remote_action(
        self,
        worker_id: str,
        action: str,
        reason: str,
        task_name: str | None = None,
        job_id: str | None = None,
    ) -> str:
        if action not in ("job_start", "job_cancel"):
            return "错误：action 只能是 job_start 或 job_cancel。"
        if action == "job_start":
            if not task_name or not task_name.strip():
                return "错误：job_start 必须提供白名单 task_name。"
            params = {"task_name": task_name.strip()}
        else:
            if not job_id or not job_id.strip():
                return "错误：job_cancel 必须提供 job_id。"
            params = {"job_id": job_id.strip()}

        try:
            apr = self.hub.request_approval(worker_id, action, params)
        except Exception as exc:
            return f"错误：{exc}"

        record = {
            "approval_id": apr["approval_id"],
            "worker_id": worker_id,
            "action": action,
            "params": params,
            "reason": reason,
            "expires_at": apr.get("expires_at"),
        }
        self.pending_approvals.append(record)
        return (
            f"已创建待确认操作申请（approval_id={record['approval_id']}，尚未执行）：\n"
            f"- 目标机器: {worker_id}\n"
            f"- 动作: {action} {json.dumps(params, ensure_ascii=False)}\n"
            f"- 理由: {reason}\n"
            "请立即停止调用修改类工具，并向用户清晰列出上述操作，等待用户回复 ok 确认。"
        )

    def tools(self) -> list[Tool]:
        items = [
            Tool(
                "list_workers",
                "列出集群内所有机器的在线状态、tier、本地权限策略、探针内存、负载、白名单任务和运行中后台任务。",
                {},
                self._list_workers,
                concurrency="shared",
            ),
            Tool(
                "host_metrics",
                "读取指定机器的实时系统与硬件指标；tier2 机器（如 nju-beast）会附带 GPU 显存、利用率和温度。传 detailed=true 或 units 可看磁盘/网卡与服务状态。",
                {
                    "worker_id": Parameter("目标 worker_id，例如 vps-dmit、nju-beast、laptop-arch。"),
                    "detailed": Parameter("是否采集磁盘/网卡/CPU累计值等详尽遥测。", "boolean", required=False),
                    "units": Parameter("可选只读查询的 systemd unit 名称列表。", "string_array", required=False),
                },
                self._host_metrics,
                concurrency="shared",
            ),
            Tool(
                "remote_read_file",
                "在允许读文件的机器（如 nju-beast、laptop-arch）的 allowed_roots 目录内只读读取文本文件；支持 start_line/end_line 行号分页并返回 sha256。",
                {
                    "worker_id": Parameter("目标 worker_id。"),
                    "path": Parameter("allowed_roots 内的相对文件路径或目录内绝对路径。"),
                    "max_bytes": Parameter("最多读取字节数（1..65536）。", "integer", required=False),
                    "start_line": Parameter("可选起始行号（1-indexed，含）。", "integer", required=False),
                    "end_line": Parameter("可选结束行号（1-indexed，含）。", "integer", required=False),
                },
                self._remote_read_file,
                concurrency="shared",
            ),
            Tool(
                "remote_list_files",
                "在开启目录白名单的机器（如 nju-beast、laptop-arch）只读列出文件与目录列表。",
                {
                    "worker_id": Parameter("目标 worker_id。"),
                    "path": Parameter("起始目录（默认 '.' 列出全部白名单根目录）。", required=False),
                    "max_entries": Parameter("最多返回条目数（1..500，默认 120）。", "integer", required=False),
                    "max_depth": Parameter("递归深度（1..4，默认 2）。", "integer", required=False),
                },
                self._remote_list_files,
                concurrency="shared",
            ),
            Tool(
                "remote_tree",
                "在开启目录白名单的机器上输出紧凑的目录树视图，便于快速浏览项目结构。",
                {
                    "worker_id": Parameter("目标 worker_id。"),
                    "path": Parameter("起始目录（默认 '.'）。", required=False),
                    "max_depth": Parameter("最大递归深度（1..6，默认 3）。", "integer", required=False),
                    "max_entries": Parameter("最多展示条目数（1..500，默认 200）。", "integer", required=False),
                },
                self._remote_tree,
                concurrency="shared",
            ),
            Tool(
                "remote_grep",
                "在开启目录白名单的机器（如 nju-beast、laptop-arch）白名单目录内按正则/关键字搜索文件内容。",
                {
                    "worker_id": Parameter("目标 worker_id。"),
                    "pattern": Parameter("搜索关键字或正则表达式。"),
                    "path": Parameter("起始子目录或文件（默认 '.'）。", required=False),
                    "max_matches": Parameter("最多返回匹配行数（1..200，默认 50）。", "integer", required=False),
                },
                self._remote_grep,
                concurrency="shared",
            ),
            Tool(
                "remote_secret_scan",
                "在白名单目录内扫描常见明文密钥/私钥/Token 泄漏风险（返回结果严格脱敏，仅含文件路径、行号、规则名与掩码片段）。",
                {
                    "worker_id": Parameter("目标 worker_id。"),
                    "path": Parameter("扫描起始目录或文件（默认 '.'）。", required=False),
                    "max_results": Parameter("最多返回命中条数（1..200，默认 50）。", "integer", required=False),
                },
                self._remote_secret_scan,
                concurrency="shared",
            ),
            Tool(
                "remote_job_status",
                "查询指定机器上后台任务的状态与退出码。",
                {
                    "worker_id": Parameter("目标 worker_id。"),
                    "job_id": Parameter("任务编号，如 job-1。"),
                },
                self._remote_job_status,
                concurrency="shared",
            ),
            Tool(
                "remote_job_logs",
                "按字节偏移从指定机器的 256 KiB 环形缓冲读取任务增量输出。",
                {
                    "worker_id": Parameter("目标 worker_id。"),
                    "job_id": Parameter("任务编号，如 job-1。"),
                    "offset": Parameter("非负起始字节偏移。", "integer", required=False),
                    "max_bytes": Parameter("最多读取字节数（1..65536）。", "integer", required=False),
                },
                self._remote_job_logs,
                concurrency="shared",
            ),
            Tool(
                "remote_job_inspect",
                "按需带外诊断指定机器上运行中的任务：返回 CPU 活性，tier1/2 还会触发 SIGUSR2 返回活跃 Python 叶节点调用栈。",
                {
                    "worker_id": Parameter("目标 worker_id。"),
                    "job_id": Parameter("任务编号，如 job-1。"),
                },
                self._remote_job_inspect,
                concurrency="shared",
            ),
            Tool(
                "tmux_list",
                "只读列出主力开发机（nju-beast、laptop-arch）上所有活跃 tmux 会话与窗格（含 target、当前命令、cwd、git 分支、是否附着）。",
                {
                    "worker_id": Parameter("目标 worker_id（仅支持开启 tmux 的 sandbox_exec 节点，如 nju-beast、laptop-arch）。"),
                    "session": Parameter("可选：仅筛选指定 tmux 会话名。", required=False),
                },
                self._tmux_list,
                concurrency="shared",
            ),
            Tool(
                "tmux_capture",
                "只读抓取主力开发机（nju-beast、laptop-arch）指定 tmux 窗格最近 N 行终端输出（自动清洗 ANSI 控制码并脱敏常见密钥）。",
                {
                    "worker_id": Parameter("目标 worker_id（如 nju-beast、laptop-arch）。"),
                    "target": Parameter("目标窗格标识，如 'dev'、'dev:0.0' 或 '%1'。"),
                    "lines": Parameter("向回抓取的行数（1..400，默认 80）。", "integer", required=False),
                    "max_bytes": Parameter("最大返回字节数（256..32768，默认 12288）。", "integer", required=False),
                },
                self._tmux_capture,
                concurrency="shared",
            ),
        ]
        if self.allow_direct_named_tasks:
            items.extend([
                Tool(
                    "run_remote_task",
                    "直接运行目标机器白名单（named_tasks）中的任务，无需人工审批；对短任务会短暂等待并直接返回输出。",
                    {
                        "worker_id": Parameter("目标 worker_id，例如 nju-beast、laptop-arch。"),
                        "task_name": Parameter("目标机器 named_tasks 白名单中的任务名，如 gpu_smi。"),
                        "wait_seconds": Parameter("启动后最多等待结果的秒数（0..15，默认 4）。", "integer", required=False),
                    },
                    self._run_remote_task,
                    concurrency="exclusive",
                ),
                Tool(
                    "cancel_remote_job",
                    "直接向目标机器上的运行中后台任务发送优雅取消（SIGINT），无需人工审批。",
                    {
                        "worker_id": Parameter("目标 worker_id。"),
                        "job_id": Parameter("需要停止的任务编号，如 job-1。"),
                    },
                    self._cancel_remote_job,
                    concurrency="exclusive",
                ),
                Tool(
                    "remote_write_file",
                    "在 sandbox_exec 机器的 allowed_roots 内原子新建、覆盖或追加 UTF-8 文本文件（<=256 KB，拒绝符号链接、路径穿越与敏感文件名）。",
                    {
                        "worker_id": Parameter("目标 worker_id，例如 nju-beast、laptop-arch。"),
                        "path": Parameter("allowed_roots 内的目标文件路径。"),
                        "content": Parameter("要写入的 UTF-8 文本内容。"),
                        "overwrite": Parameter("若文件已存在是否覆盖（默认 false）。", "boolean", required=False),
                        "append": Parameter("是否追加到文件末尾（默认 false，与 overwrite 互斥）。", "boolean", required=False),
                        "create_dirs": Parameter("父目录不存在时是否自动创建（默认 true）。", "boolean", required=False),
                    },
                    self._remote_write_file,
                    concurrency="exclusive",
                ),
                Tool(
                    "remote_edit_file",
                    "在 sandbox_exec 机器的 allowed_roots 内对已有文本文件执行精确搜索替换（支持单处 target/replacement 或多处 edits_json、可选 expected_sha256 乐观锁），原子写回并返回 unified diff。",
                    {
                        "worker_id": Parameter("目标 worker_id，例如 nju-beast、laptop-arch。"),
                        "path": Parameter("allowed_roots 内的目标文件路径。"),
                        "target": Parameter("单处修改时要精确匹配的原文（与 edits_json 二选一）。", required=False),
                        "replacement": Parameter("单处修改时的替换文本（可为空字符串表示删除）。", required=False),
                        "edits_json": Parameter("多处修改时的 JSON 数组，每项为 {\"target\": \"...\", \"replacement\": \"...\"}。", required=False),
                        "replace_all": Parameter("当 target 出现多次时是否全部替换（默认 false，多次命中将报错防止误改）。", "boolean", required=False),
                        "expected_sha256": Parameter("可选 64 位 sha256 乐观锁，若文件已被并发修改则拒绝写入。", required=False),
                    },
                    self._remote_edit_file,
                    concurrency="exclusive",
                ),
                Tool(
                    "remote_transfer",
                    "在两台受管机器之间分块流式传输任意二进制/大文件（<=50 MiB，256 KiB/块 + 端到端 SHA-256 校验 + allowed_roots 隔离），替代 sshfs 挂载。",
                    {
                        "src_worker_id": Parameter("源机器 worker_id，例如 laptop-arch 或 nju-beast。"),
                        "src_path": Parameter("源机器 allowed_roots 内的文件路径。"),
                        "dst_worker_id": Parameter("目标机器 worker_id（需 sandbox_exec 策略）。"),
                        "dst_path": Parameter("目标机器 allowed_roots 内的目标文件路径。"),
                        "overwrite": Parameter("若目标文件已存在是否覆盖（默认 false）。", "boolean", required=False),
                        "max_bytes": Parameter("单次传输允许的最大字节数（默认 52428800，即 50 MiB）。", "integer", required=False),
                    },
                    self._remote_transfer,
                    concurrency="exclusive",
                ),
                Tool(
                    "remote_shell",
                    "在策略为 sandbox_exec 的机器（如 nju-beast WSL、laptop-arch）上直接执行 shell 命令并同步返回 stdout/stderr；支持 persist_on_timeout=true（超时不杀进程，自动转为后台 tracked job 返回 job_id，配合 remote_job_status/remote_job_logs/cancel_remote_job 追进度）与 idempotency_key 防重试重复执行；小型 VPS 会遵循策略拒绝。",
                    {
                        "worker_id": Parameter("目标 worker_id，例如 nju-beast、laptop-arch。"),
                        "command": Parameter("要执行的 shell 命令。"),
                        "cwd": Parameter("可选工作目录。", required=False),
                        "timeout_s": Parameter("超时秒数（1..30，默认 15）。", "integer", required=False),
                        "max_bytes": Parameter("返回输出最大字节数（1..65536，默认 32768）。", "integer", required=False),
                        "persist_on_timeout": Parameter("超时后是否保留进程并转为后台 job 返回 job_id（默认 false）。", "boolean", required=False),
                        "idempotency_key": Parameter("可选幂等键（1..128 字符，[A-Za-z0-9_.:-]），重试相同键直接返回原结果或原 job_id，避免重复执行。", required=False),
                    },
                    self._remote_shell,
                    concurrency="exclusive",
                ),
            ])
        propose_desc = (
            "仅在用户明确要求创建网页确认链接时用于提议变更操作（job_start / job_cancel）；"
            "常规运行白名单任务或取消任务请优先直接调用 run_remote_task 或 cancel_remote_job。"
            if self.allow_direct_named_tasks
            else "提议变更类远程操作（job_start 启动白名单任务，或 job_cancel 优雅取消任务）。只提交人类审批，不会立即执行。"
        )
        items.append(
            Tool(
                "propose_remote_action",
                propose_desc,
                {
                    "worker_id": Parameter("目标 worker_id。"),
                    "action": Parameter("job_start 或 job_cancel。"),
                    "reason": Parameter("向用户解释为何需要执行该操作。"),
                    "task_name": Parameter("当 action=job_start 时必填的白名单任务名。", required=False),
                    "job_id": Parameter("当 action=job_cancel 时必填的任务编号。", required=False),
                },
                self._propose_remote_action,
                concurrency="exclusive",
            )
        )
        items.append(
            Tool(
                "propose_tmux_action",
                "在主力开发机（nju-beast、laptop-arch）上提议变更类 tmux 终端与本地 CLI Agent（固定仅用 Plus 预设 agyp 或 codexp）托管操作：tmux_new 新建会话（启动后自动跳过升级提示并自动确认审批目录的信任弹窗 modal_trust，支持通过 prompt 一步附带首条任务）、tmux_send 发送单行指令、tmux_interrupt 发送控制/导航键（C-c / Escape / Enter / Up / Down / BTab）、tmux_kill 关闭会话/窗格。提案前勿跑 remote_shell 做冗余核查。",
                {
                    "worker_id": Parameter("目标 worker_id（仅限 nju-beast、laptop-arch）。"),
                    "action": Parameter("tmux_new、tmux_send、tmux_interrupt 或 tmux_kill。"),
                    "reason": Parameter("向用户解释此操作目的的一句话简短理由。"),
                    "target": Parameter("当 action 为 tmux_send / tmux_interrupt / tmux_kill 时必填的目标窗格或会话（如 'dev:0.0'、'%1'、'dev'）。", required=False),
                    "session": Parameter("当 action=tmux_new 时必填的新会话名称（如 'agyp-cfg'）。", required=False),
                    "agent": Parameter("当 action=tmux_new 时可选：固定仅支持 'agyp' 或 'codexp'（用户口头说 agy/codex 时一律填 'agyp'/'codexp'，严禁使用裸 agy/codex）。", required=False),
                    "prompt": Parameter("当 action=tmux_new 且指定了 agent 时可选：会话就绪后立即自动提交的单行首条任务指令（一次批准即可完成建会话+过信任弹窗+发任务）。", required=False),
                    "command": Parameter("当 action=tmux_new 且未传 agent 时可选：创建普通终端会话后立即执行的单行 shell 命令。", required=False),
                    "text": Parameter("当 action=tmux_send 时必填：要字面量发送到窗格的单行命令或 Agent prompt。", required=False),
                    "cwd": Parameter("当 action=tmux_new 时可选的工作目录（如 '/home/xzq/.config'）。", required=False),
                    "window_name": Parameter("当 action=tmux_new 时可选的初始窗口名。", required=False),
                    "press_enter": Parameter("当 action=tmux_send 时是否在末尾发送回车（默认 true）。", "boolean", required=False),
                    "key": Parameter("当 action=tmux_interrupt 时发送的按键：C-c / C-d / C-z / Escape / Enter / Up / Down / Tab / BTab（Shift+Tab）/ Space。", required=False),
                    "scope": Parameter("当 action=tmux_kill 时关闭范围：'session' 或 'pane'。", required=False),
                },
                self._propose_tmux_action,
                concurrency="exclusive",
            )
        )
        return items

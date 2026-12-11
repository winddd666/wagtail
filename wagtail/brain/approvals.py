"""HITL approval resolution and tmux approval result formatting."""
from __future__ import annotations

import json
import pathlib
import re
import sys
from typing import Any

ROOT_DIR = pathlib.Path(__file__).resolve().parent.parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from .types import BrainReply  # noqa: E402


class BrainApprovalsMixin:
    """Resolve pending HITL approvals for remote actions, tmux, and external workers."""

    def resolve_approval(self, session_id: str, approve: bool, *, approval_id: str | None = None) -> BrainReply:
        state = self.sessions.load(session_id)
        sid = state["session_id"]
        pending = state.get("pending_approval")
        if not pending:
            return BrainReply(
                session_id=sid,
                text="当前会话没有待确认的远程操作。",
                pending_approval=None,
                tool_trace=[],
                model_calls=0,
            )

        aid = pending["approval_id"]
        batch_steps = list(pending.get("steps") or [pending])
        valid_aids = {str(s.get("approval_id") or "") for s in batch_steps} | {str(aid)}
        if approval_id is not None and approval_id.strip() and approval_id.strip() not in valid_aids:
            return BrainReply(
                session_id=sid,
                text=f"该审批按钮（{approval_id.strip()}）已过期，当前待确认项为 {aid}，请操作最新的审批卡片。",
                pending_approval=pending,
                tool_trace=[],
                model_calls=0,
            )

        if not approve:
            state["pending_approval"] = None
            self.sessions.save(state)
            if pending.get("kind") == "worker_dispatch":
                p = pending.get("params") or {}
                w_label = ", ".join(p["workers"]) if isinstance(p.get("workers"), list) and p.get("workers") else str(p.get("worker") or "?")
                msg = f"已取消外部派单申请：{w_label} → {p.get('dispatch_repo')}。"
            else:
                inflight_steps = [s for s in batch_steps if str(s.get("task_id") or "").strip()]
                unrun_steps = [s for s in batch_steps if not str(s.get("task_id") or "").strip()]
                rej_errs: list[str] = []
                for s_item in unrun_steps:
                    try:
                        self.hub.reject(str(s_item["approval_id"]))
                    except Exception as exc:
                        rej_errs.append(str(exc))
                if inflight_steps:
                    inf_label = "、".join(
                        f"{s['action']}@{s['worker_id']}(task_id={s['task_id']})" for s in inflight_steps
                    )
                    unrun_label = " → ".join(f"{s['action']}@{s['worker_id']}" for s in unrun_steps)
                    parts = [f"以下已派发步骤仍在后台执行中，无法撤回：{inf_label}。"]
                    if unrun_label:
                        parts.append(
                            f"已取消其余未执行步骤（{unrun_label}；远端 reject 提示：{'; '.join(rej_errs)}）。"
                            if rej_errs
                            else f"已取消其余未执行步骤：{unrun_label}。"
                        )
                    msg = "".join(parts)
                else:
                    label = " → ".join(f"{s['action']}@{s['worker_id']}" for s in batch_steps)
                    msg = (
                        f"已取消本地待确认操作（{label}；远端 reject 提示：{'; '.join(rej_errs)}）。"
                        if rej_errs
                        else f"已取消待确认操作：{label}。"
                    )
            self.sessions.append_raw_event(sid, "approval.rejected", {"approval_id": aid})
            state["recent_turns"].append({"role": "user", "content": "cancel"})
            state["recent_turns"].append({"role": "assistant", "content": msg})
            self.sessions.save(state)
            return BrainReply(
                session_id=sid,
                text=msg,
                pending_approval=None,
                tool_trace=[],
                model_calls=0,
            )

        if pending.get("kind") == "worker_dispatch":
            p = dict(pending.get("params") or {})
            raw_workers = p.get("workers")
            is_multi = isinstance(raw_workers, list) and len(raw_workers) > 0
            workers_to_run = [str(w).strip().lower() for w in raw_workers if str(w).strip()] if is_multi else [str(p.get("worker") or "").strip().lower()]
            try:
                wt = self._worker_tools_factory()
            except Exception as exc:
                return BrainReply(
                    session_id=sid,
                    text=f"外部派单执行异常（审批仍保留，可重试或取消）：{exc}",
                    pending_approval=pending,
                    tool_trace=[],
                    model_calls=0,
                )

            ok_results: list[dict[str, Any]] = []
            failed_workers: list[str] = []
            failed_details: list[str] = []
            for w in workers_to_run:
                call_params = dict(p)
                call_params["worker"] = w
                if is_multi and len(workers_to_run) > 1:
                    call_params.pop("task_id", None)
                try:
                    exec_res = wt.execute_dispatch(call_params)
                except Exception as exc:
                    failed_workers.append(w)
                    failed_details.append(f"{w}: {exc}")
                    continue
                if not exec_res.get("ok"):
                    err_detail = str(exec_res.get("error") or exec_res.get("body") or f"HTTP {exec_res.get('status')}")[:240]
                    failed_workers.append(w)
                    failed_details.append(f"{w}: {err_detail}")
                else:
                    ok_results.append(exec_res)

            if failed_workers:
                if is_multi:
                    pending["params"]["workers"] = list(failed_workers)
                    pending["params"]["worker"] = failed_workers[0]
                    pending["worker_id"] = f"external:{','.join(failed_workers)}"
                    state["pending_approval"] = pending
                    self.sessions.save(state)
                ok_prefix = (
                    f"部分外部派单已成功（{', '.join(r.get('worker', '?') for r in ok_results)}），"
                    if ok_results
                    else ""
                )
                return BrainReply(
                    session_id=sid,
                    text=f"{ok_prefix}外部派单唤醒失败（审批仍保留失败项，可重试或取消）：{'; '.join(failed_details)}",
                    pending_approval=pending,
                    tool_trace=[],
                    model_calls=0,
                )

            state["pending_approval"] = None
            self.sessions.save(state)
            res_payload: Any = ok_results[0] if (not is_multi and len(ok_results) == 1) else ok_results
            self.sessions.append_raw_event(sid, "approval.approved", {"approval_id": aid, "result": res_payload})
            followup = (
                "[系统已执行你刚才提议并经用户确认的外部 Worker 派单]\n"
                f"目标 Worker：{', '.join(workers_to_run)}\n"
                f"派单参数：{json.dumps(pending['params'], ensure_ascii=False)}\n"
                f"实际唤醒返回：{json.dumps(res_payload, ensure_ascii=False)}\n"
                "请向用户简明汇报实际唤醒结果（如状态码、task_id、以及几分钟后可用 worker_check_ack 检查 ACK）。"
            )
            return self.turn(sid, followup)

        executed_steps: list[dict] = []
        skipped_notes: list[str] = []
        for idx, step_item in enumerate(batch_steps):
            s_aid = str(step_item["approval_id"])
            existing_tid = str(step_item.get("task_id") or "").strip()
            try:
                if existing_tid:
                    exec_res = self.hub.get_task(existing_tid, wait_s=20.0)
                else:
                    try:
                        exec_res = self.hub.approve(s_aid, wait_s=20.0)
                    except Exception as appr_exc:
                        a_code = getattr(appr_exc, "http_status", None)
                        a_payload = getattr(appr_exc, "payload", None)
                        recovered_tid = (
                            str(a_payload.get("task_id") or "").strip()
                            if (a_code == 409 and isinstance(a_payload, dict))
                            else ""
                        )
                        if recovered_tid:
                            # Approval was already consumed on Hub (e.g. lost HTTP response); recover via original task_id
                            step_item = dict(step_item)
                            step_item["task_id"] = recovered_tid
                            batch_steps[idx] = step_item
                            existing_tid = recovered_tid
                            exec_res = self.hub.get_task(recovered_tid, wait_s=20.0)
                        else:
                            raise
            except Exception as exc:
                rem_steps = [dict(s) for s in batch_steps[idx:]]
                rem_pending = dict(rem_steps[0])
                if len(rem_steps) > 1:
                    rem_pending["steps"] = rem_steps
                else:
                    rem_pending.pop("steps", None)
                code = getattr(exc, "http_status", None)
                if not isinstance(code, int):
                    m = re.search(r"\bHTTP\s+(\d{3})\b", str(exc))
                    code = int(m.group(1)) if m else None
                if code in (404, 410) and not existing_tid:
                    renewed_steps: list[dict] = []
                    try:
                        for rs in rem_steps:
                            fresh = self.hub.request_approval(
                                rs["worker_id"],
                                rs["action"],
                                rs.get("params") or {},
                            )
                            new_rs = dict(rs)
                            new_rs["approval_id"] = str(fresh["approval_id"])
                            if "expires_at" in fresh:
                                new_rs["expires_at"] = fresh["expires_at"]
                            new_rs.pop("steps", None)
                            new_rs.pop("task_id", None)
                            renewed_steps.append(new_rs)
                    except Exception as renew_exc:
                        r_code = getattr(renew_exc, "http_status", None)
                        if not isinstance(r_code, int):
                            rm = re.search(r"\bHTTP\s+(\d{3})\b", str(renew_exc))
                            r_code = int(rm.group(1)) if rm else None
                        if r_code in (400, 403, 404):
                            done_prefix = (
                                self._format_tmux_approval_result(state, executed_steps) + "\n\n"
                                if (executed_steps and all(str(s.get("action", "")).startswith("tmux_") for s in executed_steps))
                                else ""
                            )
                            state["pending_approval"] = None
                            self.sessions.save(state)
                            return BrainReply(
                                session_id=sid,
                                text=f"{done_prefix}原审批单（{s_aid}）已失效且无法自动续期，已清理待确认状态：{renew_exc}",
                                pending_approval=None,
                                tool_trace=[],
                                model_calls=0,
                            )
                        state["pending_approval"] = rem_pending
                        self.sessions.save(state)
                        return BrainReply(
                            session_id=sid,
                            text=f"原审批单（{s_aid}）已超时，尝试续期时控制面暂不可达（审批仍保留，稍后可重试或取消）：{renew_exc}",
                            pending_approval=rem_pending,
                            tool_trace=[],
                            model_calls=0,
                        )
                    new_pending = dict(renewed_steps[0])
                    if len(renewed_steps) > 1:
                        new_pending["steps"] = renewed_steps
                    new_aid = str(new_pending["approval_id"])
                    done_prefix = (
                        self._format_tmux_approval_result(state, executed_steps) + "\n\n"
                        if (executed_steps and all(str(s.get("action", "")).startswith("tmux_") for s in executed_steps))
                        else ""
                    )
                    state["pending_approval"] = new_pending
                    self.sessions.save(state)
                    self.sessions.append_raw_event(
                        sid,
                        "approval.renewed",
                        {"old_approval_id": s_aid, "approval_id": new_aid},
                    )
                    desc_lines = [
                        f"- {rs['worker_id']}: {rs['action']} {json.dumps(rs.get('params') or {}, ensure_ascii=False)}"
                        for rs in renewed_steps
                    ]
                    done_note = f"（前 {len(executed_steps)} 步已完成）" if executed_steps else ""
                    return BrainReply(
                        session_id=sid,
                        text=(
                            f"{done_prefix}原审批单（{s_aid}）已超时或因控制面重启失效{done_note}，已自动为你续期生成新确认卡（{new_aid}）：\n"
                            + "\n".join(desc_lines)
                            + "\n请再点一次下方【✅ 批准执行】（或回复 ok）即可立即执行。"
                        ),
                        pending_approval=new_pending,
                        tool_trace=[],
                        model_calls=0,
                    )
                if code in (400, 403, 409) or (existing_tid and code == 404):
                    done_prefix = ""
                    if executed_steps:
                        if all(str(s.get("action", "")).startswith("tmux_") for s in executed_steps):
                            done_prefix = self._format_tmux_approval_result(state, executed_steps) + "\n\n"
                        else:
                            done_labels = ", ".join(f"{s['action']}@{s['worker_id']}" for s in executed_steps)
                            done_prefix = f"已完成前序步骤：{done_labels}\n\n"
                    dup_hint = "（若为重复点击请勿再次提交）" if code == 409 else ""
                    state["pending_approval"] = None
                    self.sessions.save(state)
                    return BrainReply(
                        session_id=sid,
                        text=f"{done_prefix}远程操作审批已终结{dup_hint}，已清理本地待确认状态：{exc}",
                        pending_approval=None,
                        tool_trace=[],
                        model_calls=0,
                    )
                done_prefix = (
                    self._format_tmux_approval_result(state, executed_steps) + "\n\n"
                    if (executed_steps and all(str(s.get("action", "")).startswith("tmux_") for s in executed_steps))
                    else ""
                )
                state["pending_approval"] = rem_pending
                self.sessions.save(state)
                return BrainReply(
                    session_id=sid,
                    text=f"{done_prefix}远程操作审批执行异常（剩余步骤仍保留，可重试或取消）：{exc}",
                    pending_approval=rem_pending,
                    tool_trace=[],
                    model_calls=0,
                )

            task_status = str(exec_res.get("status") or "")
            if task_status in ("queued", "dispatched") and idx + 1 < len(batch_steps):
                # Do NOT advance to dependent subsequent steps while this step is still running/queued on Worker.
                inflight_step = dict(step_item)
                if exec_res.get("task_id"):
                    inflight_step["task_id"] = str(exec_res["task_id"])
                rem_steps = [inflight_step, *[dict(s) for s in batch_steps[idx + 1:]]]
                rem_pending = dict(rem_steps[0])
                rem_pending["steps"] = rem_steps
                done_prefix = (
                    self._format_tmux_approval_result(state, executed_steps) + "\n\n"
                    if (executed_steps and all(str(s.get("action", "")).startswith("tmux_") for s in executed_steps))
                    else ""
                )
                state["pending_approval"] = rem_pending
                self.sessions.save(state)
                tid_note = f"（task_id={inflight_step.get('task_id')}）" if inflight_step.get("task_id") else ""
                return BrainReply(
                    session_id=sid,
                    text=(
                        f"{done_prefix}⏳ 步骤 `{step_item['action']}` @ `{step_item['worker_id']}` 仍在执行中"
                        f"（状态 `{task_status}`{tid_note}），已暂停执行后续 {len(batch_steps) - idx - 1} 个依赖步骤。\n"
                        "请稍候再点一次【✅ 批准执行】（或回复 `ok`）继续查询进度并推进后续步骤，不会重复批准该步。"
                    ),
                    pending_approval=rem_pending,
                    tool_trace=[],
                    model_calls=0,
                )

            executed_steps.append({
                "approval_id": s_aid,
                "worker_id": step_item["worker_id"],
                "action": step_item["action"],
                "params": step_item.get("params") or {},
                "result": exec_res,
            })
            if task_status != "completed":
                for unrun in batch_steps[idx + 1:]:
                    u_aid = str(unrun["approval_id"])
                    u_label = f"`{unrun['action']}` @ `{unrun['worker_id']}` ({u_aid})"
                    try:
                        self.hub.reject(u_aid)
                        skipped_notes.append(f"⏭ 已跳过并取消后续步骤 {u_label}（前置步骤未完成）")
                    except Exception as rej_exc:
                        skipped_notes.append(
                            f"⚠️ 已跳过后续步骤 {u_label}，但远端自动取消失败（请勿在控制面手动批准）：{rej_exc}"
                        )
                break

        state["pending_approval"] = None
        if executed_steps and all(str(s.get("action", "")).startswith("tmux_") for s in executed_steps):
            summary_text = self._format_tmux_approval_result(state, executed_steps, skipped_notes=skipped_notes)
            state["recent_turns"].append({"role": "user", "content": "批准"})
            state["recent_turns"].append({"role": "assistant", "content": summary_text})
            self.sessions.compact_if_needed(state)
            self.sessions.save(state)
            self.sessions.append_raw_event(sid, "approval.approved", {"approval_id": aid, "steps": executed_steps})
            return BrainReply(
                session_id=sid,
                text=summary_text,
                pending_approval=None,
                tool_trace=[],
                model_calls=0,
            )

        self.sessions.save(state)
        self.sessions.append_raw_event(sid, "approval.approved", {"approval_id": aid, "steps": executed_steps})
        skip_suffix = ("\n后续步骤处理：" + "；".join(skipped_notes)) if skipped_notes else ""
        if len(executed_steps) == 1 and not skipped_notes:
            only = executed_steps[0]
            followup = (
                "[系统已执行你刚才提议并经用户确认的远程操作]\n"
                f"目标机器：{only['worker_id']}\n"
                f"操作类型：{only['action']}\n"
                f"参数：{json.dumps(only['params'], ensure_ascii=False)}\n"
                f"控制面实际返回：{json.dumps(only['result'], ensure_ascii=False)}\n"
                "请直接基于上述返回（含 status、tui_state 与终端 preview）向用户简明汇报实际执行结果与下一步操作提示；禁止在汇报前连续发起多轮 remote_shell 深度排查让用户干等。"
            )
        else:
            followup = (
                "[系统已按顺序执行你刚才提议并经用户确认的多步远程操作]\n"
                f"执行明细：{json.dumps(executed_steps, ensure_ascii=False)}{skip_suffix}\n"
                "请直接基于上述返回（含各步 status、tui_state 与终端 preview）向用户简明汇报实际执行结果；禁止在汇报前连续发起多轮 remote_shell 深度排查让用户干等。"
            )
        return self.turn(sid, followup, max_calls_override=2)

    @staticmethod
    def _format_tmux_approval_result(
        state: dict,
        executed_steps: list[dict],
        *,
        skipped_notes: list[str] | None = None,
    ) -> str:
        """Render tmux HITL execution results immediately with 0 LLM round-trip latency and auto-maintain pane binding."""
        lines: list[str] = []
        last_preview = ""
        had_tmux_new = False
        cur_bound = state.get("bound_tmux") if isinstance(state.get("bound_tmux"), dict) else None

        for step in executed_steps:
            wid = str(step.get("worker_id") or "?")
            act = str(step.get("action") or "?")
            params = step.get("params") or {}
            res = step.get("result") or {}
            st = res.get("status")
            if st != "completed":
                if st in ("queued", "dispatched"):
                    tid_s = f"，task_id={res['task_id']}" if res.get("task_id") else ""
                    lines.append(f"⏳ `{wid}` · `{act}` 仍在后台执行中（状态 `{st}`{tid_s}），稍后发 `/tmux` 查看结果。")
                else:
                    err = res.get("error") or st or "unknown error"
                    lines.append(f"❌ `{wid}` · `{act}` 执行未完成：{err}")
                continue
            r_data = res.get("result") or {}
            tstate = r_data.get("tui_state") or "active"
            if isinstance(r_data.get("preview"), str) and r_data["preview"].strip():
                last_preview = r_data["preview"].strip()

            if act == "tmux_new":
                tgt = str(r_data.get("target") or f"{params.get('session', '?')}:0.0")
                ag = r_data.get("agent")
                ag_tag = f" `[{ag}]`" if ag else ""
                p_tag = " · 已提交首条指令" if r_data.get("prompt_sent") else ""
                s_err = f" · 启动命令异常：{r_data['startup_error']}" if r_data.get("startup_error") else ""
                lines.append(
                    f"✅ 已创建 `{wid}` → `{tgt}`{ag_tag}（目录 `{r_data.get('cwd', '')}`，状态 `{tstate}`{p_tag}{s_err}）"
                )
                cur_bound = {"worker_id": wid, "target": tgt}
                state["bound_tmux"] = cur_bound
                had_tmux_new = True
            elif act == "tmux_send":
                tgt = str(r_data.get("target") or params.get("target") or "?")
                lines.append(f"✅ 已发送到 `{wid}` → `{tgt}`（状态 `{tstate}`）")
            elif act == "tmux_interrupt":
                tgt = str(r_data.get("target") or params.get("target") or "?")
                k = r_data.get("key") or params.get("key") or "C-c"
                lines.append(f"✅ 已发送按键 `{k}` 到 `{wid}` → `{tgt}`（状态 `{tstate}`）")
            elif act == "tmux_kill":
                tgt = str(r_data.get("target") or params.get("target") or "?")
                sc = r_data.get("scope") or params.get("scope") or "session"
                lines.append(f"✅ 已关闭 `{wid}` → `{tgt}`（{sc}）")
                if cur_bound and cur_bound.get("worker_id") == wid:
                    b_tgt = str(cur_bound.get("target") or "")
                    if b_tgt == tgt or (sc == "session" and b_tgt.split(":", 1)[0] == tgt):
                        cur_bound = None
                        state["bound_tmux"] = None

        for note in (skipped_notes or []):
            lines.append(note)
        if last_preview:
            lines.append(f"```text\n{last_preview[-1800:]}\n```")
        final_bound = state.get("bound_tmux") if isinstance(state.get("bound_tmux"), dict) else None
        if had_tmux_new and final_bound and final_bound.get("worker_id") and final_bound.get("target"):
            lines.append(
                f"📌 已自动绑定 `{final_bound['worker_id']}:{final_bound['target']}`：发 `/send <内容>` 零延迟直发消息，`/key <Enter|Escape|C-c|BTab>` 发按键，`/tmux` 看实时画面。"
            )
        return "\n".join(lines)


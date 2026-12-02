"""CLI / REPL entrypoint connecting JarvisBrain to the live multi-machine Hub."""
from __future__ import annotations

import argparse
import pathlib

from .brain import JarvisBrain
from .hub_tools import DEFAULT_CLUSTER_DIR, HubClient

DEFAULT_STATE_DIR = pathlib.Path.home() / ".local" / "state" / "nano-jarvis-brain"


def _print_reply(reply) -> None:
    for item in reply.tool_trace:
        print(f"  [tool] {item['name']}({item['arguments']})")
    print(f"\nJarvis: {reply.text}\n")
    if reply.pending_approval:
        p = reply.pending_approval
        print(
            f"[待确认] approval_id={p['approval_id']} | {p['action']} @ {p['worker_id']} "
            f"{p['params']} —— 输入 ok 确认执行，或 cancel 取消。"
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Nano Jarvis Multi-Machine REPL")
    parser.add_argument("--session", default="default")
    parser.add_argument("--state-dir", default=str(DEFAULT_STATE_DIR))
    parser.add_argument("--cluster-dir", default=str(DEFAULT_CLUSTER_DIR))
    parser.add_argument("--hub-urls", help="Comma-separated Hub URLs overriding defaults")
    parser.add_argument("--once", help="Run a single turn and exit")
    args = parser.parse_args(argv)

    urls = [u.strip() for u in args.hub_urls.split(",") if u.strip()] if args.hub_urls else None
    hub = HubClient.from_cluster_dir(args.cluster_dir, hub_urls=urls)
    brain = JarvisBrain(hub, args.state_dir)

    if args.once:
        _print_reply(brain.turn(args.session, args.once))
        return 0

    print(f"Nano Jarvis REPL (session={args.session}, state={args.state_dir})")
    print("命令：/quit 退出 | /memory 查看记忆 | /session 查看会话摘要 | ok / cancel 审批")
    while True:
        try:
            line = input("\n你> ").strip()
        except (EOFError, KeyboardInterrupt):
            print()
            break
        if not line:
            continue
        if line in ("/quit", "/exit"):
            break
        if line == "/memory":
            print(brain.memory.read_all())
            continue
        if line == "/session":
            st = brain.sessions.load(args.session)
            print(f"turns={len(st['recent_turns'])} pending={st['pending_approval']}")
            if st["summary"]:
                print("summary:\n" + st["summary"])
            continue

        st = brain.sessions.load(args.session)
        if st.get("pending_approval") and line.lower() in ("ok", "y", "yes", "确认", "好", "确定"):
            _print_reply(brain.resolve_approval(args.session, True))
        elif st.get("pending_approval") and line.lower() in ("cancel", "n", "no", "取消"):
            _print_reply(brain.resolve_approval(args.session, False))
        else:
            _print_reply(brain.turn(args.session, line))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

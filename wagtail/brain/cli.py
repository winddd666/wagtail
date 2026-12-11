"""CLI entrypoint for Wagtail Resident Brain."""
from __future__ import annotations

import argparse
import pathlib
import sys

from ..hub_tools import DEFAULT_CLUSTER_DIR, HubClient
from ..llm import LLMProfile, resolve_llm_profile
from ..protocol import load_token_file
from .engine import WagtailBrain


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Wagtail Resident Brain CLI (Magpie / OpenAI-compatible)")
    parser.add_argument("--state-dir", default=str(pathlib.Path.home() / ".local" / "state" / "wagtail-brain"))
    parser.add_argument("--cluster-dir", default=str(DEFAULT_CLUSTER_DIR))
    parser.add_argument("--hub-urls", default=None)
    parser.add_argument("--admin-token-file", default=None)
    parser.add_argument("--ca-cert", default=None)
    parser.add_argument("--session", default="cli-default")
    parser.add_argument("--tier", choices=("resident", "smart"), default="resident")
    parser.add_argument("--base-url", default=None, help="Override resident LLM base_url (e.g. http://127.0.0.1:3425/v1)")
    parser.add_argument("--model", default=None, help="Override resident LLM model (e.g. qoder-team/qfmodel)")
    parser.add_argument("--once", default=None, help="Run a single user turn and exit")
    args = parser.parse_args(argv)

    urls = [u.strip() for u in args.hub_urls.split(",") if u.strip()] if args.hub_urls else None
    if args.admin_token_file:
        if not urls:
            raise ValueError("--hub-urls must be provided with --admin-token-file")
        hub = HubClient(urls, load_token_file(args.admin_token_file), ca_cert=args.ca_cert)
    else:
        hub = HubClient.from_cluster_dir(args.cluster_dir, hub_urls=urls)

    llm_profile = None
    if args.base_url or args.model:
        base_prof = resolve_llm_profile("resident")
        llm_profile = LLMProfile(
            base_url=args.base_url or (base_prof.base_url if base_prof else "http://127.0.0.1:3425/v1"),
            model=args.model or (base_prof.model if base_prof else "qoder-team/qfmodel"),
            api_key=(base_prof.api_key if base_prof else "magpie-local"),
            role="resident",
        )

    brain = WagtailBrain(hub=hub, state_dir=args.state_dir, llm_profile=llm_profile)
    try:
        if args.once:
            reply = brain.turn(args.session, args.once, tier=args.tier)
            print(reply.text)
            return 0
        prof = brain.llm_profile or resolve_llm_profile(args.tier)
        print(f"[wagtail.brain] session={args.session} profile={prof}", file=sys.stderr)
        while True:
            try:
                line = input("you> ").strip()
            except (EOFError, KeyboardInterrupt):
                print()
                break
            if not line:
                continue
            if line.lower() in ("exit", "quit", "/quit"):
                break
            if line.lower() in ("ok", "cancel") and brain.sessions.load(args.session).get("pending_approval"):
                reply = brain.resolve_approval(args.session, approve=(line.lower() == "ok"))
            else:
                reply = brain.turn(args.session, line, tier=args.tier)
            print(f"wagtail> {reply.text}\n")
        return 0
    finally:
        brain.close()


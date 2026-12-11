#!/usr/bin/env python3
"""Minimal zero-dependency GitHub App installation token minting & read-only verifier.

Uses Python standard library + system `openssl` for RS256 JWT signing so it runs
cleanly both locally and on remote Linux hosts without extra pip dependencies.
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import stat
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

API_BASE = "https://api.github.com"
API_VERSION = "2022-11-28"


def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def mint_jwt(issuer: str, key_path: Path, ttl_seconds: int = 540) -> str:
    now = int(time.time())
    header = {"alg": "RS256", "typ": "JWT"}
    payload = {
        "iat": now - 60,
        "exp": now + ttl_seconds,
        "iss": issuer,
    }
    signing_input = (
        f"{_b64url(json.dumps(header, separators=(',', ':')).encode('utf-8'))}."
        f"{_b64url(json.dumps(payload, separators=(',', ':')).encode('utf-8'))}"
    )
    proc = subprocess.run(
        ["openssl", "dgst", "-sha256", "-sign", str(key_path)],
        input=signing_input.encode("ascii"),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    if proc.returncode != 0:
        err = proc.stderr.decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"openssl signing failed: {err}")
    return f"{signing_input}.{_b64url(proc.stdout)}"


def gh_request(
    method: str,
    path: str,
    token: str,
    body: dict[str, Any] | None = None,
) -> Any:
    url = f"{API_BASE}{path}"
    data = None
    headers = {
        "Accept": "application/vnd.github+json",
        "Authorization": f"Bearer {token}",
        "X-GitHub-Api-Version": API_VERSION,
        "User-Agent": "wagtail-github-app-token",
    }
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"

    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            raw = resp.read().decode("utf-8")
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"GitHub API {method} {path} -> HTTP {exc.code}: {detail}") from exc


def resolve_installation_id(jwt_token: str, explicit_id: int | None) -> dict[str, Any]:
    installations = gh_request("GET", "/app/installations", jwt_token)
    if not isinstance(installations, list) or not installations:
        raise RuntimeError("No installations found for this GitHub App.")
    if explicit_id is not None:
        for item in installations:
            if int(item["id"]) == explicit_id:
                return item
        raise RuntimeError(f"Installation ID {explicit_id} not found.")
    if len(installations) == 1:
        return installations[0]
    ids = [f"{item['id']} ({item.get('account', {}).get('login')})" for item in installations]
    raise RuntimeError(f"Multiple installations found; specify --installation-id: {', '.join(ids)}")


def mint_installation_token(
    jwt_token: str,
    installation_id: int,
    repositories: list[str] | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {}
    if repositories:
        payload["repositories"] = repositories
    return gh_request(
        "POST",
        f"/app/installations/{installation_id}/access_tokens",
        jwt_token,
        body=payload if payload else None,
    )


def check_key_permissions(key_path: Path) -> str:
    if not key_path.exists():
        raise FileNotFoundError(f"Private key not found: {key_path}")
    mode = stat.S_IMODE(os.stat(key_path).st_mode)
    return oct(mode)


def main() -> int:
    parser = argparse.ArgumentParser(description="Mint or verify a GitHub App installation token.")
    parser.add_argument("--issuer", required=True, help="GitHub App Client ID or App ID.")
    parser.add_argument("--key", required=True, help="Path to GitHub App private key (.pem).")
    parser.add_argument("--installation-id", type=int, help="Explicit installation ID.")
    parser.add_argument(
        "--repo",
        action="append",
        help="Optional repository name (without owner) to scope the minted token.",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Run read-only verification without printing the raw token.",
    )
    parser.add_argument(
        "--verify-repo",
        help="Optional owner/repo to read recent open issues/PRs during --check.",
    )
    parser.add_argument(
        "--raw",
        action="store_true",
        help="Print only the raw installation token string (when not using --check).",
    )
    args = parser.parse_args()

    key_path = Path(args.key).expanduser()
    key_mode = check_key_permissions(key_path)
    jwt_token = mint_jwt(args.issuer, key_path)
    inst = resolve_installation_id(jwt_token, args.installation_id)
    inst_id = int(inst["id"])
    token_resp = mint_installation_token(jwt_token, inst_id, repositories=args.repo)
    inst_token = token_resp["token"]

    if args.check:
        app_info = gh_request("GET", "/app", jwt_token)
        repos_resp = gh_request("GET", "/installation/repositories", inst_token)
        repo_names = [r["full_name"] for r in repos_resp.get("repositories", [])]
        summary: dict[str, Any] = {
            "key_mode": key_mode,
            "app": {
                "id": app_info.get("id"),
                "slug": app_info.get("slug"),
                "bot_login": f"{app_info.get('slug')}[bot]" if app_info.get("slug") else None,
                "name": app_info.get("name"),
                "owner": app_info.get("owner", {}).get("login"),
            },
            "installation": {
                "id": inst_id,
                "account": inst.get("account", {}).get("login"),
                "repository_selection": inst.get("repository_selection"),
                "permissions": token_resp.get("permissions"),
                "expires_at": token_resp.get("expires_at"),
            },
            "accessible_repositories": repo_names,
        }
        if args.verify_repo:
            issues = gh_request(
                "GET",
                f"/repos/{args.verify_repo}/issues?state=open&per_page=5",
                inst_token,
            )
            summary["verify_repo_open_items"] = [
                {
                    "number": it.get("number"),
                    "type": "pr" if "pull_request" in it else "issue",
                    "title": it.get("title"),
                }
                for it in issues
            ]
        print(json.dumps(summary, ensure_ascii=False, indent=2))
        return 0

    if args.raw:
        sys.stdout.write(inst_token)
    else:
        safe_out = {
            "installation_id": inst_id,
            "expires_at": token_resp.get("expires_at"),
            "permissions": token_resp.get("permissions"),
            "token": inst_token,
        }
        print(json.dumps(safe_out, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

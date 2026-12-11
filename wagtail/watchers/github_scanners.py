"""GitHub issue, PR, and commit scanner mixin for UnifiedWatcher."""
from __future__ import annotations

import json
import os
import re
import urllib.parse
from typing import Any


class GitHubWatchersMixin:
    """Scanners for github_issues, github_prs, and github_commits."""

    def _github_headers(self, cfg: dict[str, Any]) -> dict[str, str]:
        hdrs = {
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        }
        token_env = str(cfg.get("token_env") or "GITHUB_TOKEN").strip()
        tok = os.environ.get(token_env, "").strip()
        if not tok:
            tok_file = self.store.state_dir / "github.token"
            if tok_file.is_file():
                try:
                    tok = tok_file.read_text(encoding="utf-8").strip()
                except OSError:
                    tok = ""
        if tok:
            hdrs["Authorization"] = f"Bearer {tok}"
        return hdrs

    def _scan_github_issues(
        self, rule: dict[str, Any]
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        cfg = rule["config"]
        repo = str(cfg.get("repo") or "").strip()
        if "/" not in repo:
            raise ValueError("github_issues requires config.repo='owner/repo'")
        state_filter = str(cfg.get("state") or "open").strip()
        watch_labels = [str(lb).strip() for lb in (cfg.get("labels") or []) if str(lb).strip()]
        watch_numbers = [int(n) for n in (cfg.get("numbers") or []) if str(n).strip().isdigit()]
        watch_author = str(cfg.get("author") or "").strip().lower()

        prev_state = rule.get("state") if isinstance(rule.get("state"), dict) else None
        prev = prev_state.get("items") if isinstance(prev_state, dict) else None
        prev_etag = str(prev_state.get("etag") or "") if isinstance(prev_state, dict) else ""
        gh_headers = self._github_headers(cfg)

        current: dict[str, dict[str, Any]] = {}
        new_etag = prev_etag
        if watch_numbers:
            item_etags: dict[str, str] = dict((prev_state or {}).get("item_etags") or {})
            for num_i in watch_numbers:
                num = str(num_i)
                hdrs = dict(gh_headers)
                if item_etags.get(num) and prev and num in prev:
                    hdrs["If-None-Match"] = item_etags[num]
                status, body, resp_hdrs = self._fetch(
                    f"https://api.github.com/repos/{repo}/issues/{num_i}",
                    hdrs,
                    15.0,
                )
                if status == 304 and prev and num in prev:
                    current[num] = prev[num]
                    continue
                if not (200 <= status < 300):
                    raise RuntimeError(f"GitHub issue #{num_i} HTTP {status}: {body[:160]}")
                item = json.loads(body)
                if resp_hdrs.get("etag"):
                    item_etags[num] = resp_hdrs["etag"]
                labels = sorted(str(lb.get("name") or "") for lb in (item.get("labels") or []) if isinstance(lb, dict))
                current[num] = {
                    "title": str(item.get("title") or ""),
                    "state": str(item.get("state") or "open"),
                    "labels": labels,
                    "comments": int(item.get("comments") or 0),
                    "updated_at": str(item.get("updated_at") or ""),
                    "url": str(item.get("html_url") or ""),
                }
            if prev is None:
                return {"items": current, "item_etags": item_etags}, []
        else:
            item_etags = {}
            url = f"https://api.github.com/repos/{repo}/issues?state={state_filter}&per_page=30"
            hdrs = dict(gh_headers)
            if prev_etag and prev is not None:
                hdrs["If-None-Match"] = prev_etag
            status, body, resp_hdrs = self._fetch(url, hdrs, 15.0)
            if status == 304 and prev_state is not None:
                return prev_state, []
            if not (200 <= status < 300):
                raise RuntimeError(f"GitHub issues HTTP {status}: {body[:160]}")
            if resp_hdrs.get("etag"):
                new_etag = resp_hdrs["etag"]
            raw_items = json.loads(body)
            if not isinstance(raw_items, list):
                raise RuntimeError("Unexpected GitHub issues payload")

            for item in raw_items:
                if "pull_request" in item:
                    continue
                if watch_author and str((item.get("user") or {}).get("login") or "").lower() != watch_author:
                    continue
                num = str(item["number"])
                labels = sorted(str(lb.get("name") or "") for lb in (item.get("labels") or []) if isinstance(lb, dict))
                if watch_labels and not any(lb in labels for lb in watch_labels):
                    continue
                current[num] = {
                    "title": str(item.get("title") or ""),
                    "state": str(item.get("state") or "open"),
                    "labels": labels,
                    "comments": int(item.get("comments") or 0),
                    "updated_at": str(item.get("updated_at") or ""),
                    "url": str(item.get("html_url") or ""),
                }
            if prev is None:
                return {"items": current, "etag": new_etag}, []

        events: list[dict[str, Any]] = []
        for num, info in current.items():
            old = prev.get(num)
            if old is None:
                lb_text = ", ".join(info["labels"]) if info["labels"] else "无标签"
                events.append(
                    {
                        "dedup_key": f"issue:{num}:new:{info['updated_at']}",
                        "title": f"[{repo}] 新关注 Issue #{num}",
                        "summary": f"{info['title']}（标签：{lb_text}）",
                        "url": info["url"],
                        "payload": {"repo": repo, "issue_number": int(num), **info},
                    }
                )
            elif (
                old.get("labels") != info["labels"]
                or int(old.get("comments", 0)) < info["comments"]
                or (old.get("state") and info.get("state") and old.get("state") != info.get("state"))
            ):
                added = [lb for lb in info["labels"] if lb not in (old.get("labels") or [])]
                change_parts = []
                if old.get("state") and info.get("state") and old.get("state") != info.get("state"):
                    change_parts.append(f"状态 {old.get('state')}→{info.get('state')}")
                if added:
                    change_parts.append(f"新增标签: {', '.join(added)}")
                if info["comments"] > int(old.get("comments", 0)):
                    change_parts.append(f"评论 {old.get('comments', 0)}→{info['comments']}")
                events.append(
                    {
                        "dedup_key": f"issue:{num}:upd:{info['updated_at']}:{info.get('state')}:{info['comments']}:{','.join(info['labels'])}",
                        "title": f"[{repo}] Issue #{num} 状态更新",
                        "summary": f"{info['title']}（{'；'.join(change_parts) or '有更新'}）",
                        "url": info["url"],
                        "payload": {"repo": repo, "issue_number": int(num), **info},
                    }
                )
        out_state: dict[str, Any] = {"items": current}
        if watch_numbers:
            out_state["item_etags"] = item_etags
        elif new_etag:
            out_state["etag"] = new_etag
        return out_state, events

    def _scan_github_prs(
        self, rule: dict[str, Any]
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        cfg = rule["config"]
        repo = str(cfg.get("repo") or "").strip()
        if "/" not in repo:
            raise ValueError("github_prs requires config.repo='owner/repo'")
        state_filter = str(cfg.get("state") or "open").strip()
        watch_numbers = [int(n) for n in (cfg.get("numbers") or []) if str(n).strip().isdigit()]
        watch_author = str(cfg.get("author") or "").strip().lower()
        track_reviews = bool(cfg.get("track_reviews", True))
        track_comments = bool(cfg.get("track_comments", track_reviews))

        prev_state = rule.get("state") if isinstance(rule.get("state"), dict) else None
        prev = prev_state.get("prs") if isinstance(prev_state, dict) else None
        prev_etag = str(prev_state.get("etag") or "") if isinstance(prev_state, dict) else ""
        gh_headers = self._github_headers(cfg)

        current: dict[str, dict[str, Any]] = {}
        new_etag = prev_etag
        pr_etags: dict[str, str] = dict((prev_state or {}).get("pr_etags") or {})
        if watch_numbers:
            for num_i in watch_numbers:
                num = str(num_i)
                hdrs = dict(gh_headers)
                if pr_etags.get(num) and prev and num in prev:
                    hdrs["If-None-Match"] = pr_etags[num]
                status, body, resp_hdrs = self._fetch(
                    f"https://api.github.com/repos/{repo}/pulls/{num_i}",
                    hdrs,
                    15.0,
                )
                if status == 304 and prev and num in prev:
                    current[num] = dict(prev[num])
                    continue
                if not (200 <= status < 300):
                    raise RuntimeError(f"GitHub PR #{num_i} HTTP {status}: {body[:160]}")
                pr = json.loads(body)
                if resp_hdrs.get("etag"):
                    pr_etags[num] = resp_hdrs["etag"]
                current[num] = {
                    "title": str(pr.get("title") or ""),
                    "author": str((pr.get("user") or {}).get("login") or ""),
                    "state": "merged" if pr.get("merged") or pr.get("merged_at") else str(pr.get("state") or "open"),
                    "draft": bool(pr.get("draft")),
                    "head_sha": str((pr.get("head") or {}).get("sha") or "")[:10],
                    "updated_at": str(pr.get("updated_at") or ""),
                    "url": str(pr.get("html_url") or ""),
                }
            if prev is None:
                for info in current.values():
                    info["reviews_synced_at"] = info["updated_at"]
                    info["comments_synced_at"] = info["updated_at"]
                return {"prs": current, "pr_etags": pr_etags}, []
        else:
            url = f"https://api.github.com/repos/{repo}/pulls?state={state_filter}&per_page=20"
            hdrs = dict(gh_headers)
            if prev_etag and prev is not None:
                hdrs["If-None-Match"] = prev_etag
            status, body, resp_hdrs = self._fetch(url, hdrs, 15.0)
            if status == 304 and prev_state is not None:
                needs_sub_retry = False
                if prev and (track_reviews or track_comments):
                    for info in prev.values():
                        upd = str(info.get("updated_at") or "")
                        if track_reviews and str(info.get("reviews_synced_at") or upd) != upd:
                            needs_sub_retry = True
                            break
                        if track_comments and str(info.get("comments_synced_at") or upd) != upd:
                            needs_sub_retry = True
                            break
                if not needs_sub_retry:
                    return prev_state, []
                current = {k: dict(v) for k, v in (prev or {}).items()}
            else:
                if not (200 <= status < 300):
                    raise RuntimeError(f"GitHub PRs HTTP {status}: {body[:160]}")
                if resp_hdrs.get("etag"):
                    new_etag = resp_hdrs["etag"]
                raw_items = json.loads(body)
                if not isinstance(raw_items, list):
                    raise RuntimeError("Unexpected GitHub PRs payload")

                for pr in raw_items:
                    author_login = str((pr.get("user") or {}).get("login") or "")
                    if watch_author and author_login.lower() != watch_author:
                        continue
                    num = str(pr["number"])
                    current[num] = {
                        "title": str(pr.get("title") or ""),
                        "author": author_login,
                        "state": "merged" if pr.get("merged_at") else str(pr.get("state") or "open"),
                        "draft": bool(pr.get("draft")),
                        "head_sha": str((pr.get("head") or {}).get("sha") or "")[:10],
                        "updated_at": str(pr.get("updated_at") or ""),
                        "url": str(pr.get("html_url") or ""),
                    }

                if prev is None:
                    for info in current.values():
                        info["reviews_synced_at"] = info["updated_at"]
                        info["comments_synced_at"] = info["updated_at"]
                    return {"prs": current, "etag": new_etag}, []

        events: list[dict[str, Any]] = []
        # Detect open PRs that disappeared from list mode -> check whether merged or closed
        if not watch_numbers and state_filter == "open":
            for old_num, old_info in prev.items():
                if old_num in current:
                    continue
                st_p, body_p, _ = self._fetch(f"https://api.github.com/repos/{repo}/pulls/{old_num}", gh_headers, 15.0)
                if 200 <= st_p < 300:
                    try:
                        pr_detail = json.loads(body_p)
                        detail_state = str(pr_detail.get("state") or "").strip().lower()
                        merged = bool(pr_detail.get("merged") or pr_detail.get("merged_at"))
                        if not merged and detail_state != "closed":
                            # Pagination drop guard: PR is still open beyond page 1, keep it tracked
                            current[old_num] = dict(old_info)
                            continue
                        st_label = "已合并 (merged)" if merged else f"已关闭 ({detail_state or 'closed'})"
                        ev_type = "pr_merged" if merged else "pr_closed"
                        events.append(
                            {
                                "dedup_key": f"pr:{old_num}:{ev_type}:{pr_detail.get('updated_at', '')}",
                                "title": f"[{repo}] PR #{old_num} {st_label}",
                                "summary": str(pr_detail.get("title") or old_info.get("title") or ""),
                                "url": str(pr_detail.get("html_url") or old_info.get("url") or ""),
                                "payload": {
                                    "event_type": ev_type,
                                    "repo": repo,
                                    "pr_number": int(old_num),
                                    "merged": merged,
                                    "author": str(old_info.get("author") or ""),
                                },
                            }
                        )
                    except Exception:
                        pass

        for num, info in current.items():
            old = prev.get(num)
            if old is None:
                info["reviews_synced_at"] = info["updated_at"]
                info["comments_synced_at"] = info["updated_at"]
                ev_type = "pr_open_draft" if info["draft"] else "pr_open"
                events.append(
                    {
                        "dedup_key": f"pr:{num}:open:{info['head_sha']}",
                        "title": f"[{repo}] 新 PR #{num} ({info['author']})",
                        "summary": info["title"],
                        "url": info["url"],
                        "payload": {"event_type": ev_type, "repo": repo, "pr_number": int(num), **info},
                    }
                )
                continue

            seen_rev_ids = list(old.get("seen_review_ids") or [])
            seen_cmt_ids = list(old.get("seen_comment_ids") or [])
            prev_rev_sync = str(old.get("reviews_synced_at") or old.get("updated_at") or "")
            prev_cmt_sync = str(old.get("comments_synced_at") or old.get("updated_at") or "")
            new_rev_sync = prev_rev_sync
            new_cmt_sync = prev_cmt_sync

            old_st = str(old.get("state") or "open")
            cur_st = str(info.get("state") or "open")
            if old_st != cur_st:
                st_label = "已合并 (merged)" if cur_st == "merged" else f"状态变更 ({old_st}→{cur_st})"
                events.append(
                    {
                        "dedup_key": f"pr:{num}:state:{cur_st}:{info['updated_at']}",
                        "title": f"[{repo}] PR #{num} {st_label}",
                        "summary": info["title"],
                        "url": info["url"],
                        "payload": {
                            "event_type": "pr_merged" if cur_st == "merged" else "pr_closed",
                            "repo": repo,
                            "pr_number": int(num),
                            **info,
                        },
                    }
                )

            if old.get("head_sha") != info["head_sha"] or old.get("draft") != info["draft"]:
                became_ready = bool(old.get("draft") and not info["draft"])
                note = "转为 Ready" if became_ready else f"新提交 {info['head_sha']}"
                events.append(
                    {
                        "dedup_key": f"pr:{num}:upd:{info['head_sha']}:{info['draft']}",
                        "title": f"[{repo}] PR #{num} 更新",
                        "summary": f"{info['title']}（{note}）",
                        "url": info["url"],
                        "payload": {
                            "event_type": "pr_ready" if became_ready else "pr_update",
                            "repo": repo,
                            "pr_number": int(num),
                            **info,
                        },
                    }
                )

            if track_reviews and prev_rev_sync != info["updated_at"]:
                st_r, body_r = self._http_get(
                    f"https://api.github.com/repos/{repo}/pulls/{num}/reviews?per_page=100",
                    gh_headers,
                    15.0,
                )
                if 200 <= st_r < 300:
                    revs = json.loads(body_r)
                    if isinstance(revs, list):
                        prev_rev_set = set(seen_rev_ids)
                        for rev in revs:
                            rid = str(rev.get("id") or "")
                            rstate = str(rev.get("state") or "")
                            if not rid or rstate == "PENDING":
                                continue
                            if rid not in prev_rev_set:
                                seen_rev_ids.append(rid)
                                submitted = str(rev.get("submitted_at") or "")
                                if not prev_rev_sync or not submitted or submitted > prev_rev_sync:
                                    author = str((rev.get("user") or {}).get("login") or "?")
                                    snippet = re.sub(r"\s+", " ", str(rev.get("body") or "")).strip()[:160]
                                    events.append(
                                        {
                                            "dedup_key": f"pr:{num}:rev:{rid}",
                                            "title": f"[{repo}] PR #{num} 新 Review ({author}: {rstate})",
                                            "summary": snippet or f"{info['title']}（状态：{rstate}）",
                                            "url": str(rev.get("html_url") or info["url"]),
                                            "payload": {
                                                "event_type": "pr_review",
                                                "repo": repo,
                                                "pr_number": int(num),
                                                "review_id": rid,
                                                "review_state": rstate,
                                                "author": author,
                                            },
                                        }
                                    )
                        new_rev_sync = info["updated_at"]

            if track_comments and prev_cmt_sync != info["updated_at"]:
                st_c, body_c = self._http_get(
                    f"https://api.github.com/repos/{repo}/issues/{num}/comments?per_page=100",
                    gh_headers,
                    15.0,
                )
                if 200 <= st_c < 300:
                    cmts = json.loads(body_c)
                    if isinstance(cmts, list):
                        prev_cmt_set = set(seen_cmt_ids)
                        cmd_authors = {
                            str(a).strip().lower()
                            for a in (
                                cfg.get("command_authors")
                                or (cfg.get("auto_dispatch") or {}).get("command_authors")
                                or [repo.split("/")[0]]
                            )
                            if str(a).strip()
                        }
                        for cmt in cmts:
                            cid = str(cmt.get("id") or "")
                            if not cid:
                                continue
                            if cid not in prev_cmt_set:
                                seen_cmt_ids.append(cid)
                                created = str(cmt.get("created_at") or "")
                                if not prev_cmt_sync or not created or created > prev_cmt_sync:
                                    author = str((cmt.get("user") or {}).get("login") or "?")
                                    raw_body = str(cmt.get("body") or "").strip()
                                    snippet = re.sub(r"\s+", " ", raw_body).strip()[:160]
                                    # Check for owner /review [qbot|dot|all] trigger command
                                    ev_type = "pr_comment"
                                    req_workers: list[str] | None = None
                                    first_line = raw_body.splitlines()[0].strip().lower() if raw_body else ""
                                    if author.lower() in cmd_authors and re.match(r"^/review(?:\s|$)", first_line):
                                        tokens = first_line.split()[1:]
                                        if not tokens or "all" in tokens or "both" in tokens:
                                            ev_type = "pr_review_cmd"
                                            req_workers = ["qbot", "dot"]
                                        else:
                                            valid_toks = [t for t in tokens if t in ("qbot", "dot")]
                                            if valid_toks:
                                                ev_type = "pr_review_cmd"
                                                req_workers = list(dict.fromkeys(valid_toks))
                                            else:
                                                # Unknown worker typo (e.g. /review dott) -> never expand to all workers
                                                ev_type = "pr_comment"
                                                req_workers = []
                                    events.append(
                                        {
                                            "dedup_key": f"pr:{num}:cmt:{cid}",
                                            "title": f"[{repo}] PR #{num} {'复审指令' if ev_type == 'pr_review_cmd' else '新评论'} ({author})",
                                            "summary": snippet or info["title"],
                                            "url": str(cmt.get("html_url") or info["url"]),
                                            "payload": {
                                                "event_type": ev_type,
                                                "repo": repo,
                                                "pr_number": int(num),
                                                "head_sha": info["head_sha"],
                                                "comment_id": cid,
                                                "author": author,
                                                "requested_workers": req_workers or [],
                                            },
                                        }
                                    )
                        new_cmt_sync = info["updated_at"]

            info["seen_review_ids"] = seen_rev_ids[-100:]
            info["seen_comment_ids"] = seen_cmt_ids[-100:]
            info["reviews_synced_at"] = new_rev_sync
            info["comments_synced_at"] = new_cmt_sync

        out_state: dict[str, Any] = {"prs": current}
        if watch_numbers:
            out_state["pr_etags"] = pr_etags
        elif new_etag:
            out_state["etag"] = new_etag
        return out_state, events

    def _scan_github_commits(
        self, rule: dict[str, Any]
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        cfg = rule["config"]
        repo = str(cfg.get("repo") or "").strip()
        if "/" not in repo:
            raise ValueError("github_commits requires config.repo='owner/repo'")
        branch = str(cfg.get("branch") or "").strip()
        q = f"sha={urllib.parse.quote(branch)}&per_page=10" if branch else "per_page=10"
        url = f"https://api.github.com/repos/{repo}/commits?{q}"
        prev_state = rule.get("state") if isinstance(rule.get("state"), dict) else None
        prev_shas = prev_state.get("seen_shas") if isinstance(prev_state, dict) else None
        prev_etag = str(prev_state.get("etag") or "") if isinstance(prev_state, dict) else ""
        hdrs = self._github_headers(cfg)
        if prev_etag and prev_shas is not None:
            hdrs["If-None-Match"] = prev_etag
        status, body, resp_hdrs = self._fetch(url, hdrs, 15.0)
        if status == 304 and prev_state is not None:
            return prev_state, []
        if not (200 <= status < 300):
            raise RuntimeError(f"GitHub commits HTTP {status}: {body[:160]}")
        raw_items = json.loads(body)
        if not isinstance(raw_items, list):
            raise RuntimeError("Unexpected GitHub commits payload")
        new_etag = resp_hdrs.get("etag") or prev_etag
        cur_shas = [str(c.get("sha") or "")[:12] for c in raw_items if isinstance(c, dict) and c.get("sha")]
        if prev_shas is None:
            return {"seen_shas": cur_shas, "etag": new_etag}, []

        prev_set = set(prev_shas)
        events: list[dict[str, Any]] = []
        branch_label = f" ({branch})" if branch else ""
        for c in reversed(raw_items):
            if not isinstance(c, dict):
                continue
            sha = str(c.get("sha") or "")[:12]
            if not sha or sha in prev_set:
                continue
            msg = str(((c.get("commit") or {}).get("message") or "")).splitlines()[0].strip()[:140]
            author = str(
                ((c.get("author") or {}).get("login"))
                or ((c.get("commit") or {}).get("author") or {}).get("name")
                or "?"
            )
            is_merge = msg.lower().startswith("merge pull request") or len(c.get("parents") or []) > 1
            kind_label = "合并提交" if is_merge else "新提交"
            events.append(
                {
                    "dedup_key": f"commit:{sha}",
                    "title": f"[{repo}{branch_label}] {kind_label} {sha[:7]} ({author})",
                    "summary": msg or sha,
                    "url": str(c.get("html_url") or f"https://github.com/{repo}/commit/{sha}"),
                    "payload": {
                        "source_kind": "github_commits",
                        "repo": repo,
                        "branch": branch,
                        "sha": sha,
                        "author": author,
                        "is_merge": is_merge,
                    },
                }
            )
        merged_shas = list(dict.fromkeys([*cur_shas, *prev_shas]))[:100]
        return {"seen_shas": merged_shas, "etag": new_etag}, events


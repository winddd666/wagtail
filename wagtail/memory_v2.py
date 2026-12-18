"""Memory Kernel v2 helpers: hybrid retrieval, confidence decay, Markdown sync, and cold archival.

Strictly pure Python 3.11+ standard library (zero third-party dependencies):
1. Confidence decay & verification refresh for ``pull_only`` memories (``always`` rules never decay).
2. Hybrid retrieval combining SQLite FTS5 lexical hits with optional OpenAI-compatible embeddings
   or zero-dependency Unicode character n-gram + token TF cosine similarity via Reciprocal Rank Fusion.
3. Bi-directional Markdown sync (``markdown-view/memories.md`` -> ``wagtail_core.db``) guarded by
   optimistic version anchors and strict ``always``/``rule`` protection.
4. Cold episode archival (Issue #10): atomic ``.jsonl.gz`` bundles + optional ``rclone copy`` upload
   that clears hot SQLite ``dialogue_md`` while preserving L3 TOC ``title`` and ``summary_md``.
"""

from __future__ import annotations

from collections import Counter
from datetime import datetime, timedelta, timezone
import gzip
import hashlib
import json
import math
import os
import pathlib
import re
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from typing import Callable


DEFAULT_HALF_LIFE_DAYS = 45.0
MAX_HALF_LIFE_DAYS = 180.0
MIN_DECAYED_CONFIDENCE = 0.15
DEFAULT_STALE_CONFIDENCE_THRESHOLD = 0.35

_ASCII_TOKEN_RE = re.compile(r"[a-z0-9_./:-]{2,}")
_CJK_RUN_RE = re.compile(r"[\u4e00-\u9fff\u3400-\u4dbf]+")
_MEM_HEADING_RE = re.compile(r"^##\s+(.+?)\s+\(`(mem-[A-Za-z0-9_-]+)`\)\s*$")
_MEM_ANCHOR_RE = re.compile(r"<!--\s*wagtail-mem:(mem-[A-Za-z0-9_-]+)\s+v(\d+)\s*-->")


def parse_iso_ts(ts_str: str | None) -> float | None:
    """Parse an ISO-8601 UTC timestamp into epoch seconds, or return ``None``."""
    raw = (ts_str or "").strip()
    if not raw:
        return None
    try:
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        dt = datetime.fromisoformat(raw)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except ValueError:
        return None


def effective_confidence(
    base_confidence: float,
    verified_at: str | None,
    *,
    verify_count: int = 1,
    kind: str = "fact",
    load_policy: str = "pull_only",
    now_ts: float | None = None,
    half_life_days: float = DEFAULT_HALF_LIFE_DAYS,
) -> float:
    """Compute time-decayed effective confidence for a memory item.

    ``always`` policies and ``rule`` items never decay. ``pull_only`` items decay
    exponentially from ``verified_at``; each additional verification extends the
    half-life by 15 days (capped at ``MAX_HALF_LIFE_DAYS``).
    """
    base = max(0.0, min(1.0, float(base_confidence)))
    if load_policy == "always" or kind == "rule":
        return round(base, 4)

    ts = parse_iso_ts(verified_at)
    if ts is None:
        return round(base, 4)

    now = float(now_ts) if now_ts is not None else time.time()
    age_days = max(0.0, (now - ts) / 86400.0)
    if age_days <= 0.0:
        return round(base, 4)

    vcount = max(1, int(verify_count or 1))
    eff_half_life = min(MAX_HALF_LIFE_DAYS, max(1.0, float(half_life_days)) + (vcount - 1) * 15.0)
    decayed = base * (0.5 ** (age_days / eff_half_life))
    floor = min(base, MIN_DECAYED_CONFIDENCE)
    return round(max(floor, decayed), 4)


# ----------------------------------------------------------------------
# Hybrid Retrieval (Embeddings + Zero-Dependency N-Gram Fallback + RRF)
# ----------------------------------------------------------------------


def _extract_features(text: str) -> Counter[str]:
    """Extract lowercase ASCII tokens + CJK character bigrams/trigrams for TF cosine."""
    low = (text or "").lower()
    feats: Counter[str] = Counter()
    for tok in _ASCII_TOKEN_RE.findall(low):
        feats[f"w:{tok}"] += 1
        if len(tok) >= 4:
            for i in range(len(tok) - 2):
                feats[f"g:{tok[i : i + 3]}"] += 0.35
    for run in _CJK_RUN_RE.findall(low):
        if len(run) == 1:
            feats[f"c1:{run}"] += 1.0
        else:
            for i in range(len(run) - 1):
                feats[f"c2:{run[i : i + 2]}"] += 1.0
            for i in range(len(run) - 2):
                feats[f"c3:{run[i : i + 3]}"] += 0.6
    return feats


def ngram_similarity(query: str, text: str) -> float:
    """Zero-dependency cosine similarity over ASCII tokens + CJK/ASCII n-grams."""
    qf = _extract_features(query)
    if not qf:
        return 0.0
    tf = _extract_features(text)
    if not tf:
        return 0.0
    dot = sum(w * tf[k] for k, w in qf.items() if k in tf)
    if dot <= 0.0:
        return 0.0
    qn = math.sqrt(sum(w * w for w in qf.values()))
    tn = math.sqrt(sum(w * w for w in tf.values()))
    if qn <= 0.0 or tn <= 0.0:
        return 0.0
    return float(dot / (qn * tn))


def cosine_similarity(vec_a: list[float], vec_b: list[float]) -> float:
    """Standard cosine similarity between two dense float vectors."""
    if not vec_a or not vec_b or len(vec_a) != len(vec_b):
        return 0.0
    dot = 0.0
    na = 0.0
    nb = 0.0
    for a, b in zip(vec_a, vec_b):
        fa = float(a)
        fb = float(b)
        dot += fa * fb
        na += fa * fa
        nb += fb * fb
    if na <= 0.0 or nb <= 0.0:
        return 0.0
    return float(dot / (math.sqrt(na) * math.sqrt(nb)))


def request_openai_embedding(
    text: str,
    *,
    base_url: str | None = None,
    model: str | None = None,
    api_key: str | None = None,
    timeout_s: float = 10.0,
) -> list[float] | None:
    """Best-effort OpenAI-compatible ``/v1/embeddings`` call using stdlib ``urllib``."""
    eff_url = (base_url or os.environ.get("WAGTAIL_EMBEDDING_URL") or "").strip().rstrip("/")
    eff_model = (model or os.environ.get("WAGTAIL_EMBEDDING_MODEL") or "").strip()
    if not eff_url or not eff_model:
        return None
    if not eff_url.endswith("/embeddings"):
        eff_url = f"{eff_url}/v1/embeddings" if not eff_url.endswith("/v1") else f"{eff_url}/embeddings"
    eff_key = (api_key or os.environ.get("WAGTAIL_EMBEDDING_API_KEY") or "local").strip()

    payload = json.dumps({"model": eff_model, "input": (text or "")[:4000]}).encode("utf-8")
    req = urllib.request.Request(
        eff_url,
        data=payload,
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {eff_key}",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=float(timeout_s)) as resp:
            body = json.loads(resp.read().decode("utf-8"))
        data = body.get("data") or []
        if isinstance(data, list) and data and isinstance(data[0], dict):
            vec = data[0].get("embedding")
            if isinstance(vec, list) and vec and all(isinstance(x, (int, float)) for x in vec):
                return [float(x) for x in vec]
    except (urllib.error.URLError, TimeoutError, OSError, ValueError, json.JSONDecodeError):
        return None
    return None


def hybrid_rank_memories(
    query: str,
    fts_items: list[dict],
    candidate_items: list[dict],
    *,
    embeddings_by_id: dict[str, list[float]] | None = None,
    query_embedding: list[float] | None = None,
    now_ts: float | None = None,
    limit: int = 10,
    min_semantic_sim: float = 0.08,
    rrf_k: float = 60.0,
) -> list[dict]:
    """Fuse FTS5 lexical hits with embedding/n-gram semantic scores and confidence decay."""
    by_id: dict[str, dict] = {}
    fts_rank: dict[str, int] = {}
    for idx, item in enumerate(fts_items, start=1):
        mid = item["id"]
        by_id[mid] = item
        fts_rank[mid] = idx
    for item in candidate_items:
        by_id.setdefault(item["id"], item)

    if not by_id:
        return []

    emb_map = embeddings_by_id or {}
    sem_scores: list[tuple[str, float]] = []
    for mid, item in by_id.items():
        sim = 0.0
        if query_embedding and mid in emb_map:
            sim = max(0.0, cosine_similarity(query_embedding, emb_map[mid]))
        else:
            doc = f"{item.get('title') or ''} {item.get('content') or ''} {' '.join(item.get('tags') or [])}"
            sim = ngram_similarity(query, doc)
        if sim >= min_semantic_sim or mid in fts_rank:
            sem_scores.append((mid, sim))

    sem_scores.sort(key=lambda kv: kv[1], reverse=True)
    sem_rank: dict[str, int] = {
        mid: idx for idx, (mid, sim) in enumerate(sem_scores, start=1) if sim >= min_semantic_sim
    }

    fused: list[tuple[float, str, dict]] = []
    for mid, item in by_id.items():
        if mid not in fts_rank and mid not in sem_rank:
            continue
        score = 0.0
        if mid in fts_rank:
            score += 1.0 / (rrf_k + fts_rank[mid])
        if mid in sem_rank:
            score += 1.0 / (rrf_k + sem_rank[mid])
        eff_conf = effective_confidence(
            float(item.get("confidence", 0.9)),
            item.get("verified_at") or item.get("updated_at"),
            verify_count=int(item.get("verify_count") or 1),
            kind=str(item.get("kind") or "fact"),
            load_policy=str(item.get("load_policy") or "pull_only"),
            now_ts=now_ts,
        )
        # Weight final score gently by effective confidence (0.65..1.0 multiplier)
        weighted = score * (0.65 + 0.35 * eff_conf)
        enriched = dict(item)
        enriched["effective_confidence"] = eff_conf
        enriched["retrieval_score"] = round(weighted, 6)
        fused.append((weighted, str(item.get("updated_at") or ""), enriched))

    fused.sort(key=lambda tup: (tup[0], tup[1]), reverse=True)
    return [tup[2] for tup in fused[: max(1, int(limit))]]


# ----------------------------------------------------------------------
# Bi-Directional Markdown Sync
# ----------------------------------------------------------------------


def format_memory_anchor(memory_id: str, version: int) -> str:
    return f"<!-- wagtail-mem:{memory_id} v{int(version)} -->"


def parse_memories_markdown(markdown_text: str) -> list[dict]:
    """Parse anchored memory entries from ``markdown-view/memories.md``."""
    entries: list[dict] = []
    lines = (markdown_text or "").splitlines()
    i = 0
    while i < len(lines):
        m_head = _MEM_HEADING_RE.match(lines[i].strip())
        if not m_head:
            i += 1
            continue
        title = m_head.group(1).strip()
        mem_id = m_head.group(2).strip()
        i += 1
        anchor_version: int | None = None
        body_lines: list[str] = []
        in_meta = True
        while i < len(lines) and not _MEM_HEADING_RE.match(lines[i].strip()):
            raw_line = lines[i]
            stripped = raw_line.strip()
            m_anc = _MEM_ANCHOR_RE.search(stripped)
            if m_anc and m_anc.group(1) == mem_id:
                anchor_version = int(m_anc.group(2))
                i += 1
                continue
            if in_meta:
                if not stripped:
                    i += 1
                    continue
                if stripped.startswith("- Kind:") or stripped.startswith("- Tags:") or stripped.startswith("- Confidence:"):
                    i += 1
                    continue
                in_meta = False
            body_lines.append(raw_line)
            i += 1

        content = "\n".join(body_lines).strip()
        if anchor_version is not None:
            entries.append(
                {
                    "id": mem_id,
                    "version": anchor_version,
                    "title": title,
                    "content": content,
                }
            )
    return entries


def sync_markdown_back(
    store,
    markdown_dir: str | pathlib.Path,
    *,
    actor: str = "markdown_sync",
    dry_run: bool = False,
) -> dict:
    """Sync human-reviewed edits from ``markdown-view/memories.md`` back into SQLite.

    Safety guarantees:
    - Only updates items with matching ``<!-- wagtail-mem:<id> v<N> -->`` anchors.
    - Never modifies ``always`` policies or ``rule`` items.
    - Optimistic version lock: if DB ``version != anchor_version``, reports a conflict and skips.
    """
    md_path = pathlib.Path(markdown_dir)
    if md_path.is_dir():
        md_path = md_path / "memories.md"
    if not md_path.is_file():
        return {
            "ok": True,
            "path": str(md_path),
            "updated": [],
            "unchanged": 0,
            "conflicts": [],
            "skipped_protected": [],
            "missing": [],
        }

    parsed = parse_memories_markdown(md_path.read_text(encoding="utf-8"))
    updated: list[str] = []
    conflicts: list[dict] = []
    skipped_protected: list[str] = []
    missing: list[str] = []
    unchanged = 0

    for entry in parsed:
        mid = entry["id"]
        cur = store.get_memory(mid)
        if cur is None:
            missing.append(mid)
            continue
        if cur["load_policy"] == "always" or cur["kind"] == "rule":
            if cur["title"].strip() != entry["title"] or cur["content"].strip() != entry["content"]:
                skipped_protected.append(mid)
            else:
                unchanged += 1
            continue
        if cur["title"].strip() == entry["title"] and cur["content"].strip() == entry["content"]:
            unchanged += 1
            continue
        if int(cur["version"]) != int(entry["version"]):
            conflicts.append(
                {
                    "id": mid,
                    "markdown_version": entry["version"],
                    "db_version": cur["version"],
                }
            )
            continue
        if not entry["title"] or not entry["content"]:
            conflicts.append({"id": mid, "reason": "empty_title_or_content"})
            continue
        if not dry_run:
            store.update_memory_content(
                mid,
                title=entry["title"],
                content=entry["content"],
                expected_version=entry["version"],
                actor=actor,
            )
        updated.append(mid)

    return {
        "ok": True,
        "dry_run": bool(dry_run),
        "path": str(md_path),
        "updated": updated,
        "unchanged": unchanged,
        "conflicts": conflicts,
        "skipped_protected": skipped_protected,
        "missing": missing,
    }


# ----------------------------------------------------------------------
# Cold Episode Archival (Issue #10: .jsonl.gz + optional rclone copy)
# ----------------------------------------------------------------------


def archive_cold_episodes(
    store,
    *,
    older_than_days: int = 30,
    include_paused: bool = False,
    archive_dir: str | pathlib.Path | None = None,
    rclone_remote: str | None = None,
    rclone_bin: str = "rclone",
    run_cmd: Callable[[list[str]], subprocess.CompletedProcess] | None = None,
    dry_run: bool = False,
    actor: str = "cold_archive",
    now_ts: float | None = None,
) -> dict:
    """Archive aged episode transcripts to ``.jsonl.gz`` (and optional ``rclone copy``).

    Preserves hot SQLite L3 TOC (``title`` + ``summary_md``) while clearing ``dialogue_md``
    and storing ``archive_uri`` once the archive file is safely persisted.
    Bundles list the exported snapshots; only unchanged, still-eligible rows
    are finalized. Deferred rows retain their current SQLite state.
    """
    now_epoch = float(now_ts) if now_ts is not None else time.time()
    cutoff_iso = (
        datetime.fromtimestamp(now_epoch, tz=timezone.utc) - timedelta(days=max(1, int(older_than_days)))
    ).strftime("%Y-%m-%dT%H:%M:%SZ")

    allowed_statuses = ("closed", "archived", "paused") if include_paused else ("closed", "archived")
    candidates = store.list_cold_archivable_episodes(
        older_than_iso=cutoff_iso,
        session_statuses=allowed_statuses,
        limit=500,
    )
    if not candidates:
        return {
            "ok": True,
            "dry_run": bool(dry_run),
            "cutoff_iso": cutoff_iso,
            "archived_episodes": 0,
            "deferred_episode_ids": [],
            "bundles": [],
            "rclone_remote": rclone_remote or "",
        }

    base_dir = (
        pathlib.Path(archive_dir)
        if archive_dir
        else ((store.state_dir / "cold-archive") if store.state_dir else pathlib.Path("/tmp/wagtail-cold-archive"))
    )
    if not dry_run:
        base_dir.mkdir(parents=True, exist_ok=True)

    # Group episodes by (project_slug, session_id)
    grouped: dict[tuple[str, str], list[dict]] = {}
    for ep in candidates:
        proj = (ep.get("project_slug") or "_unscoped").strip() or "_unscoped"
        sid = ep["session_id"]
        grouped.setdefault((proj, sid), []).append(ep)

    runner = run_cmd or (lambda cmd: subprocess.run(cmd, check=True, capture_output=True, text=True, timeout=120))
    bundles: list[dict] = []
    archived_count = 0
    deferred_episode_ids: list[str] = []

    resolved_base = base_dir.resolve()
    for (proj, sid), eps in sorted(grouped.items()):
        safe_proj = re.sub(r"[^A-Za-z0-9_-]+", "_", proj).strip("._-") or "_unscoped"
        safe_sid = re.sub(r"[^A-Za-z0-9_-]+", "_", sid).strip("._-") or "session"
        # A timestamp and sanitized names do not identify a batch. Retried
        # identical batches reuse a path; different contents never share it.
        eps.sort(key=lambda ep: (ep["created_at"], ep["episode_id"]))

        def archive_lines():
            for ep in eps:
                yield (json.dumps(ep, ensure_ascii=False, sort_keys=True) + "\n").encode("utf-8")

        digest = hashlib.sha256()
        for line in archive_lines():
            digest.update(line)
        rel_dir = pathlib.Path(safe_proj)
        fname = f"{safe_sid[:120]}-{digest.hexdigest()}.jsonl.gz"
        local_path = (base_dir / rel_dir / fname).resolve()
        if not local_path.is_relative_to(resolved_base):
            raise ValueError(f"archive path escapes archive_dir: {local_path}")

        if rclone_remote:
            clean_remote = rclone_remote.rstrip("/")
            target_remote_dir = f"{clean_remote}/{safe_proj}"
            archive_uri = f"{target_remote_dir}/{fname}"
        else:
            target_remote_dir = ""
            archive_uri = f"file://{local_path.resolve()}"

        if len(archive_uri) > 500:
            raise ValueError("cold archive URI exceeds the episode store's 500-character limit")

        if not dry_run:
            local_path.parent.mkdir(parents=True, exist_ok=True)
            temp_path = None
            try:
                with tempfile.NamedTemporaryFile(
                    dir=local_path.parent, prefix=".cold-archive-", delete=False,
                ) as stage:
                    temp_path = pathlib.Path(stage.name)
                    with gzip.GzipFile(filename="", mode="wb", fileobj=stage, mtime=0) as gz:
                        gz.writelines(archive_lines())
                    stage.flush()
                    os.fsync(stage.fileno())
                os.replace(temp_path, local_path)
            finally:
                if temp_path is not None:
                    temp_path.unlink(missing_ok=True)

            if rclone_remote:
                # Strictly `rclone copy` (never sync/delete remote files)
                result = runner([rclone_bin, "copy", str(local_path), target_remote_dir])
                if result is not None:
                    result.check_returncode()

            for ep in eps:
                archived = store.mark_episode_archived(
                    ep["episode_id"],
                    archive_uri,
                    clear_dialogue=True,
                    actor=actor,
                    expected_snapshot=ep,
                    session_statuses=allowed_statuses,
                )
                if archived is None:
                    deferred_episode_ids.append(ep["episode_id"])
                else:
                    archived_count += 1
        else:
            archived_count += len(eps)

        bundles.append(
            {
                "project_slug": proj,
                "session_id": sid,
                "episode_ids": [ep["episode_id"] for ep in eps],
                "local_path": str(local_path),
                "archive_uri": archive_uri,
                "count": len(eps),
            }
        )

    return {
        "ok": True,
        "dry_run": bool(dry_run),
        "cutoff_iso": cutoff_iso,
        "archived_episodes": archived_count,
        "deferred_episode_ids": deferred_episode_ids,
        "bundles": bundles,
        "rclone_remote": rclone_remote or "",
    }

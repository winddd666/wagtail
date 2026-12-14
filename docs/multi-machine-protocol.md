# Multi-Machine Worker Protocol & Security Specification (v1)

> Applies to `nano-agent` (`feat/multi-machine-worker` branch).
> Design principle: **Reuse standard HTTPS/TLS 1.3 transport; keep application-layer JSON state machines tiny, bounded, and locally enforced on both sides.**

---

## 1. Architecture & Worker Tiers

All workers connect **outbound** to the Control Plane over HTTP/1.1 Keep-Alive (HTTPS in non-loopback deployments). No worker ever requires an inbound listening port, root privileges, `/dev/net/tun`, or external `curl` subshelling.

| Tier | Implementation | Target Idle RSS | Capabilities |
|---|---|---|---|
| **Tier-0** | Static Rust micro-worker (`edge_worker`, `ureq` + `rustls`) | **2–5 MiB** | Outbound Keep-Alive poll, `/proc` host & self RSS metrics, bounded `RingBuffer` logs, strict `observe_only` / `named_tasks` execution, graceful signal cancel |
| **Tier-1** | Stdlib Python worker (`wagtail/worker_py.py`) | ~12–20 MiB | All Tier-0 capabilities + `nano-agent` `JobManager` (`SIGUSR2` live Python leaf call-stack & CPU activity sampling, `SIGINT` graceful unwind) + scoped `read_file` |
| **Tier-2** | Tier-1 Python worker (`--tier tier2`) | ~12–20 MiB | Tier-1 + on-demand `nvidia-smi` GPU utilization / VRAM / temperature telemetry |

---

## 2. Transport & Credential Security

1. **No custom cryptography**: All non-loopback traffic MUST use `https://` (TLS 1.3 via `rustls` or Python `ssl.create_default_context()` with strict certificate verification).
2. **Loopback dev rule**: Plain `http://` is permitted **only** for loopback targets (`127.0.0.1`, `localhost`, `::1`). Non-loopback `http://` is rejected by both Python and Rust workers.
3. **Default bind**: Control Plane binds `127.0.0.1` by default. Public/NAT exposure must sit behind a TLS-terminating reverse proxy (Caddy/Nginx/Cloudflare Tunnel) or private overlay.
4. **Per-worker 256-bit Bearer tokens**:
   - Control Plane stores only `SHA-256(token)` hex digests and checks `Authorization: Bearer <token>` with constant-time `hmac.compare_digest`.
   - Workers read tokens strictly from a `0600` file (`--token-file`), never from CLI arguments (avoiding `/proc/<pid>/cmdline` leaks) and never from URL query strings.
   - Any worker token can be revoked independently (`revoke_worker`), immediately returning `401`.
5. **Secret-free audit & logs**: `audit.jsonl` records operator/worker actions, task IDs, status, and byte counts — never tokens, `Authorization` headers, file contents, or log chunks.

---

## 3. Dual-Sided Defense & Human Approval

Prompt injection or a compromised operator session cannot bypass worker hardware boundaries:

1. **Control Plane Approval Gate**:
   - Mutating task types (`job_start`, `job_cancel`) default to `require_approval=true`, returning `202 Accepted` with an `approval_id` (120s TTL, single-use consumption).
   - Second approval attempt returns `409 Conflict`; expired approval returns `410 Gone`.
2. **Worker Local Policy Hard Wall** (configured locally on each worker machine, immutable from remote requests):
   - `observe_only`: Physically rejects `job_start` and `job_cancel` (`policy_denied`). Allows `host_metrics`, `job_status`, `job_logs`, `job_inspect`, and optional scoped `read_file`.
   - `named_tasks`: Executes **only** pre-registered `task_name -> argv[]` entries from local worker config (direct `exec`, zero shell interpolation). Rejects raw `argv`.
   - `sandbox_exec` (Tier-1/2 only): Executes `named_tasks` or bounded `argv` list inside workspace boundaries.
3. **Path Traversal Guard**: `read_file` rejects absolute paths, `..`, symlinks, `.env` / `.ssh` / credential patterns, and files exceeding read caps.

---

## 4. Bounded Memory Contract (`RingBuffer`)

To prevent log-flooding tasks from OOM-killing small edge devices:

- HTTP request bodies are capped at **`MAX_BODY_BYTES = 1 MiB`** (returns `413` before reading oversized bodies).
- Each active or finished job retains at most **`256 KiB` (`262,144` bytes)** of output in an in-memory `RingBuffer`.
- Output reads (`job_logs`) accept a monotonic byte `offset` and `max_bytes <= 65536`, returning:
  ```json
  {
    "chunk": "...",
    "offset": 1200,
    "next_offset": 5296,
    "dropped_bytes": 0,
    "total_bytes": 5296,
    "status": "running"
  }
  ```
- Use the returned `next_offset` as the next byte cursor, not the character length of `chunk`. A page leaves an incomplete UTF-8 character for the next read; if the running job has not yet written its remaining bytes, `next_offset` can temporarily stop before `total_bytes`. Use a budget of at least four bytes to fit every UTF-8 character. Smaller budgets still make progress, with replacement characters if a complete character cannot fit.
- If producer output outpaces consumer polling and overwrites old ring bytes (`requested_offset < base_offset`), `dropped_bytes > 0` explicitly informs the Control Plane of the gap without unbounded RAM growth.

---

## 5. HTTP Endpoints (`v1`)

### Worker Endpoints (Worker Bearer Token)
- `POST /api/v1/worker/register`: Announce `tier`, `policy_mode`, `capabilities`, `named_tasks`, initial `metrics`.
- `POST /api/v1/worker/poll`: Long-poll up to `min(timeout_s, 30)` seconds; reports current `metrics` + `active_jobs`, wakes immediately when Control Plane enqueues tasks.
- `POST /api/v1/worker/result`: Submit `{"task_id", "ok", "data", "error"}` for a dispatched task.

### Operator Endpoints (Admin Bearer Token)
- `GET /api/v1/workers`: List registered workers, online status, `tier`, `policy_mode`, `rss_kb`, host metrics, and active jobs.
- `POST /api/v1/workers/<worker_id>/tasks`: Dispatch a read-only task or request approval for a mutating task (`?wait_s` / JSON `wait_s` optional bounded wait).
- `POST /api/v1/approvals/<approval_id>/approve`: Consume pending approval once and dispatch task.
- `POST /api/v1/approvals/<approval_id>/reject`: Reject and consume pending approval.
- `GET /api/v1/tasks/<task_id>`: Query task status/result (`?wait_s` optional bounded wait).
- `GET /api/v1/events`: Server-Sent Events (`text/event-stream`) live stream of worker online/heartbeat/task/approval events.
- `GET /`: Minimal single-page Live Console.

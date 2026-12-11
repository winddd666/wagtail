"""Real RSS & latency benchmark: Tier-0 Rust micro-worker vs Tier-1 Python worker."""
from __future__ import annotations

import json
import pathlib
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from wagtail.control_plane import ControlPlaneServer, ControlPlaneState
from wagtail.protocol import write_token_file

RUST_BIN = ROOT / "edge_worker" / "target" / "release" / "wagtail-edge-worker"


def _req(method: str, url: str, token: str, payload: dict | None = None) -> dict:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Authorization": f"Bearer {token}"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    with urllib.request.urlopen(req, timeout=20) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _proc_rss_kb(pid: int) -> int | None:
    try:
        for line in pathlib.Path(f"/proc/{pid}/status").read_text(encoding="utf-8").splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1])
    except OSError:
        pass
    return None


def _wait_online(base_url: str, admin_tok: str, wid: str) -> None:
    for _ in range(100):
        data = _req("GET", f"{base_url}/api/v1/workers", admin_tok)
        if any(w["worker_id"] == wid and w["online"] for w in data["workers"]):
            return
        time.sleep(0.05)
    raise TimeoutError(f"worker {wid} did not register in time")


def _run_task(base_url: str, admin_tok: str, wid: str, ttype: str, params: dict | None = None) -> dict:
    return _req(
        "POST",
        f"{base_url}/api/v1/workers/{wid}/tasks",
        admin_tok,
        {"type": ttype, "params": params or {}, "approved": True, "wait_s": 15.0},
    )


def main() -> int:
    if not RUST_BIN.is_file():
        print(f"Missing Rust binary: {RUST_BIN}", file=sys.stderr)
        return 1

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = pathlib.Path(tmp)
        state = ControlPlaneState(state_dir=tmp_path / "cp_state")
        srv = ControlPlaneServer("127.0.0.1", 0, state=state).start()

        tok_rs = write_token_file(tmp_path / "rs.token", state.enroll_worker("bench-rs"))
        tok_py = write_token_file(tmp_path / "py.token", state.enroll_worker("bench-py"))

        flood_cmd = [
            sys.executable,
            "-c",
            "chunk = 'X' * 65536\nfor _ in range(32):\n    print(chunk, flush=True)\n",
        ]
        cfg_rs = tmp_path / "rs.json"
        cfg_rs.write_text(
            json.dumps({
                "policy_mode": "named_tasks",
                "ring_bytes": 262144,
                "poll_timeout_s": 5,
                "allow_insecure_loopback": True,
                "named_tasks": {"flood2m": flood_cmd},
            })
        )
        cfg_py = tmp_path / "py.json"
        cfg_py.write_text(
            json.dumps({
                "policy_mode": "named_tasks",
                "ring_bytes": 262144,
                "poll_timeout_s": 5,
                "workspace_dir": str(tmp_path),
                "named_tasks": {"flood2m": flood_cmd},
            })
        )

        p_rs = subprocess.Popen(
            [str(RUST_BIN), "--server", srv.base_url, "--worker-id", "bench-rs",
             "--token-file", str(tok_rs), "--config", str(cfg_rs)],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        p_py = subprocess.Popen(
            [sys.executable, "-m", "wagtail.worker_py", "--server", srv.base_url, "--worker-id", "bench-py",
             "--token-file", str(tok_py), "--config", str(cfg_py), "--allow-insecure-loopback"],
            cwd=str(ROOT), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        try:
            _wait_online(srv.base_url, state.admin_token, "bench-rs")
            _wait_online(srv.base_url, state.admin_token, "bench-py")
            time.sleep(0.3)

            results = {}
            for wid, proc in (("bench-rs", p_rs), ("bench-py", p_py)):
                idle_rss = _proc_rss_kb(proc.pid)
                latencies = []
                for _ in range(10):
                    t0 = time.perf_counter()
                    _run_task(srv.base_url, state.admin_token, wid, "host_metrics")
                    latencies.append((time.perf_counter() - t0) * 1000.0)

                started = _run_task(srv.base_url, state.admin_token, wid, "job_start", {"task_name": "flood2m"})
                jid = started["result"]["job_id"]
                peak_rss = idle_rss or 0
                for _ in range(60):
                    r = _proc_rss_kb(proc.pid)
                    if r and r > peak_rss:
                        peak_rss = r
                    st = _run_task(srv.base_url, state.admin_token, wid, "job_status", {"job_id": jid})
                    if st["result"]["status"] != "running":
                        break
                    time.sleep(0.05)
                post_rss = _proc_rss_kb(proc.pid)
                logs = _run_task(srv.base_url, state.admin_token, wid, "job_logs", {"job_id": jid, "offset": 0, "max_bytes": 1024})
                results[wid] = {
                    "idle_kb": idle_rss,
                    "peak_kb": peak_rss,
                    "post_kb": post_rss,
                    "median_ms": round(statistics.median(latencies), 2),
                    "total_bytes": logs["result"]["total_bytes"],
                    "dropped_bytes": logs["result"]["dropped_bytes"],
                }

            bin_mb = RUST_BIN.stat().st_size / (1024 * 1024)
            print(f"Rust Tier-0 binary size: {bin_mb:.2f} MiB ({RUST_BIN})")
            print("| Worker | Idle RSS | Peak RSS (2 MiB flood) | Post RSS | Median RTT | Ring Dropped |")
            print("|---|---:|---:|---:|---:|---:|")
            for name, wid in (("Tier-0 Rust (`wagtail-edge-worker`)", "bench-rs"), ("Tier-1 Python (`worker_py`)", "bench-py")):
                r = results[wid]
                print(
                    f"| {name} | {r['idle_kb']/1024:.2f} MiB ({r['idle_kb']} KiB) | "
                    f"{r['peak_kb']/1024:.2f} MiB | {r['post_kb']/1024:.2f} MiB | "
                    f"{r['median_ms']:.2f} ms | {r['dropped_bytes']} / {r['total_bytes']} B |"
                )
        finally:
            for p in (p_rs, p_py):
                p.terminate()
                try:
                    p.wait(timeout=3.0)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait()
            srv.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

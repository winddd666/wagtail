"""Offline verification tests for scripts/migrate_to_wagtail.sh."""

from __future__ import annotations

import os
import pathlib
import sqlite3
import stat
import subprocess
import tempfile
import unittest

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
MIGRATE_SCRIPT = REPO_ROOT / "scripts" / "migrate_to_wagtail.sh"


class MigrationScriptTests(unittest.TestCase):
    def _run_migrate(self, env_overrides: dict[str, str], *args: str) -> subprocess.CompletedProcess:
        env = os.environ.copy()
        env["MIGRATE_SKIP_SYSTEMCTL"] = "1"
        env.update(env_overrides)
        return subprocess.run(
            ["bash", str(MIGRATE_SCRIPT), *args],
            env=env,
            capture_output=True,
            text=True,
            check=True,
        )

    def test_control_plane_forward_idempotent_and_rollback(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            old_opt = root / "opt" / "nano-jarvis"
            new_opt = root / "opt" / "wagtail"
            sysd = root / "etc" / "systemd" / "system"
            old_wk = root / "home" / ".config" / "jarvis-workers"
            new_wk = root / "home" / ".config" / "wagtail-workers"

            (old_opt / "state").mkdir(parents=True)
            (old_opt / "state" / "jarvis_core.db").write_bytes(b"sqlite-data")
            (old_opt / "state" / "jarvis_core.db-wal").write_bytes(b"wal-data")
            (old_opt / "state" / "llm.env").write_text(
                "JARVIS_LLM_MODEL=qwen\nJARVIS_SMART_LLM_MODEL=qwen-max\n",
                encoding="utf-8",
            )
            old_wk.mkdir(parents=True)
            (old_wk / "dot-mail.json").write_text("{}", encoding="utf-8")

            sysd.mkdir(parents=True)
            (sysd / "nano-jarvis-hub.service").write_text(
                "[Service]\nWorkingDirectory=/opt/nano-jarvis\n",
                encoding="utf-8",
            )
            (sysd / "nano-jarvis-mcp.service").write_text(
                "[Unit]\nAfter=nano-jarvis-hub.service\n[Service]\nEnvironment=JARVIS_MCP_PASSPHRASE=secret\n",
                encoding="utf-8",
            )
            (sysd / "wagtail-tg-bot.service").write_text(
                "[Service]\nWorkingDirectory=/opt/nano-jarvis\n",
                encoding="utf-8",
            )

            env = {
                "MIGRATE_OLD_OPT_DIR": str(old_opt),
                "MIGRATE_NEW_OPT_DIR": str(new_opt),
                "MIGRATE_SYSTEMD_DIR": str(sysd),
                "MIGRATE_OLD_WORKERS_DIR": str(old_wk),
                "MIGRATE_NEW_WORKERS_DIR": str(new_wk),
            }

            # Dry-run should not mutate anything
            self._run_migrate(env, "--role", "control-plane", "--dry-run")
            self.assertTrue(old_opt.exists())
            self.assertFalse(new_opt.exists())

            # Forward migration
            self._run_migrate(env, "--role", "control-plane")
            self.assertFalse(old_opt.exists())
            self.assertTrue((new_opt / "state" / "wagtail_core.db").is_file())
            self.assertTrue((new_opt / "state" / "wagtail_core.db-wal").is_file())
            self.assertEqual(
                (new_opt / "state" / "llm.env").read_text(encoding="utf-8"),
                "WAGTAIL_LLM_MODEL=qwen\nWAGTAIL_SMART_LLM_MODEL=qwen-max\n",
            )
            self.assertTrue((new_wk / "dot-mail.json").is_file())
            self.assertFalse((sysd / "nano-jarvis-hub.service").exists())
            self.assertIn("/opt/wagtail", (sysd / "wagtail-hub.service").read_text(encoding="utf-8"))
            self.assertIn("WAGTAIL_MCP_PASSPHRASE", (sysd / "wagtail-mcp.service").read_text(encoding="utf-8"))
            self.assertIn("After=wagtail-hub.service", (sysd / "wagtail-mcp.service").read_text(encoding="utf-8"))
            self.assertIn("/opt/wagtail", (sysd / "wagtail-tg-bot.service").read_text(encoding="utf-8"))

            # Idempotent second run
            self._run_migrate(env, "--role", "control-plane")
            self.assertTrue((new_opt / "state" / "wagtail_core.db").is_file())

            # Rollback restores original layout
            self._run_migrate(env, "--role", "control-plane", "--rollback")
            self.assertTrue((old_opt / "state" / "jarvis_core.db").is_file())
            self.assertTrue((old_opt / "state" / "jarvis_core.db-wal").is_file())
            self.assertIn("JARVIS_LLM_MODEL=qwen", (old_opt / "state" / "llm.env").read_text(encoding="utf-8"))
            self.assertTrue((old_wk / "dot-mail.json").is_file())
            self.assertTrue((sysd / "nano-jarvis-hub.service").is_file())
            self.assertFalse((sysd / "wagtail-hub.service").exists())
            self.assertIn("/opt/nano-jarvis", (sysd / "wagtail-tg-bot.service").read_text(encoding="utf-8"))

    def test_worker_rs_forward_and_rollback(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            sysd = root / "etc" / "systemd" / "system"
            bindir = root / "usr" / "local" / "bin"
            new_bin_src = root / "new-wagtail-edge-worker"
            sysd.mkdir(parents=True)
            bindir.mkdir(parents=True)

            (bindir / "nano-edge-worker").write_bytes(b"old-elf")
            new_bin_src.write_bytes(b"new-elf")
            (sysd / "nano-edge-worker.service").write_text(
                "[Service]\nExecStart=/usr/local/bin/nano-edge-worker --worker-id vps1\n",
                encoding="utf-8",
            )

            env = {
                "MIGRATE_SYSTEMD_DIR": str(sysd),
                "MIGRATE_BIN_DIR": str(bindir),
            }

            self._run_migrate(env, "--role", "worker-rs", "--rust-bin", str(new_bin_src))
            self.assertEqual((bindir / "wagtail-edge-worker").read_bytes(), b"new-elf")
            self.assertFalse((sysd / "nano-edge-worker.service").exists())
            self.assertIn(
                "/usr/local/bin/wagtail-edge-worker",
                (sysd / "wagtail-edge-worker.service").read_text(encoding="utf-8"),
            )

            # Rollback
            self._run_migrate(env, "--role", "worker-rs", "--rollback")
            self.assertEqual((bindir / "nano-edge-worker").read_bytes(), b"old-elf")
            self.assertFalse((bindir / "wagtail-edge-worker").exists())
            self.assertTrue((sysd / "nano-edge-worker.service").is_file())
            self.assertFalse((sysd / "wagtail-edge-worker.service").exists())

    def test_worker_py_forward_and_rollback(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            user_sysd = root / "home" / ".config" / "systemd" / "user"
            old_wk = root / "home" / ".config" / "jarvis-workers"
            new_wk = root / "home" / ".config" / "wagtail-workers"
            user_sysd.mkdir(parents=True)
            old_wk.mkdir(parents=True)
            (old_wk / "qbot-webhook.json").write_text("{}", encoding="utf-8")
            (user_sysd / "nano-jarvis-worker.service").write_text(
                "[Service]\nWorkingDirectory=/opt/nano-jarvis\n",
                encoding="utf-8",
            )
            env = {
                "MIGRATE_USER_SYSTEMD_DIR": str(user_sysd),
                "MIGRATE_OLD_WORKERS_DIR": str(old_wk),
                "MIGRATE_NEW_WORKERS_DIR": str(new_wk),
            }

            self._run_migrate(env, "--role", "worker-py")
            self.assertTrue((new_wk / "qbot-webhook.json").is_file())
            self.assertTrue((user_sysd / "wagtail-worker.service").is_file())
            self.assertIn("/opt/wagtail", (user_sysd / "wagtail-worker.service").read_text(encoding="utf-8"))

            self._run_migrate(env, "--role", "worker-py", "--rollback")
            self.assertTrue((old_wk / "qbot-webhook.json").is_file())
            self.assertTrue((user_sysd / "nano-jarvis-worker.service").is_file())
            self.assertFalse((user_sysd / "wagtail-worker.service").exists())

    def test_abort_on_failed_stop_and_stops_consolidate_service(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            old_opt = root / "opt" / "nano-jarvis"
            new_opt = root / "opt" / "wagtail"
            sysd = root / "etc" / "systemd" / "system"
            stub_bin = root / "stub-bin"
            log_file = root / "systemctl.log"
            (old_opt / "state").mkdir(parents=True)
            sysd.mkdir(parents=True)
            stub_bin.mkdir(parents=True)

            (sysd / "nano-jarvis-hub.service").write_text("[Service]\n", encoding="utf-8")
            (sysd / "jarvis-consolidate.timer").write_text("[Timer]\n", encoding="utf-8")
            (sysd / "jarvis-consolidate.service").write_text("[Service]\n", encoding="utf-8")

            # Stub systemctl that fails when stopping nano-jarvis-hub.service
            stub = stub_bin / "systemctl"
            stub.write_text(
                f"#!/usr/bin/env bash\n"
                f"echo \"$*\" >> \"{log_file}\"\n"
                f"if [[ \"$1\" == \"stop\" && \"$2\" == \"nano-jarvis-hub.service\" ]]; then exit 1; fi\n"
                f"if [[ \"$1\" == \"is-active\" ]]; then exit 3; fi\n"
                f"exit 0\n",
                encoding="utf-8",
            )
            stub.chmod(stub.stat().st_mode | stat.S_IXUSR)

            env = os.environ.copy()
            env["PATH"] = f"{stub_bin}:{env.get('PATH', '')}"
            env["MIGRATE_SKIP_SYSTEMCTL"] = "0"
            env["MIGRATE_OLD_OPT_DIR"] = str(old_opt)
            env["MIGRATE_NEW_OPT_DIR"] = str(new_opt)
            env["MIGRATE_SYSTEMD_DIR"] = str(sysd)

            res = subprocess.run(
                ["bash", str(MIGRATE_SCRIPT), "--role", "control-plane"],
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(res.returncode, 0)
            self.assertTrue(old_opt.exists())
            self.assertFalse(new_opt.exists())
            calls = log_file.read_text(encoding="utf-8").splitlines()
            self.assertIn("stop jarvis-consolidate.service", calls)

    def test_real_sqlite_wal_checkpoint_and_unmatched_wal_recovery(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            old_opt = root / "opt" / "nano-jarvis"
            new_opt = root / "opt" / "wagtail"
            sysd = root / "etc" / "systemd" / "system"
            (old_opt / "state").mkdir(parents=True)
            sysd.mkdir(parents=True)

            # Create a real SQLite DB in WAL mode with an uncheckpointed committed row
            db_path = old_opt / "state" / "jarvis_core.db"
            conn = sqlite3.connect(str(db_path))
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA wal_autocheckpoint=0")
            conn.execute("CREATE TABLE items (k TEXT PRIMARY KEY, v TEXT)")
            conn.execute("INSERT INTO items VALUES ('a', 'committed-in-wal')")
            conn.commit()
            conn.close()

            # Simulate an interrupted prior run where main DB was moved but jarvis_core.db-wal was stranded
            (new_opt / "state").mkdir(parents=True)
            (old_opt / "state" / "jarvis_core.db").rename(new_opt / "state" / "wagtail_core.db")
            if (old_opt / "state" / "jarvis_core.db-wal").exists():
                (old_opt / "state" / "jarvis_core.db-wal").rename(new_opt / "state" / "jarvis_core.db-wal")
            if (old_opt / "state" / "jarvis_core.db-shm").exists():
                (old_opt / "state" / "jarvis_core.db-shm").rename(new_opt / "state" / "jarvis_core.db-shm")

            env = {
                "MIGRATE_OLD_OPT_DIR": str(old_opt),
                "MIGRATE_NEW_OPT_DIR": str(new_opt),
                "MIGRATE_SYSTEMD_DIR": str(sysd),
            }
            self._run_migrate(env, "--role", "control-plane")

            check = sqlite3.connect(str(new_opt / "state" / "wagtail_core.db"))
            try:
                row = check.execute("SELECT v FROM items WHERE k='a'").fetchone()
            finally:
                check.close()
            self.assertEqual(row, ("committed-in-wal",))
            self.assertFalse((new_opt / "state" / "jarvis_core.db-wal").exists())

    def test_rollback_restores_matching_code_snapshot_and_db(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            old_opt = root / "opt" / "nano-jarvis"
            new_opt = root / "opt" / "wagtail"
            sysd = root / "etc" / "systemd" / "system"
            (old_opt / "state").mkdir(parents=True)
            (old_opt / "wagtail").mkdir(parents=True)
            sysd.mkdir(parents=True)

            (old_opt / "wagtail" / "core_state.py").write_text("# legacy v2.0.0 code\n", encoding="utf-8")
            (old_opt / "state" / "jarvis_core.db").write_bytes(b"legacy-db-bytes")

            env = {
                "MIGRATE_OLD_OPT_DIR": str(old_opt),
                "MIGRATE_NEW_OPT_DIR": str(new_opt),
                "MIGRATE_SYSTEMD_DIR": str(sysd),
            }
            self._run_migrate(env, "--role", "control-plane")
            # Simulate deploying new v3 code after forward migration
            (new_opt / "wagtail" / "core_state.py").write_text("# new v3.0 code\n", encoding="utf-8")

            # Rollback must restore BOTH jarvis_core.db AND legacy v2.0.0 code snapshot
            self._run_migrate(env, "--role", "control-plane", "--rollback")
            self.assertTrue((old_opt / "state" / "jarvis_core.db").is_file())
            self.assertEqual(
                (old_opt / "wagtail" / "core_state.py").read_text(encoding="utf-8"),
                "# legacy v2.0.0 code\n",
            )

    def test_incomplete_code_snapshot_recovered_on_retry_and_missing_snapshot_blocks_rollback(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            old_opt = root / "opt" / "nano-jarvis"
            new_opt = root / "opt" / "wagtail"
            sysd = root / "etc" / "systemd" / "system"
            (new_opt / "state").mkdir(parents=True)
            (new_opt / "wagtail").mkdir(parents=True)
            sysd.mkdir(parents=True)

            (new_opt / "wagtail" / "core_state.py").write_text("# legacy v2.0.0 code\n", encoding="utf-8")
            (new_opt / "state" / "jarvis_core.db").write_bytes(b"legacy-db")
            # Simulate an interrupted prior backup that left an empty backup dir without .complete
            (new_opt / ".pre-wagtail-code-backup").mkdir()

            env = {
                "MIGRATE_OLD_OPT_DIR": str(old_opt),
                "MIGRATE_NEW_OPT_DIR": str(new_opt),
                "MIGRATE_SYSTEMD_DIR": str(sysd),
            }
            # Forward retry must overwrite the incomplete snapshot and publish .complete
            self._run_migrate(env, "--role", "control-plane")
            self.assertTrue((new_opt / ".pre-wagtail-code-backup" / ".complete").is_file())

            # Removing .complete must make rollback refuse BEFORE touching wagtail_core.db
            (new_opt / ".pre-wagtail-code-backup" / ".complete").unlink()
            full_env = os.environ.copy()
            full_env["MIGRATE_SKIP_SYSTEMCTL"] = "1"
            full_env.update(env)
            res = subprocess.run(
                ["bash", str(MIGRATE_SCRIPT), "--role", "control-plane", "--rollback"],
                env=full_env,
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(res.returncode, 0)
            self.assertTrue((new_opt / "state" / "wagtail_core.db").is_file())
            self.assertFalse((new_opt / "state" / "jarvis_core.db").exists())


if __name__ == "__main__":
    unittest.main()

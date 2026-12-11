"""Offline verification tests for scripts/migrate_to_wagtail.sh."""

from __future__ import annotations

import os
import pathlib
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


if __name__ == "__main__":
    unittest.main()

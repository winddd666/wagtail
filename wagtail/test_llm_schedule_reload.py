"""Exercise scheduled routing in one long-lived Brain without model calls."""
from contextlib import ExitStack
from datetime import datetime, timezone
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from wagtail import brain as brain_module
from wagtail.brain.ops import BrainOpsMixin
from wagtail.llm import LLMProfile, resolve_scheduled_model


class RoutingHarness(BrainOpsMixin):
    """Only the routing state; no tool registry, DB, or services."""
    def __init__(self, resident, smart, chat_fn=None, smart_chat_fn=None):
        self.llm_profile, self.smart_llm_profile = resident, smart
        self.chat_fn, self.smart_chat_fn = chat_fn, smart_chat_fn
        self._static_resident_chat_fn = self._static_smart_chat_fn = None
        self._scheduled_client_cache = {}


class ScheduleReloadTests(unittest.TestCase):
    def setUp(self):
        self.stack = self.enterContext(ExitStack())
        tmp = self.stack.enter_context(tempfile.TemporaryDirectory())
        self.env_file = Path(tmp) / "llm.env"
        self.stack.enter_context(patch("wagtail.llm.DEFAULT_ENV_FILES", (self.env_file,)))
        self.env = self.stack.enter_context(patch.dict(os.environ, {}, clear=True))
        self.now = datetime(2026, 12, 19, 14, 30, tzinfo=timezone.utc)
        self.stack.enter_context(patch(
            "wagtail.brain.resolve_scheduled_model", side_effect=lambda role:
            resolve_scheduled_model(role, now=self.now)))
        self.stack.enter_context(patch(
            "wagtail.brain.resolve_llm_profile", return_value=None))
        self.complete = self.stack.enter_context(patch(
            "wagtail.llm.OpenAICompatClient.chat", autospec=True,
            side_effect=lambda client, messages, tools=None:
            {"role": "assistant", "content": client.profile.model}))
        self.resident = LLMProfile("https://models.example.invalid/v1", "static-resident")
        self.smart = LLMProfile("https://models.example.invalid/v1", "static-smart", role="smart")

    def timings(self):
        self.env["WAGTAIL_LLM_SCHEDULE"] = "qoder_offpeak"
        self.env["WAGTAIL_LLM_NIGHT_RESIDENT"] = "night-resident"
        self.env["WAGTAIL_LLM_NIGHT_SMART"] = "night-smart"
        self.env["WAGTAIL_LLM_OFFPEAK_RESIDENT"] = "day-resident"
        self.env["WAGTAIL_LLM_OFFPEAK_SMART"] = "day-smart"

    def model(self, brain, tier="resident"):
        return brain._call_model([{"role": "user", "content": "test"}], None,
                                 tier=tier)["content"]

    def test_resident_warms_static_then_uses_schedule_and_returns_to_static(self):
        with tempfile.TemporaryDirectory() as path:
            brain = brain_module.WagtailBrain(hub=None, state_dir=path, llm_profile=self.resident)
            self.addCleanup(brain.close)
            self.assertEqual(self.model(brain), "static-resident")
            self.env_file.write_text(
                "WAGTAIL_LLM_SCHEDULE=qoder_offpeak\n"
                "WAGTAIL_LLM_NIGHT_RESIDENT=night-resident\n"
                "WAGTAIL_LLM_OFFPEAK_RESIDENT=day-resident\n",
                encoding="utf-8",
            )
            self.assertEqual(self.model(brain), "night-resident")
            self.now = self.now.replace(hour=3)
            self.assertEqual(self.model(brain), "day-resident")
            self.env_file.unlink()
            self.assertEqual(self.model(brain), "static-resident")

    def test_smart_warms_static_then_tracks_disable_and_reenable(self):
        b = RoutingHarness(self.resident, self.smart)
        self.assertEqual(self.model(b, "smart"), "static-smart")
        self.timings()
        self.assertEqual(self.model(b, "smart"), "night-smart")
        self.env["WAGTAIL_LLM_SCHEDULE"] = "not-a-preset"
        self.assertEqual(self.model(b, "smart"), "static-smart")
        self.timings()
        self.assertEqual(self.model(b, "smart"), "night-smart")

    def test_smart_can_schedule_after_falling_back_to_resident(self):
        b = RoutingHarness(self.resident, None)
        self.assertEqual(self.model(b), "static-resident")
        self.assertEqual(self.model(b, "smart"), "static-resident")
        self.timings()
        self.assertEqual(self.model(b, "smart"), "night-smart")

    def test_injected_callbacks_are_not_replaced_by_schedule(self):
        b = RoutingHarness(self.resident, self.smart,
                           lambda *args, **kwargs: {"content": "injected-resident"},
                           lambda *args, **kwargs: {"content": "injected-smart"})
        self.timings()
        self.assertEqual(self.model(b), "injected-resident")
        self.assertEqual(self.model(b, "smart"), "injected-smart")
        self.complete.assert_not_called()

    def test_static_client_is_reused_after_schedule_ends(self):
        b = RoutingHarness(self.resident, self.smart)
        cached = b._resolve_chat_fn()
        self.timings()
        self.assertEqual(self.model(b), "night-resident")
        self.env["WAGTAIL_LLM_SCHEDULE_TZ"] = "Not/A-Timezone"
        self.assertIs(b._resolve_chat_fn(), cached)

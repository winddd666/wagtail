"""Wagtail orchestration brain package (split from monolithic brain.py)."""
from __future__ import annotations

from ..llm import resolve_llm_profile, resolve_scheduled_model
from .cli import main
from .engine import DEFAULT_SKILLS_DIR, WagtailBrain
from .guards import (
    _APPROVAL_PROMPT_DIRECT,
    _APPROVAL_PROMPT_STRICT,
    _BASE_SYSTEM_PROMPT,
    _CALENDAR_ROUTINE_RE,
    _CLAIM_MUTATION_RE,
    _DIRECT_WRITE_TOOLS,
    _ACTION_WRITE_TOOLS,
    _ROUTINE_MEMORY_TAGS,
    _calendar_receipt_matches,
    _claims_mutation,
    _has_successful_write_tool,
    _successful_write_records,
    _successful_write_tools,
    _text_overlaps_title,
    _write_receipt_matches_target,
)
from .tool_packs import (
    CORE_TOOL_NAMES,
    SKILL_TO_PACKS,
    TOOL_PACKS,
    filter_schemas_for_packs,
    route_initial_tool_packs,
)
from .types import BrainReply

__all__ = [
    "BrainReply",
    "CORE_TOOL_NAMES",
    "DEFAULT_SKILLS_DIR",
    "SKILL_TO_PACKS",
    "TOOL_PACKS",
    "WagtailBrain",
    "_ACTION_WRITE_TOOLS",
    "_APPROVAL_PROMPT_DIRECT",
    "_APPROVAL_PROMPT_STRICT",
    "_BASE_SYSTEM_PROMPT",
    "_CALENDAR_ROUTINE_RE",
    "_CLAIM_MUTATION_RE",
    "_DIRECT_WRITE_TOOLS",
    "_ROUTINE_MEMORY_TAGS",
    "_calendar_receipt_matches",
    "_claims_mutation",
    "_has_successful_write_tool",
    "_successful_write_records",
    "_successful_write_tools",
    "_text_overlaps_title",
    "_write_receipt_matches_target",
    "filter_schemas_for_packs",
    "main",
    "resolve_llm_profile",
    "resolve_scheduled_model",
    "route_initial_tool_packs",
]

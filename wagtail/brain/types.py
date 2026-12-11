"""Shared reply types for WagtailBrain."""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class BrainReply:
    session_id: str
    text: str
    pending_approval: dict | None
    tool_trace: list[dict]
    model_calls: int


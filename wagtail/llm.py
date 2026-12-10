"""Pure-stdlib OpenAI-compatible LLM client for Wagtail (resident + smart tiers).

Supports local Magpie loopback (default resident model ``qoder-team/qfmodel`` /
Qwen3.8-Flash), custom OpenAI-compatible endpoints via env vars or ``llm.env``,
and fallback to DeepSeek when configured — without touching original
``nano-agent/model.py``.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import json
import os
import pathlib
import sys
import urllib.error
import urllib.parse
import urllib.request
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from .core_state import resolve_deepseek_key


DEFAULT_MAGPIE_BASE_URL = "http://127.0.0.1:3425/v1"
DEFAULT_RESIDENT_MODEL = "qoder-team/qfmodel"
DEFAULT_SMART_MODEL = "qoder-team/qmodel_latest"

DEFAULT_SCHEDULE_TZ = "Asia/Shanghai"
QODER_OFFPEAK_PRESET = {
    # Night 22:00-08:00 CST (UTC 14:00-00:00, Qoder native off-peak discount)
    "night_resident": "qoder-team/qfmodel",
    "night_smart": "qoder-team/qmodel_latest",
    # Weekday DeepSeek peak 09:00-12:00 & 14:00-18:00 CST
    "peak_resident": "qoder-team/mmodel_latest",
    "peak_smart": "qoder-team/mmodel_latest",
    # Daytime DeepSeek off-peak (other 08:00-22:00 CST & weekends)
    "offpeak_resident": "qoder-team/dfmodel",
    "offpeak_smart": "qoder-team/mmodel_latest",
}


def resolve_scheduled_model(
    role: str = "resident",
    *,
    schedule_spec: str | None = None,
    now: datetime | None = None,
    tz_name: str | None = None,
    env: dict[str, str] | None = None,
) -> str | None:
    """Resolve time-of-day model routing when ``WAGTAIL_LLM_SCHEDULE`` is enabled.

    Returns ``None`` when no schedule is active so callers keep static model config.
    """
    if role not in ("resident", "smart"):
        raise ValueError(f"unknown LLM role: {role!r}")
    eff_env = env if env is not None else _merged_env()
    spec = (schedule_spec if schedule_spec is not None else eff_env.get("WAGTAIL_LLM_SCHEDULE", "")).strip()
    if not spec:
        return None

    cfg = dict(QODER_OFFPEAK_PRESET)
    if spec.startswith("{"):
        try:
            parsed = json.loads(spec)
            if isinstance(parsed, dict):
                for k, v in parsed.items():
                    if k in cfg and isinstance(v, str) and v.strip():
                        cfg[k] = v.strip()
        except json.JSONDecodeError:
            return None
    elif spec.lower() != "qoder_offpeak":
        return None

    for key, env_name in (
        ("night_resident", "WAGTAIL_LLM_NIGHT_RESIDENT"),
        ("night_smart", "WAGTAIL_LLM_NIGHT_SMART"),
        ("peak_resident", "WAGTAIL_LLM_PEAK_RESIDENT"),
        ("peak_smart", "WAGTAIL_LLM_PEAK_SMART"),
        ("offpeak_resident", "WAGTAIL_LLM_OFFPEAK_RESIDENT"),
        ("offpeak_smart", "WAGTAIL_LLM_OFFPEAK_SMART"),
    ):
        override = (eff_env.get(env_name) or "").strip()
        if override:
            cfg[key] = override

    tz_raw = (tz_name or eff_env.get("WAGTAIL_LLM_SCHEDULE_TZ") or DEFAULT_SCHEDULE_TZ).strip()
    try:
        tz = ZoneInfo(tz_raw)
    except (ZoneInfoNotFoundError, KeyError, ValueError):
        print(f"[wagtail.llm] invalid WAGTAIL_LLM_SCHEDULE_TZ={tz_raw!r}; falling back to static model", file=sys.stderr, flush=True)
        return None
    cur = now.astimezone(tz) if (now is not None and now.tzinfo is not None) else (
        now.replace(tzinfo=tz) if now is not None else datetime.now(tz)
    )
    hour = cur.hour
    is_weekday = cur.weekday() < 5

    if hour >= 22 or hour < 8:
        slot = "night"
    elif is_weekday and (9 <= hour < 12 or 14 <= hour < 18):
        slot = "peak"
    else:
        slot = "offpeak"
    return cfg.get(f"{slot}_{role}")

DEFAULT_ENV_FILES = (
    pathlib.Path.home() / ".config" / "wagtail" / "llm.env",
    pathlib.Path("/opt/wagtail/state/llm.env"),
    pathlib.Path("/opt/nano-jarvis/state/llm.env"),
)


def _is_loopback_url(url: str) -> bool:
    try:
        host = (urllib.parse.urlparse(url).hostname or "").lower()
    except ValueError:
        return False
    return host in ("127.0.0.1", "localhost", "::1")


def _parse_env_file(path: pathlib.Path) -> dict[str, str]:
    out: dict[str, str] = {}
    if not path.is_file():
        return out
    try:
        for raw in path.read_text(encoding="utf-8").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k = k.strip()
            v = v.strip().strip("'\"")
            if k:
                out[k] = v
    except OSError:
        return {}
    return out


def _merged_env(env_files: tuple[pathlib.Path, ...] | list[str | pathlib.Path] | None = None) -> dict[str, str]:
    merged: dict[str, str] = {}
    files = list(DEFAULT_ENV_FILES) if env_files is None else [pathlib.Path(p) for p in env_files]
    # Earlier files in list take precedence over later ones; process env takes highest precedence
    for fp in reversed(files):
        merged.update(_parse_env_file(fp))
    for k, v in os.environ.items():
        if k.startswith(("WAGTAIL_LLM_", "WAGTAIL_SMART_LLM_", "JARVIS_LLM_", "JARVIS_SMART_LLM_", "DEEPSEEK_")):
            merged[k] = v
    return merged


def probe_magpie_loopback(base_url: str = DEFAULT_MAGPIE_BASE_URL, timeout_s: float = 0.6) -> bool:
    """Return True if a local Magpie OpenAI gateway responds on ``/models``."""
    models_url = base_url.rstrip("/") + "/models"
    req = urllib.request.Request(models_url, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            return 200 <= getattr(resp, "status", 200) < 300
    except (urllib.error.URLError, TimeoutError, OSError):
        return False


@dataclass(frozen=True)
class LLMProfile:
    base_url: str
    model: str
    api_key: str = ""
    timeout_s: float = 90.0
    temperature: float | None = None
    role: str = "resident"

    @property
    def chat_completions_url(self) -> str:
        base = self.base_url.rstrip("/")
        if base.endswith("/chat/completions"):
            return base
        return base + "/chat/completions"

    def to_public_dict(self) -> dict:
        """Return safe metadata with credentials omitted."""
        return {
            "role": self.role,
            "base_url": self.base_url,
            "model": self.model,
            "timeout_s": self.timeout_s,
            "has_api_key": bool(self.api_key),
        }

    def __repr__(self) -> str:
        return (
            f"LLMProfile(role={self.role!r}, base_url={self.base_url!r}, "
            f"model={self.model!r}, has_api_key={bool(self.api_key)})"
        )


def resolve_llm_profile(
    role: str = "resident",
    *,
    env_files: list[str | pathlib.Path] | None = None,
    probe_local_magpie: bool = True,
) -> LLMProfile | None:
    """Resolve ``resident`` (default) or ``smart`` LLM profile from env, llm.env, Magpie loopback, or DeepSeek."""
    if role not in ("resident", "smart"):
        raise ValueError(f"unknown LLM role: {role!r}")

    env = _merged_env(env_files)
    def _env_first(*keys: str) -> str:
        for k in keys:
            val = (env.get(k) or "").strip()
            if val:
                return val
        return ""

    if role == "smart":
        base_url = _env_first("WAGTAIL_SMART_LLM_BASE_URL", "WAGTAIL_LLM_BASE_URL", "JARVIS_SMART_LLM_BASE_URL", "JARVIS_LLM_BASE_URL")
        model = _env_first("WAGTAIL_SMART_LLM_MODEL", "JARVIS_SMART_LLM_MODEL")
        api_key = _env_first("WAGTAIL_SMART_LLM_API_KEY", "WAGTAIL_LLM_API_KEY", "JARVIS_SMART_LLM_API_KEY", "JARVIS_LLM_API_KEY")
        timeout_raw = _env_first("WAGTAIL_SMART_LLM_TIMEOUT_S", "WAGTAIL_LLM_TIMEOUT_S", "JARVIS_SMART_LLM_TIMEOUT_S", "JARVIS_LLM_TIMEOUT_S")
        default_model = DEFAULT_SMART_MODEL
    else:
        base_url = _env_first("WAGTAIL_LLM_BASE_URL", "JARVIS_LLM_BASE_URL")
        model = _env_first("WAGTAIL_LLM_MODEL", "JARVIS_LLM_MODEL")
        api_key = _env_first("WAGTAIL_LLM_API_KEY", "JARVIS_LLM_API_KEY")
        timeout_raw = _env_first("WAGTAIL_LLM_TIMEOUT_S", "JARVIS_LLM_TIMEOUT_S")
        default_model = DEFAULT_RESIDENT_MODEL

    timeout_s = 90.0
    if timeout_raw:
        try:
            timeout_s = max(5.0, float(timeout_raw))
        except ValueError:
            pass

    if base_url or model:
        eff_base = base_url or DEFAULT_MAGPIE_BASE_URL
        eff_model = model or default_model
        eff_key = api_key or ("magpie-local" if _is_loopback_url(eff_base) else "")
        return LLMProfile(
            base_url=eff_base,
            model=eff_model,
            api_key=eff_key,
            timeout_s=timeout_s,
            role=role,
        )

    if probe_local_magpie and probe_magpie_loopback(DEFAULT_MAGPIE_BASE_URL):
        return LLMProfile(
            base_url=DEFAULT_MAGPIE_BASE_URL,
            model=default_model,
            api_key="magpie-local",
            timeout_s=timeout_s,
            role=role,
        )

    ds_key = resolve_deepseek_key()
    if ds_key:
        return LLMProfile(
            base_url="https://api.deepseek.com/v1",
            model="deepseek-flash" if role == "resident" else "deepseek-chat",
            api_key=ds_key,
            timeout_s=timeout_s,
            role=role,
        )
    return None


def _normalize_assistant_message(raw_msg: dict) -> dict:
    """Normalize an OpenAI chat completion message into the dict shape expected by WagtailBrain."""
    content = raw_msg.get("content")
    if content is None:
        content_str = ""
    elif isinstance(content, str):
        content_str = content
    else:
        content_str = json.dumps(content, ensure_ascii=False)

    out: dict = {"role": "assistant", "content": content_str}
    raw_calls = raw_msg.get("tool_calls") or []
    if isinstance(raw_calls, list) and raw_calls:
        normalized_calls = []
        for idx, tc in enumerate(raw_calls):
            if not isinstance(tc, dict):
                continue
            fn = tc.get("function") or {}
            if not isinstance(fn, dict):
                continue
            name = str(fn.get("name") or "").strip()
            args = fn.get("arguments")
            if args is None:
                args_str = "{}"
            elif isinstance(args, str):
                args_str = args
            else:
                args_str = json.dumps(args, ensure_ascii=False)
            normalized_calls.append(
                {
                    "id": str(tc.get("id") or f"call_{idx}"),
                    "type": "function",
                    "function": {"name": name, "arguments": args_str},
                }
            )
        if normalized_calls:
            out["tool_calls"] = normalized_calls
    return out


class OpenAICompatClient:
    """Minimal stdlib HTTP client for OpenAI-compatible ``/chat/completions`` endpoints."""

    def __init__(self, profile: LLMProfile):
        self.profile = profile

    def chat(
        self,
        messages: list[dict],
        tools: list[dict] | None = None,
        *,
        temperature: float | None = None,
    ) -> dict:
        payload: dict = {
            "model": self.profile.model,
            "messages": messages,
            "stream": False,
        }
        if tools:
            payload["tools"] = tools
        eff_temp = temperature if temperature is not None else self.profile.temperature
        if eff_temp is not None:
            payload["temperature"] = eff_temp

        headers = {"Content-Type": "application/json"}
        if self.profile.api_key:
            headers["Authorization"] = f"Bearer {self.profile.api_key}"

        req = urllib.request.Request(
            self.profile.chat_completions_url,
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers=headers,
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=self.profile.timeout_s) as resp:
                raw_body = resp.read().decode("utf-8")
        except urllib.error.HTTPError as exc:
            err_preview = ""
            try:
                err_preview = exc.read().decode("utf-8", errors="ignore")[:300]
            except OSError:
                pass
            raise RuntimeError(
                f"LLM HTTP {exc.code} from {self.profile.model} ({self.profile.base_url}): {err_preview}"
            ) from None
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise RuntimeError(
                f"LLM connection failed for {self.profile.model} ({self.profile.base_url}): {exc}"
            ) from None

        try:
            body = json.loads(raw_body)
        except json.JSONDecodeError as exc:
            raise RuntimeError(f"LLM returned non-JSON response: {exc}") from None

        choices = body.get("choices")
        if not isinstance(choices, list) or not choices:
            raise RuntimeError(f"LLM response missing choices: {str(body)[:240]}")
        msg = choices[0].get("message")
        if not isinstance(msg, dict):
            raise RuntimeError(f"LLM choice missing message object: {str(choices[0])[:240]}")
        return _normalize_assistant_message(msg)


def make_chat_fn(
    role: str = "resident",
    *,
    profile: LLMProfile | None = None,
    env_files: list[str | pathlib.Path] | None = None,
    probe_local_magpie: bool = True,
):
    """Build a ``chat(messages, tools=None) -> dict`` callable for WagtailBrain / consolidate."""
    eff = profile or resolve_llm_profile(
        role=role,
        env_files=env_files,
        probe_local_magpie=probe_local_magpie,
    )
    if eff is None:
        return None
    client = OpenAICompatClient(eff)
    return client.chat

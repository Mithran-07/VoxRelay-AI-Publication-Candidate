"""LangSmith tracing configuration & recursive privacy redaction controls (G63, CP10 prep).

External tracing stays strictly DISABLED by default unless:
  - LANGSMITH_TRACING=true
  - LANGSMITH_API_KEY is populated
  - LANGSMITH_PROJECT is set
  - privacy redaction self-check succeeds (fail-closed otherwise).

Zero fabricated trace URLs or cloud uploads during offline runs.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from voxrelay.audit import redact_payload, redact_text
from voxrelay.config import Settings

PrivacyFn = Callable[[dict[str, Any]], dict[str, Any]]

_SYNTHETIC_MARKER_KEY = "AIzaSySyntheticProbeKey00000000000000000"
_SYNTHETIC_MARKER_TOKEN = "synthetic_token_1234567890"
_SYNTHETIC_MARKER_PHONE = "+91 9000000001"
_SYNTHETIC_MARKER_EMAIL = "probe@example.invalid"

# Matches folded / split-line Authorization headers and sensitive key-value continuations.
_SPLIT_AUTH_SCHEME_RE = re.compile(
    r"((?<![A-Za-z0-9_.-])[A-Za-z0-9_.-]*?authorization\s*[:=][ \t]*(?:\r?\n[ \t]*)?(?:Bearer|Basic|Digest|Token))"
    r"[ \t]*\r?\n[ \t]*(?!\[REDACTED(?:_[A-Z0-9_]+)?\](?=$|\s))[^\r\n]+",
    re.IGNORECASE,
)
_SPLIT_AUTH_BARE_RE = re.compile(
    r"((?<![A-Za-z0-9_.-])[A-Za-z0-9_.-]*?authorization\s*[:=])"
    r"(?:[ \t]*\[REDACTED(?:_[A-Z0-9_]+)?\])?[ \t]*\r?\n[ \t]*(?!\[REDACTED(?:_[A-Z0-9_]+)?\](?=$|\s))[^\r\n]+",
    re.IGNORECASE,
)
_SPLIT_BARE_SCHEME_RE = re.compile(
    r"(\b(?:Bearer|Basic|Digest|Token))[ \t]*\r?\n[ \t]*(?!\[REDACTED(?:_[A-Z0-9_]+)?\](?=$|\s))[0-9A-Za-z._\-+/=]{8,}",
    re.IGNORECASE,
)
_SPLIT_SENSITIVE_KV_RE = re.compile(
    r"((?<![A-Za-z0-9_.-])(?!(?:accepted_)?offer_token(?![A-Za-z0-9_.-]))"
    r"[A-Za-z0-9_.-]*?(?:api[_-]?key|password|passwd|secret|database[_-]?url|mongodb[_-]?uri|dsn|token)"
    r"\s*[:=])[ \t]*\r?\n[ \t]*(?!\[REDACTED(?:_[A-Z0-9_]+)?\](?=$|\s))[^\r\n]+",
    re.IGNORECASE,
)


def redact_multiline_secrets(text: str) -> str:
    """Scrub split-line / folded Authorization and secret continuation values idempotently."""
    if "\n" not in text and "\r" not in text:
        return text
    out = _SPLIT_AUTH_SCHEME_RE.sub(r"\1 [REDACTED_TOKEN]", text)
    out = _SPLIT_AUTH_BARE_RE.sub(r"\1 [REDACTED_TOKEN]", out)
    out = _SPLIT_BARE_SCHEME_RE.sub(r"\1 [REDACTED_TOKEN]", out)
    out = _SPLIT_SENSITIVE_KV_RE.sub(r"\1 [REDACTED]", out)
    return out

# Planned CP10 trace scenarios (descriptors only; real URLs recorded only after authorized run).
TRACE_SCENARIOS: tuple[dict[str, str], ...] = (
    {
        "scenario_id": "success_normal_confirmation",
        "kind": "success",
        "description": "Normal Key 1 confirmation + clear English/Hindi details ending in confirmed_dispatchable.",
        "expected_status": "success",
        "trace_url": "NOT_EXECUTED",
    },
    {
        "scenario_id": "failure_model_output_or_timeout_error",
        "kind": "failure",
        "description": "Genuine run recording an actual raised ModelOutputError or ModelTimeoutError exception (not merely a cleanly handled escalation).",
        "expected_status": "error",
        "trace_url": "NOT_EXECUTED",
    },
)


@dataclass(frozen=True)
class TracingConfig:
    enabled: bool
    project: str | None
    redaction_verified: bool
    reason: str
    hide_inputs: bool = False
    hide_outputs: bool = False


def sanitize_trace_data(
    payload: Any,
    *,
    privacy_fn: PrivacyFn | None = None,
) -> Any:
    """Recursively sanitize all root/nested types, exceptions, lists, and split-line headers."""
    scrub = privacy_fn or redact_payload

    def _prepare_nested(value: Any) -> Any:
        if isinstance(value, BaseException):
            return f"{type(value).__name__}: {value}"
        if isinstance(value, dict):
            return {k: _prepare_nested(v) for k, v in value.items()}
        if isinstance(value, (list, tuple, set, frozenset)):
            return [_prepare_nested(item) for item in value]
        return value

    def _scrub_split_lines(value: Any) -> Any:
        if isinstance(value, str):
            return redact_multiline_secrets(value)
        if isinstance(value, dict):
            return {
                (redact_multiline_secrets(k) if isinstance(k, str) else k): _scrub_split_lines(v)
                for k, v in value.items()
            }
        if isinstance(value, list):
            return [_scrub_split_lines(item) for item in value]
        return value

    if isinstance(payload, BaseException):
        return redact_text(redact_multiline_secrets(f"{type(payload).__name__}: {payload}"))
    if isinstance(payload, str):
        return redact_text(redact_multiline_secrets(payload))
    if isinstance(payload, (list, tuple, set, frozenset)):
        return [sanitize_trace_data(item, privacy_fn=privacy_fn) for item in payload]
    if isinstance(payload, dict):
        # Preserve single-line dict strings for scrub() so a broken privacy_fn fails the gate.
        prepared = _prepare_nested(payload)
        scrubbed = scrub(prepared)
        if isinstance(scrubbed, dict):
            return _scrub_split_lines(scrubbed)
        if isinstance(scrubbed, str):
            return redact_multiline_secrets(scrubbed)
        return scrubbed
    return payload


def verify_redaction_gate(privacy_fn: PrivacyFn | None = None) -> bool:
    """Fail-closed self-check across nested dicts, root lists, split headers, errors, and anonymizer."""
    probes: list[tuple[str, Any]] = [
        (
            "nested_dict",
            {
                "api_key": _SYNTHETIC_MARKER_KEY,
                "authorization": f"Bearer {_SYNTHETIC_MARKER_TOKEN}",
                "metadata": {
                    "phone": _SYNTHETIC_MARKER_PHONE,
                    "email": _SYNTHETIC_MARKER_EMAIL,
                    "error": f"failed with {_SYNTHETIC_MARKER_KEY}",
                },
                "nested": [{"note": f"call {_SYNTHETIC_MARKER_PHONE} mail {_SYNTHETIC_MARKER_EMAIL}"}],
            },
        ),
        ("root_list", [{"api_key": _SYNTHETIC_MARKER_KEY, "token": _SYNTHETIC_MARKER_TOKEN}]),
        (
            "split_header",
            {
                "note": f"Authorization: Bearer\n{_SYNTHETIC_MARKER_TOKEN}",
                "folded": f"Authorization:\r\n  Bearer\r\n  {_SYNTHETIC_MARKER_KEY}",
            },
        ),
        (
            "nested_exception",
            {"metadata": {"error": RuntimeError(f"api_key={_SYNTHETIC_MARKER_KEY}")}},
        ),
    ]
    markers = (
        _SYNTHETIC_MARKER_KEY,
        _SYNTHETIC_MARKER_TOKEN,
        "9000000001",
        _SYNTHETIC_MARKER_EMAIL,
    )
    try:
        anonymizer = build_langsmith_anonymizer(privacy_fn=privacy_fn)
        for _name, probe in probes:
            for candidate in (
                sanitize_trace_data(probe, privacy_fn=privacy_fn),
                anonymizer(probe),
            ):
                blob = json.dumps(candidate, ensure_ascii=False, default=str)
                if any(marker in blob for marker in markers):
                    return False
    except Exception:
        return False
    return True


def build_langsmith_anonymizer(privacy_fn: PrivacyFn | None = None) -> Callable[[Any], Any]:
    """Construct a LangSmith Client anonymizer applying recursive VoxRelay redaction."""

    def _anonymizer(data: Any) -> Any:
        return sanitize_trace_data(data, privacy_fn=privacy_fn)

    return _anonymizer


def create_redacted_langsmith_client(
    settings: Settings,
    *,
    privacy_fn: PrivacyFn | None = None,
) -> Any | None:
    """Return a redacted LangSmith Client only when tracing is explicitly enabled & safe."""
    cfg = configure_tracing(settings, privacy_fn=privacy_fn, apply_env=False)
    if not cfg.enabled or settings.langsmith_api_key is None:
        return None
    from langsmith import Client

    return Client(
        api_key=settings.langsmith_api_key.get_secret_value(),
        anonymizer=build_langsmith_anonymizer(privacy_fn=privacy_fn),
    )


def configure_tracing(
    settings: Settings,
    *,
    privacy_fn: PrivacyFn | None = None,
    apply_env: bool = False,
) -> TracingConfig:
    """Evaluate LangSmith gating & privacy checks; stays disabled unless every gate passes."""
    redaction_ok = verify_redaction_gate(privacy_fn=privacy_fn)
    if not redaction_ok:
        if apply_env:
            os.environ["LANGSMITH_TRACING"] = "false"
        return TracingConfig(
            enabled=False,
            project=None,
            redaction_verified=False,
            reason="redaction_self_check_failed",
            hide_inputs=True,
            hide_outputs=True,
        )

    if not settings.langsmith_tracing:
        if apply_env:
            os.environ["LANGSMITH_TRACING"] = "false"
        return TracingConfig(
            enabled=False,
            project=settings.langsmith_project,
            redaction_verified=True,
            reason="disabled_by_config",
        )

    if settings.langsmith_api_key is None or not settings.langsmith_project:
        if apply_env:
            os.environ["LANGSMITH_TRACING"] = "false"
        return TracingConfig(
            enabled=False,
            project=settings.langsmith_project,
            redaction_verified=True,
            reason="missing_credentials_or_project",
        )

    if apply_env:
        os.environ["LANGSMITH_TRACING"] = "true"
        os.environ["LANGSMITH_PROJECT"] = settings.langsmith_project
        os.environ.setdefault("LANGSMITH_HIDE_INPUTS", "false")
        os.environ.setdefault("LANGSMITH_HIDE_OUTPUTS", "false")

    return TracingConfig(
        enabled=True,
        project=settings.langsmith_project,
        redaction_verified=True,
        reason="enabled_with_verified_redaction",
        hide_inputs=os.environ.get("LANGSMITH_HIDE_INPUTS", "false").lower() == "true",
        hide_outputs=os.environ.get("LANGSMITH_HIDE_OUTPUTS", "false").lower() == "true",
    )


def trace_metadata(
    *,
    correlation_id: str,
    call_id: str | None = None,
    visit_id: str | None = None,
    component: str,
    extra: dict[str, Any] | None = None,
    privacy_fn: PrivacyFn | None = None,
) -> dict[str, Any]:
    """Build sanitized trace metadata keyed by correlation IDs (zero raw PII)."""
    base: dict[str, Any] = {
        "correlation_id": correlation_id,
        "component": component,
    }
    if call_id:
        base["call_id"] = call_id
    if visit_id:
        base["visit_id"] = visit_id
    if extra:
        base.update(extra)
    return sanitize_trace_data(base, privacy_fn=privacy_fn)


def stable_trace_hash(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()[:16]

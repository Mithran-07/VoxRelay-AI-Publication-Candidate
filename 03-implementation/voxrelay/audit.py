"""MongoDB audit writer, human-case query, and file-locked local recovery (CP2 / D23).

Uses PyMongo >= 4.13 GA AsyncMongoClient with whole-operation CSOT timeout,
monotonic conditional upsert pipelines ($literal-safe against $-prefixed text),
pre-write recursive redaction, and async-safe + cross-process fcntl.flock recovery replay.
"""

from __future__ import annotations

import asyncio
import fcntl
import json
import os
import pathlib
import re
import weakref
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from bson.errors import BSONError
from pydantic import ValidationError
from pymongo import ASCENDING, DESCENDING, AsyncMongoClient
from pymongo.errors import DuplicateKeyError, PyMongoError

from voxrelay.config import SAFE_IDENTIFIER_RE, Settings
from voxrelay.contracts import (
    AuditRevisionConflictError,
    AuditSnapshot,
    AuditStatus,
    HumanCase,
    ReplaySummary,
)

COLLECTION_NAME = "call_audit_records"

# Per-event-loop in-process locks keyed by resolved lock-file path to prevent same-thread flock deadlocks
_LOOP_SPOOL_LOCKS: weakref.WeakKeyDictionary[
    asyncio.AbstractEventLoop, dict[pathlib.Path, asyncio.Lock]
] = weakref.WeakKeyDictionary()

_NON_SECRET_DOMAIN_KEYS = frozenset({"offer_token", "accepted_offer_token"})
_SENSITIVE_KEY_RE = re.compile(
    r"(api[_-]?key|password|passwd|secret|token|authorization|database[_-]?url|mongodb[_-]?uri|dsn)",
    re.IGNORECASE,
)
_REDACTED_PLACEHOLDER_FRAGMENT = r"(?-i:\[REDACTED(?:_[A-Z0-9_]+)?\])"
_VALUE_BOUNDARY_FRAGMENT = r"""(?=$|[\s,;<>}]|["'\).!?]++(?=$|[\s,;<>}]))"""
_UNQUOTED_VALUE_FRAGMENT = r"""(?:[^\s,;<>}"'\).!?]++|["'\).!?]++(?=[^\s,;<>}"'\).!?]))++"""
_KV_GLUED_SUFFIX_FRAGMENT = (
    r"""(?:[^\s,;<>}"'\)\].!?](?:[^\s,;<>}"'\).!?]++|["'\).!?]++(?=[^\s,;<>}"'\).!?]))*+)?"""
)
_RAW_SENSITIVE_VALUE_FRAGMENT = (
    rf'(?:"(?:\\.|[^"\\])*"(?:{_UNQUOTED_VALUE_FRAGMENT})?'
    rf"|'(?:\\.|[^'\\])*'(?:{_UNQUOTED_VALUE_FRAGMENT})?"
    rf"|{_UNQUOTED_VALUE_FRAGMENT})"
)
_SECRET_VALUE_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"AIza[0-9A-Za-z\-_]{20,}"), "[REDACTED_GOOGLE_KEY]"),
    (re.compile(r"lsv2_[0-9A-Za-z_\-]{12,}"), "[REDACTED_LANGSMITH_KEY]"),
    (re.compile(r"(?:postgres(?:ql)?|mongodb(?:\+srv)?)://[^\s\"'<>]+", re.IGNORECASE), "[REDACTED_DB_URI]"),
    (
        re.compile(
            r"((?<![A-Za-z0-9_.-])[A-Za-z0-9_.-]*?authorization\s*[:=]\s*(?:Bearer|Basic|Digest|Token)[ \t]+)"
            rf"(?!{_REDACTED_PLACEHOLDER_FRAGMENT}{_VALUE_BOUNDARY_FRAGMENT})"
            + _RAW_SENSITIVE_VALUE_FRAGMENT,
            re.IGNORECASE,
        ),
        r"\1[REDACTED_TOKEN]",
    ),
    (re.compile(r"Bearer[ \t]+[0-9A-Za-z._\-+/=]{10,}", re.IGNORECASE), "Bearer [REDACTED_TOKEN]"),
    (re.compile(r"\+91[\s\-]?\d{10}\b"), "[REDACTED_PHONE]"),
)
_EMAIL_LOCAL_CHARS = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789._%+-")
_EMAIL_DOMAIN_RE = re.compile(r"[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b")


def _redact_emails(value: str) -> str:
    """Linear-time, ReDoS-free, strictly idempotent email redaction."""
    if "@" not in value:
        return value
    parts: list[str] = []
    cursor = 0
    pos = 0
    n = len(value)
    while pos < n:
        at = value.find("@", pos)
        if at == -1:
            break
        left = at
        while left > cursor and value[left - 1] in _EMAIL_LOCAL_CHARS:
            left -= 1
        if left < at:
            dom_match = _EMAIL_DOMAIN_RE.match(value, at + 1)
            if dom_match is not None:
                parts.append(value[cursor:left])
                parts.append("[REDACTED_EMAIL]")
                cursor = dom_match.end()
                pos = cursor
                continue
        pos = at + 1
    if cursor == 0:
        return value
    parts.append(value[cursor:])
    return "".join(parts)


def _get_in_process_lock(lock_path: pathlib.Path) -> asyncio.Lock:
    loop = asyncio.get_running_loop()
    per_loop = _LOOP_SPOOL_LOCKS.get(loop)
    if per_loop is None:
        per_loop = {}
        _LOOP_SPOOL_LOCKS[loop] = per_loop
    resolved = lock_path.resolve()
    lock = per_loop.get(resolved)
    if lock is None:
        lock = asyncio.Lock()
        per_loop[resolved] = lock
    return lock


_MAX_SPOOL_LINE_BYTES = 4 * 1024 * 1024  # 4 MiB symmetric write/replay bound (<< 16 MiB BSON limit)
_SPOOL_READ_CHUNK_BYTES = 65_536
_MAX_JSON_DEPTH = 64
_MAX_RETAINED_DIAGNOSTIC_BYTES = 16_384
_MAX_DIAGNOSTIC_LINE_BYTES = 10**12
_DIAGNOSTIC_TYPE = "malformed_spool_record"
_DIAGNOSTIC_KEYS = frozenset({"diagnostic_type", "error_code", "line_bytes", "redacted"})
_SAFE_ENVELOPE_ERROR_CODE_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_.-]{0,63}$")
_DIAGNOSTIC_ERROR_CODES = frozenset(
    {
        "AuditRevisionConflictError",
        "JSONDecodeError",
        "KeyError",
        "MalformedRecord",
        "MemoryError",
        "NestingDepthExceeded",
        "OverflowError",
        "RecordTooLarge",
        "RecursionError",
        "TypeError",
        "UnicodeDecodeError",
        "UnicodeEncodeError",
        "ValidationError",
        "ValueError",
    }
)

_RAW_SENSITIVE_KV_RE = re.compile(
    r'(["\'](?:'
    r'[^"\']*?(?:api[_-]?key|password|passwd|secret|authorization|database[_-]?url|mongodb[_-]?uri|dsn)'
    r'|(?!offer_token["\']|accepted_offer_token["\'])[^"\']*?token'
    r')[^"\']*["\']\s*:\s*)'
    rf'(?:"(?:\\.|[^"\\])*"{_KV_GLUED_SUFFIX_FRAGMENT}'
    rf"|'(?:\\.|[^'\\])*'{_KV_GLUED_SUFFIX_FRAGMENT}"
    rf"|(?![\[\{{]){_UNQUOTED_VALUE_FRAGMENT})",
    re.IGNORECASE,
)
_RAW_ASSIGNMENT_SENSITIVE_RE = re.compile(
    r'((?<![A-Za-z0-9_.-])(?!(?:accepted_)?offer_token(?![A-Za-z0-9_.-]))'
    r'(?:[A-Za-z0-9_.-]*?(?:api[_-]?key|password|passwd|secret|authorization|database[_-]?url|mongodb[_-]?uri|dsn|token))'
    r'\s*=\s*'
    rf'(?!(?:(?:Bearer|Basic|Digest|Token)[ \t]+)?{_REDACTED_PLACEHOLDER_FRAGMENT}{_VALUE_BOUNDARY_FRAGMENT})'
    r'(?:(?:Bearer|Basic|Digest|Token)[ \t]+)?)'
    + _RAW_SENSITIVE_VALUE_FRAGMENT,
    re.IGNORECASE,
)
_RAW_COLON_SENSITIVE_RE = re.compile(
    r'((?<![A-Za-z0-9_.-])(?!(?:accepted_)?offer_token(?![A-Za-z0-9_.-]))'
    r'(?:[A-Za-z0-9_.-]*?(?:api[_-]?key|password|passwd|secret|authorization|database[_-]?url|mongodb[_-]?uri|dsn|token))'
    r'\s*:\s*'
    rf'(?!(?:(?:Bearer|Basic|Digest|Token)[ \t]+)?{_REDACTED_PLACEHOLDER_FRAGMENT}{_VALUE_BOUNDARY_FRAGMENT})'
    r'(?:(?:Bearer|Basic|Digest|Token)[ \t]+)?)'
    + _RAW_SENSITIVE_VALUE_FRAGMENT,
    re.IGNORECASE,
)


def _dumps_ndjson_line(obj: Any) -> str:
    """Serialize a JSON object to a compact UTF-8 NDJSON line (U+2028/U+2029 escaped for line safety)."""
    text = json.dumps(
        obj,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )
    return text.replace("\u2028", "\\u2028").replace("\u2029", "\\u2029")


def _iter_bounded_spool_lines(
    path: pathlib.Path,
    max_bytes: int = _MAX_SPOOL_LINE_BYTES,
) -> Iterator[tuple[bytes | None, int]]:
    """Stream NDJSON lines with O(max_bytes) memory; yields (raw_bytes_or_None_if_oversized, line_len)."""
    buf = bytearray()
    oversized = False
    total_len = 0
    last_byte = -1

    def _emit_line() -> tuple[bytes | None, int] | None:
        nonlocal buf, oversized, total_len, last_byte
        if oversized:
            actual_len = total_len - (1 if last_byte == 13 else 0)
            oversized = False
            total_len = 0
            last_byte = -1
            buf.clear()
            return (None, actual_len)
        if buf.endswith(b"\r"):
            del buf[-1]
        if not buf.strip():
            buf.clear()
            total_len = 0
            last_byte = -1
            return None
        line_len = len(buf)
        if line_len > max_bytes:
            buf.clear()
            total_len = 0
            last_byte = -1
            return (None, line_len)
        raw = bytes(buf)
        buf.clear()
        total_len = 0
        last_byte = -1
        return (raw, line_len)

    with path.open("rb") as fh:
        while True:
            chunk = fh.read(_SPOOL_READ_CHUNK_BYTES)
            if not chunk:
                break
            start = 0
            chunk_len = len(chunk)
            while start < chunk_len:
                nl = chunk.find(b"\n", start)
                seg = chunk[start:] if nl == -1 else chunk[start:nl]
                if seg:
                    total_len += len(seg)
                    last_byte = seg[-1]
                    if not oversized:
                        if total_len > max_bytes + 1:
                            oversized = True
                            buf.clear()
                        else:
                            buf.extend(seg)
                if nl != -1:
                    emitted = _emit_line()
                    if emitted is not None:
                        yield emitted
                    start = nl + 1
                else:
                    break
    if total_len > 0 or oversized or buf:
        emitted = _emit_line()
        if emitted is not None:
            yield emitted


def _reject_json_constant(value: str) -> Any:
    raise ValueError(f"Non-standard JSON constant rejected: {value!r}")


def _exceeds_max_depth(obj: Any, max_depth: int = _MAX_JSON_DEPTH) -> bool:
    """Iteratively test whether a nested Python structure exceeds max_depth."""
    stack: list[tuple[Any, int]] = [(obj, 0)]
    while stack:
        current, depth = stack.pop()
        if depth > max_depth:
            return True
        if isinstance(current, dict):
            for val in current.values():
                if isinstance(val, (dict, list, tuple)):
                    stack.append((val, depth + 1))
        elif isinstance(current, (list, tuple)):
            for item in current:
                if isinstance(item, (dict, list, tuple)):
                    stack.append((item, depth + 1))
    return False


def _malformed_diagnostic_line(error_code: str, line_bytes: int) -> str:
    """Emit a strictly bounded, privacy-safe diagnostic JSON line for unparseable/over-limit records."""
    safe_code = error_code if error_code in _DIAGNOSTIC_ERROR_CODES else "MalformedRecord"
    safe_bytes = min(_MAX_DIAGNOSTIC_LINE_BYTES, max(0, int(line_bytes)))
    return _dumps_ndjson_line(
        {
            "diagnostic_type": _DIAGNOSTIC_TYPE,
            "error_code": safe_code,
            "line_bytes": safe_bytes,
            "redacted": True,
        }
    )


def _is_safe_diagnostic_entry(entry: Any) -> bool:
    """Recognize a previously emitted safe diagnostic record so repeated replays remain idempotent."""
    if not isinstance(entry, dict) or set(entry.keys()) != _DIAGNOSTIC_KEYS:
        return False
    if entry.get("diagnostic_type") != _DIAGNOSTIC_TYPE:
        return False
    error_code = entry.get("error_code")
    line_bytes = entry.get("line_bytes")
    redacted = entry.get("redacted")
    return (
        isinstance(error_code, str)
        and error_code in _DIAGNOSTIC_ERROR_CODES
        and type(line_bytes) is int
        and 0 <= line_bytes <= _MAX_DIAGNOSTIC_LINE_BYTES
        and redacted is True
    )


def redact_text(value: str) -> str:
    """Redact credentials, URIs, tokens, phones, emails, and raw key-value assignments."""
    out = value
    for pattern, replacement in _SECRET_VALUE_PATTERNS:
        out = pattern.sub(replacement, out)
    out = _redact_emails(out)
    out = _RAW_SENSITIVE_KV_RE.sub(r'\1"[REDACTED]"', out)
    out = _RAW_ASSIGNMENT_SENSITIVE_RE.sub(r"\1[REDACTED]", out)
    out = _RAW_COLON_SENSITIVE_RE.sub(r"\1[REDACTED]", out)
    return out


def _retain_malformed_record(
    entry: Any | None,
    *,
    error_code: str,
    line_bytes: int,
) -> str:
    """Return a bounded, redacted representation for a rejected malformed spool record (OBS-3, OBS-4)."""
    if entry is None:
        return _malformed_diagnostic_line(error_code, line_bytes)
    if _is_safe_diagnostic_entry(entry):
        return _malformed_diagnostic_line(entry["error_code"], entry["line_bytes"])
    if not isinstance(entry, dict):
        return _malformed_diagnostic_line(error_code, line_bytes)
    if entry.get("diagnostic_type") == _DIAGNOSTIC_TYPE:
        return _malformed_diagnostic_line("MalformedRecord", line_bytes)
    try:
        if _exceeds_max_depth(entry, _MAX_JSON_DEPTH):
            return _malformed_diagnostic_line("NestingDepthExceeded", line_bytes)
        redacted = redact_payload(entry)
        serialized = _dumps_ndjson_line(redacted)
        if len(serialized.encode("utf-8")) > _MAX_RETAINED_DIAGNOSTIC_BYTES:
            return _malformed_diagnostic_line(error_code, line_bytes)
        return serialized
    except (RecursionError, ValueError, TypeError, OverflowError, MemoryError):
        return _malformed_diagnostic_line(error_code, line_bytes)


def _safe_envelope_error_code(error_code: str) -> str:
    """Validate recovery envelope error_code as a bounded safe identifier."""
    if isinstance(error_code, str) and _SAFE_ENVELOPE_ERROR_CODE_RE.fullmatch(error_code):
        return error_code
    return "RecoveryError"


def _safe_envelope_recorded_at(entry: Any) -> str:
    """Preserve a valid UTC ISO timestamp from entry or fall back to current UTC ISO time."""
    raw = entry.get("recorded_at") if isinstance(entry, dict) else None
    if isinstance(raw, str) and len(raw) <= 64:
        try:
            return _to_utc_datetime(raw).isoformat()
        except ValueError:
            pass
    return datetime.now(UTC).isoformat()


def _retain_recoverable_entry(
    entry: dict[str, Any],
    *,
    error_code: str,
    line_bytes: int,
    doc: dict[str, Any] | None = None,
) -> str:
    """Retain a canonical, redacted, UTF-8-verified, size-bounded recoverable envelope (OBS-3, OBS-4, V24-R2-AR-2)."""
    try:
        if not isinstance(entry, dict):
            return _malformed_diagnostic_line("TypeError", line_bytes)
        resolved_doc = doc
        if resolved_doc is None:
            if not isinstance(entry.get("document"), dict):
                return _malformed_diagnostic_line(error_code, line_bytes)
            if _exceeds_max_depth(entry, _MAX_JSON_DEPTH):
                return _malformed_diagnostic_line("NestingDepthExceeded", line_bytes)
            resolved_doc = _doc_from_spool(entry["document"])
            if "audit_revision" in entry:
                env_rev = entry["audit_revision"]
                if (
                    isinstance(env_rev, bool)
                    or not isinstance(env_rev, int)
                    or env_rev != resolved_doc["audit_revision"]
                ):
                    return _malformed_diagnostic_line("ValueError", line_bytes)

        doc_jsonable = redact_payload(_doc_to_jsonable(resolved_doc))
        audit_rev = int(resolved_doc["audit_revision"])
        canonical_full = {
            "audit_revision": audit_rev,
            "document": doc_jsonable,
            "recorded_at": _safe_envelope_recorded_at(entry),
            "error_code": _safe_envelope_error_code(error_code),
        }
        if _exceeds_max_depth(canonical_full, _MAX_JSON_DEPTH):
            return _malformed_diagnostic_line("NestingDepthExceeded", line_bytes)

        serialized = _dumps_ndjson_line(canonical_full)
        encoded = serialized.encode("utf-8")
        if len(encoded) <= _MAX_SPOOL_LINE_BYTES:
            return serialized

        # Preserve a valid near-ceiling record if envelope metadata overhead pushed it over 4 MiB
        canonical_minimal = {
            "audit_revision": audit_rev,
            "document": doc_jsonable,
        }
        serialized_min = _dumps_ndjson_line(canonical_minimal)
        encoded_min = serialized_min.encode("utf-8")
        if len(encoded_min) <= _MAX_SPOOL_LINE_BYTES:
            return serialized_min
        return _malformed_diagnostic_line("RecordTooLarge", len(encoded_min))
    except (
        ValidationError,
        RecursionError,
        UnicodeEncodeError,
        ValueError,
        KeyError,
        TypeError,
        OverflowError,
        MemoryError,
    ) as exc:
        return _malformed_diagnostic_line(type(exc).__name__, line_bytes)


def _redact_spool_line(raw_line: str) -> str:
    """Redact sensitive keys and values in a spool line, emitting a safe diagnostic when unparseable."""
    line_bytes = len(raw_line.encode("utf-8", errors="replace"))
    if line_bytes > _MAX_SPOOL_LINE_BYTES:
        return _malformed_diagnostic_line("RecordTooLarge", line_bytes)
    try:
        parsed = json.loads(raw_line, parse_constant=_reject_json_constant)
    except (json.JSONDecodeError, RecursionError, ValueError, TypeError, OverflowError, MemoryError) as exc:
        return _malformed_diagnostic_line(type(exc).__name__, line_bytes)
    return _retain_malformed_record(parsed, error_code="MalformedRecord", line_bytes=line_bytes)


def redact_payload(obj: Any) -> Any:
    """Iteratively redact sensitive keys and string markers across nested structures (M04, M06)."""
    if isinstance(obj, str):
        return redact_text(obj)
    if not isinstance(obj, (dict, list, tuple)):
        return obj

    tuples_to_fix: list[tuple[Any, Any, list[Any]]] = []

    def _make_shell(val: Any) -> tuple[Any, bool]:
        if isinstance(val, dict):
            return {}, True
        if isinstance(val, (list, tuple)):
            return [None] * len(val), True
        if isinstance(val, str):
            return redact_text(val), False
        return val, False

    root, is_container = _make_shell(obj)
    assert is_container
    stack: list[tuple[Any, Any]] = [(obj, root)]
    while stack:
        src, dst = stack.pop()
        if isinstance(src, dict):
            for k, v in src.items():
                safe_k = redact_text(k) if isinstance(k, str) else k
                if (
                    isinstance(k, str)
                    and k.lower() not in _NON_SECRET_DOMAIN_KEYS
                    and (
                        _SENSITIVE_KEY_RE.search(k)
                        or (isinstance(safe_k, str) and _SENSITIVE_KEY_RE.search(safe_k))
                    )
                ):
                    dst[safe_k] = "[REDACTED]"
                else:
                    child, child_is_container = _make_shell(v)
                    dst[safe_k] = child
                    if child_is_container:
                        if isinstance(v, tuple):
                            tuples_to_fix.append((dst, safe_k, child))
                        stack.append((v, child))
        else:
            for idx, item in enumerate(src):
                child, child_is_container = _make_shell(item)
                dst[idx] = child
                if child_is_container:
                    if isinstance(item, tuple):
                        tuples_to_fix.append((dst, idx, child))
                    stack.append((item, child))

    for parent, key_or_idx, child_list in reversed(tuples_to_fix):
        parent[key_or_idx] = tuple(child_list)
    return tuple(root) if isinstance(obj, tuple) else root


def _write_all(fd: int, data: bytes) -> None:
    """Write all bytes to a file descriptor, handling partial POSIX os.write() returns."""
    view = memoryview(data)
    written = 0
    while written < len(view):
        n = os.write(fd, view[written:])
        if n <= 0:
            raise OSError("Short write to recovery spool")
        written += n


def _to_utc_datetime(val: Any) -> datetime:
    if isinstance(val, datetime):
        return val.astimezone(UTC) if val.tzinfo is not None else val.replace(tzinfo=UTC)
    if isinstance(val, str):
        dt = datetime.fromisoformat(val)
        return dt.astimezone(UTC) if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
    raise ValueError(f"Unsupported datetime value: {val!r}")


def _normalize_for_equivalence(doc: dict[str, Any]) -> dict[str, Any]:
    """Normalize BSON vs Python datetime precision (milliseconds) for equal-revision checks."""

    def _norm(v: Any) -> Any:
        if isinstance(v, datetime):
            dt = _to_utc_datetime(v)
            return dt.replace(microsecond=(dt.microsecond // 1000) * 1000).isoformat()
        if isinstance(v, dict):
            return {k: _norm(val) for k, val in sorted(v.items())}
        if isinstance(v, list):
            return [_norm(item) for item in v]
        return v

    return _norm(doc)


def _snapshot_to_document(snapshot: AuditSnapshot) -> dict[str, Any]:
    """Convert AuditSnapshot to redacted BSON-ready document with deterministic _id and UTC dates."""
    raw = snapshot.model_dump(mode="json")
    redacted = redact_payload(raw)
    doc: dict[str, Any] = {
        "_id": f"corr-{snapshot.correlation_id}",
        **redacted,
    }
    doc["created_at"] = _to_utc_datetime(snapshot.created_at)
    doc["updated_at"] = _to_utc_datetime(snapshot.updated_at)
    for entry in doc.get("transcript", []):
        entry["instant"] = _to_utc_datetime(entry["instant"])
    for entry in doc.get("decision_history", []):
        entry["instant"] = _to_utc_datetime(entry["instant"])
    hec = doc.get("human_escalation_context")
    if isinstance(hec, dict) and hec.get("resolved_at") is not None:
        hec["resolved_at"] = _to_utc_datetime(hec["resolved_at"])
    return doc


def _doc_from_spool(raw_doc: dict[str, Any]) -> dict[str, Any]:
    """Validate complete AuditSnapshot schema and restore UTC datetimes from NDJSON spool (V24-F1)."""
    if not isinstance(raw_doc, dict):
        raise ValueError("Spooled audit document must be a JSON object")
    doc_copy = dict(raw_doc)
    doc_id = doc_copy.pop("_id", None)
    if not isinstance(doc_id, str) or not doc_id.strip():
        raise ValueError("Spooled audit document missing valid string '_id'")

    snapshot = AuditSnapshot.model_validate_json(json.dumps(doc_copy, allow_nan=False))
    expected_id = f"corr-{snapshot.correlation_id}"
    if doc_id != expected_id:
        raise ValueError(
            f"Spooled audit document '_id' {doc_id!r} does not match correlation_id {expected_id!r}"
        )

    if snapshot.created_at.tzinfo is None or snapshot.updated_at.tzinfo is None:
        raise ValueError("Spooled audit document timestamps must be timezone-aware")
    for entry in snapshot.transcript:
        if entry.instant.tzinfo is None:
            raise ValueError("Spooled transcript instant must be timezone-aware")
    for entry in snapshot.decision_history:
        if entry.instant.tzinfo is None:
            raise ValueError("Spooled decision_history instant must be timezone-aware")
    if (
        snapshot.human_escalation_context is not None
        and snapshot.human_escalation_context.resolved_at is not None
        and snapshot.human_escalation_context.resolved_at.tzinfo is None
    ):
        raise ValueError("Spooled human_escalation_context.resolved_at must be timezone-aware")

    return _snapshot_to_document(snapshot)


def _doc_to_jsonable(doc: dict[str, Any]) -> dict[str, Any]:
    """Convert BSON-ready document with datetimes into ISO JSON for local NDJSON spool."""

    def _conv(v: Any) -> Any:
        if isinstance(v, datetime):
            return _to_utc_datetime(v).isoformat()
        if isinstance(v, dict):
            return {k: _conv(val) for k, val in v.items()}
        if isinstance(v, list):
            return [_conv(item) for item in v]
        return v

    return _conv(doc)


class AuditStore:
    """MongoDB audit repository with monotonic conditional upserts and locked local recovery."""

    def __init__(
        self,
        mongo_uri: str,
        *,
        db_name: str = "voxrelay",
        recovery_file_path: pathlib.Path,
        timeout_ms: int = 3000,
        stage_timeout_ms: int = 2000,
        python_timeout_seconds: float = 3.0,
        fsync_fn: Callable[[int], None] = os.fsync,
    ) -> None:
        if not SAFE_IDENTIFIER_RE.match(db_name):
            raise ValueError(f"Invalid MongoDB database name: {db_name!r}")
        self._client: AsyncMongoClient[dict[str, Any]] = AsyncMongoClient(
            mongo_uri,
            timeoutMS=timeout_ms,
            serverSelectionTimeoutMS=stage_timeout_ms,
            connectTimeoutMS=stage_timeout_ms,
        )
        self._db_name = db_name
        self._collection = self._client[db_name][COLLECTION_NAME]
        self._recovery_path = recovery_file_path
        self._lock_path = recovery_file_path.with_suffix(".lock")
        self._python_timeout = python_timeout_seconds
        self._fsync = fsync_fn

    @classmethod
    def from_settings(
        cls,
        settings: Settings,
        *,
        fsync_fn: Callable[[int], None] = os.fsync,
    ) -> AuditStore:
        return cls(
            settings.mongo_dsn(),
            db_name=settings.mongo_db_name,
            recovery_file_path=settings.recovery_file_path,
            timeout_ms=settings.mongo_timeout_ms,
            stage_timeout_ms=settings.mongo_stage_timeout_ms,
            python_timeout_seconds=settings.mongo_python_timeout_seconds,
            fsync_fn=fsync_fn,
        )

    @property
    def collection(self) -> Any:
        return self._collection

    async def close(self) -> None:
        await self._client.close()

    @asynccontextmanager
    async def _acquire_spool_lock(self) -> AsyncIterator[None]:
        """Serialize both in-process coroutines and cross-process callers without blocking the event loop."""
        self._recovery_path.parent.mkdir(parents=True, exist_ok=True)
        in_proc = _get_in_process_lock(self._lock_path)
        async with in_proc:
            lock_fd = os.open(self._lock_path, os.O_CREAT | os.O_RDWR, 0o600)
            try:
                os.chmod(self._lock_path, 0o600)
                while True:
                    try:
                        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        break
                    except BlockingIOError:
                        await asyncio.sleep(0.01)
                try:
                    yield
                finally:
                    fcntl.flock(lock_fd, fcntl.LOCK_UN)
            finally:
                os.close(lock_fd)

    async def ensure_indexes(self) -> None:
        """Create required indexes matching Ch 13 and M04 (sent_to_human + created_at desc)."""

        async def _create() -> None:
            await self._collection.create_index(
                [("correlation_id", ASCENDING)],
                name="uq_correlation_id",
                unique=True,
            )
            await self._collection.create_index(
                [("visit_id", ASCENDING), ("created_at", DESCENDING)],
                name="ix_visit_created",
            )
            await self._collection.create_index(
                [("agent_decision_log.sent_to_human", ASCENDING), ("created_at", DESCENDING)],
                name="ix_human_cases_created",
            )

        await asyncio.wait_for(_create(), timeout=self._python_timeout)

    async def _upsert_monotonic_document(self, doc: dict[str, Any]) -> None:
        """Atomically upsert only if absent or incoming audit_revision is newer (H07, 03-MONGODB.md §8.3).

        Wraps every data field in $literal so $-prefixed customer text (e.g. '$500', '$$ROOT') is
        stored verbatim and never evaluated as a MongoDB expression. Preserves historical
        sent_to_human=true and human_escalation_context across newer revisions, and rejects
        divergent writes at the same audit_revision.
        """
        doc_id = doc["_id"]
        incoming_rev = int(doc["audit_revision"])
        incoming_sent_to_human = bool(doc["agent_decision_log"]["sent_to_human"])
        incoming_hec = doc.get("human_escalation_context")

        literal_doc: dict[str, Any] = {
            k: {"$literal": v}
            for k, v in doc.items()
            if k not in ("agent_decision_log", "human_escalation_context")
        }
        literal_agent_log: dict[str, Any] = {
            k: {"$literal": v}
            for k, v in doc["agent_decision_log"].items()
            if k != "sent_to_human"
        }
        literal_agent_log["sent_to_human"] = {
            "$or": [
                {"$literal": incoming_sent_to_human},
                {"$eq": ["$agent_decision_log.sent_to_human", True]},
            ]
        }
        literal_doc["agent_decision_log"] = literal_agent_log
        if incoming_hec is None:
            literal_doc["human_escalation_context"] = {
                "$ifNull": ["$human_escalation_context", None]
            }
        else:
            literal_doc["human_escalation_context"] = {"$literal": incoming_hec}

        pipeline = [
            {
                "$replaceWith": {
                    "$cond": {
                        "if": {
                            "$or": [
                                {"$eq": [{"$type": "$audit_revision"}, "missing"]},
                                {"$gt": [incoming_rev, "$audit_revision"]},
                            ]
                        },
                        "then": literal_doc,
                        "else": "$$ROOT",
                    }
                }
            }
        ]

        async def _attempt() -> None:
            for retry in range(2):
                try:
                    res = await self._collection.update_one(
                        {"_id": doc_id},
                        pipeline,
                        upsert=True,
                    )
                    if res.upserted_id is None and res.modified_count == 0:
                        existing = await self._collection.find_one({"_id": doc_id})
                        if existing is not None and int(existing["audit_revision"]) == incoming_rev:
                            expected_cmp = dict(doc)
                            if incoming_rev > 1:
                                if existing.get("agent_decision_log", {}).get("sent_to_human") is True:
                                    expected_cmp["agent_decision_log"] = {
                                        **expected_cmp["agent_decision_log"],
                                        "sent_to_human": True,
                                    }
                                if (
                                    expected_cmp.get("human_escalation_context") is None
                                    and existing.get("human_escalation_context") is not None
                                ):
                                    expected_cmp["human_escalation_context"] = existing[
                                        "human_escalation_context"
                                    ]
                            if _normalize_for_equivalence(existing) != _normalize_for_equivalence(
                                expected_cmp
                            ):
                                raise AuditRevisionConflictError(
                                    f"Divergent audit payload for {doc_id} at equal revision {incoming_rev}"
                                )
                    return
                except DuplicateKeyError:
                    if retry == 0:
                        continue
                    raise

        await asyncio.wait_for(_attempt(), timeout=self._python_timeout)

    async def _append_recovery_spool(self, doc: dict[str, Any], *, error_code: str) -> bool:
        """Append redacted NDJSON entry under async-safe fcntl.flock with 0o600 permissions, symmetric size/depth bounds, and fsync (M04)."""
        try:
            async with self._acquire_spool_lock():
                if _exceeds_max_depth(doc, _MAX_JSON_DEPTH - 1):
                    return False
                raw_record = {
                    "audit_revision": int(doc["audit_revision"]),
                    "document": _doc_to_jsonable(doc),
                    "recorded_at": datetime.now(UTC).isoformat(),
                    "error_code": _safe_envelope_error_code(error_code),
                }
                if _exceeds_max_depth(raw_record, _MAX_JSON_DEPTH):
                    return False
                record = redact_payload(raw_record)
                encoded_line = _dumps_ndjson_line(record).encode("utf-8")
                if len(encoded_line) > _MAX_SPOOL_LINE_BYTES:
                    return False
                fd = os.open(
                    self._recovery_path,
                    os.O_WRONLY | os.O_CREAT | os.O_APPEND,
                    0o600,
                )
                try:
                    os.chmod(self._recovery_path, 0o600)
                    _write_all(fd, encoded_line + b"\n")
                    self._fsync(fd)
                finally:
                    os.close(fd)
            return True
        except (OSError, ValueError, TypeError, OverflowError, RecursionError, MemoryError):
            return False

    async def write(self, snapshot: AuditSnapshot) -> AuditStatus:
        """Persist redacted audit snapshot with bounded timeout and locked local recovery fallback (H07, M04)."""
        try:
            doc = _snapshot_to_document(snapshot)
        except (ValueError, TypeError, OverflowError, RecursionError, MemoryError):
            return AuditStatus.AUDIT_UNAVAILABLE
        try:
            await self._upsert_monotonic_document(doc)
            return AuditStatus.ACKNOWLEDGED
        except AuditRevisionConflictError:
            raise
        except (PyMongoError, BSONError, UnicodeEncodeError, TimeoutError, asyncio.TimeoutError, OSError) as exc:
            safe_code = type(exc).__name__
            ok = await self._append_recovery_spool(doc, error_code=safe_code)
            if ok:
                return AuditStatus.DEGRADED_LOCAL_RECOVERY
            return AuditStatus.AUDIT_UNAVAILABLE

    async def replay(self) -> ReplaySummary:
        """Replay spooled recovery records under lock with atomic replacement retaining failures (M04)."""
        acknowledged = 0
        failed = 0
        retained_lines: list[str] = []

        async with self._acquire_spool_lock():
            if not self._recovery_path.exists():
                return ReplaySummary(acknowledged=0, retained=0, failed=0)

            for raw_line_bytes, line_bytes in _iter_bounded_spool_lines(
                self._recovery_path, _MAX_SPOOL_LINE_BYTES
            ):
                if raw_line_bytes is None:
                    failed += 1
                    retained_lines.append(_malformed_diagnostic_line("RecordTooLarge", line_bytes))
                    continue
                try:
                    raw_line = raw_line_bytes.decode("utf-8")
                except UnicodeDecodeError:
                    failed += 1
                    retained_lines.append(
                        _malformed_diagnostic_line("UnicodeDecodeError", line_bytes)
                    )
                    continue

                try:
                    entry = json.loads(raw_line, parse_constant=_reject_json_constant)
                except (
                    json.JSONDecodeError,
                    RecursionError,
                    ValueError,
                    TypeError,
                    OverflowError,
                    MemoryError,
                ) as exc:
                    failed += 1
                    retained_lines.append(
                        _malformed_diagnostic_line(type(exc).__name__, line_bytes)
                    )
                    continue

                if _is_safe_diagnostic_entry(entry):
                    failed += 1
                    retained_lines.append(
                        _malformed_diagnostic_line(entry["error_code"], entry["line_bytes"])
                    )
                    continue

                if _exceeds_max_depth(entry, _MAX_JSON_DEPTH):
                    failed += 1
                    retained_lines.append(
                        _malformed_diagnostic_line("NestingDepthExceeded", line_bytes)
                    )
                    continue

                try:
                    if not isinstance(entry, dict) or not isinstance(entry.get("document"), dict):
                        raise ValueError("Malformed spool entry")
                    doc = _doc_from_spool(entry["document"])
                    if "audit_revision" in entry:
                        env_rev = entry["audit_revision"]
                        if (
                            isinstance(env_rev, bool)
                            or not isinstance(env_rev, int)
                            or env_rev != doc["audit_revision"]
                        ):
                            raise ValueError(
                                "Spool envelope audit_revision must be a strict integer matching document"
                            )
                except (
                    ValueError,
                    KeyError,
                    TypeError,
                    ValidationError,
                    RecursionError,
                    OverflowError,
                    MemoryError,
                ) as exc:
                    failed += 1
                    retained_lines.append(
                        _retain_malformed_record(
                            entry,
                            error_code=type(exc).__name__,
                            line_bytes=line_bytes,
                        )
                    )
                    continue

                try:
                    await self._upsert_monotonic_document(doc)
                    acknowledged += 1
                except (
                    AuditRevisionConflictError,
                    PyMongoError,
                    BSONError,
                    TimeoutError,
                    asyncio.TimeoutError,
                    OSError,
                    ValueError,
                    KeyError,
                    TypeError,
                    RecursionError,
                    OverflowError,
                ) as exc:
                    failed += 1
                    retained_lines.append(
                        _retain_recoverable_entry(
                            entry,
                            error_code=type(exc).__name__,
                            line_bytes=line_bytes,
                            doc=doc,
                        )
                    )

            tmp_path = self._recovery_path.with_suffix(".jsonl.tmp")
            tmp_fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            try:
                os.chmod(tmp_path, 0o600)
                if retained_lines:
                    payload = ("\n".join(retained_lines) + "\n").encode("utf-8")
                    _write_all(tmp_fd, payload)
                self._fsync(tmp_fd)
            except BaseException:
                os.close(tmp_fd)
                tmp_path.unlink(missing_ok=True)
                raise
            else:
                os.close(tmp_fd)
            os.replace(tmp_path, self._recovery_path)
            os.chmod(self._recovery_path, 0o600)

        return ReplaySummary(
            acknowledged=acknowledged,
            retained=len(retained_lines),
            failed=failed,
        )

    async def human_cases(self) -> list[HumanCase]:
        """Run exact official PDF p.2 MongoDB query for cases sent to a human, sorted newest-first."""
        projection = {
            "_id": 0,
            "correlation_id": 1,
            "visit_id": 1,
            "created_at": 1,
            "human_escalation_context.escalation_id": 1,
            "human_escalation_context.priority": 1,
            "human_escalation_context.status": 1,
            "agent_decision_log.one_line_reason": 1,
        }

        async def _query() -> list[HumanCase]:
            cursor = self._collection.find(
                {"agent_decision_log.sent_to_human": True},
                projection,
            ).sort("created_at", DESCENDING)
            docs = await cursor.to_list(length=500)
            cases: list[HumanCase] = []
            for d in docs:
                hec = d.get("human_escalation_context") or {}
                esc_id = hec.get("escalation_id")
                cases.append(
                    HumanCase(
                        correlation_id=UUID(d["correlation_id"]),
                        visit_id=UUID(d["visit_id"]),
                        escalation_id=UUID(esc_id) if esc_id else None,
                        priority=hec.get("priority"),
                        status=hec.get("status"),
                        reason=d["agent_decision_log"]["one_line_reason"],
                        created_at=_to_utc_datetime(d["created_at"]),
                    )
                )
            return cases

        return await asyncio.wait_for(_query(), timeout=self._python_timeout)

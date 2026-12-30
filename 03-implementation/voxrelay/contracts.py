"""Shared strict Pydantic v2 contracts, enums, transition rules, TypedDict state, and domain errors.

Materializes 02-architecture/IMPLEMENTATION-CONTRACTS.md v2.0 (SHARED_CONTRACT, I11).
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from datetime import date, datetime
from enum import StrEnum
from typing import Any, Literal, TypedDict
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from voxrelay.clock import IST, validate_ist_interval

# Exact UTF-8 IVR literal required by official PDF p.1 (apostrophe is U+2019; L02)
IVR_PROMPT_EXACT = "Press 1 to confirm tomorrow\u2019s visit, 2 to cancel, 3 to reschedule."

IDEMPOTENCY_KEY_RE = re.compile(r"^[\x21-\x7e]{1,128}$")
_QUOTED_AMOUNT_RE = re.compile(
    r"(?:₹|INR|Rs\.?|USD|\$)\s*\d+(?:[,\d]*(?:\.\d+)?)|\b\d+(?:,\d+)*\s*(?:rupees|rs|inr)\b",
    re.IGNORECASE,
)


# ---------------------------------------------------------------------------
# Enums (exact string values from IMPLEMENTATION-CONTRACTS.md v2.0)
# ---------------------------------------------------------------------------


class Language(StrEnum):
    EN = "en"
    HI = "hi"
    HINGLISH = "hinglish"


class Intent(StrEnum):
    CONFIRM_CONSISTENT = "confirm_consistent"
    CONTRADICTS_CONFIRMATION = "contradicts_confirmation"
    RESCHEDULE_REQUEST = "reschedule_request"
    CANCEL_REQUEST = "cancel_request"
    DO_NOT_CALL = "do_not_call"
    URGENT_SAFETY_HAZARD = "urgent_safety_hazard"
    QUESTION_ONLY = "question_only"
    UNCLEAR = "unclear"


# Compatibility alias
IntentSignal = Intent


class Action(StrEnum):
    CONFIRM_VISIT = "CONFIRM_VISIT"
    CANCEL_VISIT = "CANCEL_VISIT"
    RESCHEDULE_VISIT = "RESCHEDULE_VISIT"
    OFFER_WAITLIST = "OFFER_WAITLIST"
    PROMOTE_WAITLIST = "PROMOTE_WAITLIST"
    RETAIN_UNCONFIRMED = "RETAIN_UNCONFIRMED"
    MARK_DO_NOT_CALL = "MARK_DO_NOT_CALL"
    ESCALATE_HUMAN = "ESCALATE_HUMAN"
    REQUEST_CLARIFICATION = "REQUEST_CLARIFICATION"


class BookingStatus(StrEnum):
    PENDING_CONFIRMATION = "pending_confirmation"
    UNCONFIRMED_NO_ANSWER = "unconfirmed_no_answer"
    CLARIFICATION_PENDING = "clarification_pending"
    CONTRADICTION_HOLD = "contradiction_hold"
    ESCALATED_HUMAN = "escalated_human"
    DNC_HOLD = "dnc_hold"
    CONFIRMED_DISPATCHABLE = "confirmed_dispatchable"
    RESCHEDULED_DISPATCHABLE = "rescheduled_dispatchable"
    WAITLIST_PROMOTED_DISPATCHABLE = "waitlist_promoted_dispatchable"
    CANCELLED = "cancelled"


class SlotState(StrEnum):
    RESERVED = "reserved"
    DISPATCHABLE = "dispatchable"
    RELEASED = "released"


class CallStatus(StrEnum):
    AWAITING_KEY = "awaiting_key"
    AWAITING_DETAILS = "awaiting_details"
    PAUSED = "paused"
    COMPLETE = "complete"
    SUPPRESSED = "suppressed"
    FAILED = "failed"


class CallOutcome(StrEnum):
    CONFIRMED_KEY_1 = "confirmed_key_1"
    CANCELLED_KEY_2 = "cancelled_key_2"
    RESCHEDULE_KEY_3 = "reschedule_key_3"
    INVALID_KEYPAD = "invalid_keypad"
    NO_ANSWER = "no_answer"
    SUPPRESSED_DNC = "suppressed_dnc"


class EscalationStatus(StrEnum):
    OPEN = "open"
    IN_REVIEW = "in_review"
    RESOLVED = "resolved"
    DISMISSED = "dismissed"


class EscalationReasonCode(StrEnum):
    URGENT_SAFETY_HAZARD = "urgent_safety_hazard"
    CONTRADICTORY_CONFIRMATION = "contradictory_confirmation"
    AMBIGUOUS_TIME = "ambiguous_time"
    SLOT_FULL_NO_ALTERNATIVE = "slot_full_no_alternative"
    UNKNOWN_PRICE_OR_FAQ = "unknown_price_or_faq"
    LLM_FAILURE = "llm_failure"
    POLICY_CONFLICT = "policy_conflict"


class Priority(StrEnum):
    CRITICAL = "critical"
    HIGH = "high"
    NORMAL = "normal"


class AuditStatus(StrEnum):
    ACKNOWLEDGED = "acknowledged"
    DEGRADED_LOCAL_RECOVERY = "degraded_local_recovery"
    AUDIT_UNAVAILABLE = "audit_unavailable"


class TurnKind(StrEnum):
    KEYPAD = "keypad"
    SILENCE = "silence"
    TEXT = "text"


class ProposalSource(StrEnum):
    KEYPAD = "keypad"
    CUSTOMER = "customer"
    HUMAN = "human"
    QUEUE = "queue"
    SYSTEM = "system"


class VerdictRoute(StrEnum):
    PROCEED = "proceed"
    HOLD = "hold"
    SUPPRESS = "suppress"
    ESCALATE = "escalate"


# ---------------------------------------------------------------------------
# State-transition & slot-state mapping matrices (H02)
# ---------------------------------------------------------------------------

BOOKING_STATUS_TO_SLOT_STATE: dict[BookingStatus, tuple[SlotState, bool]] = {
    BookingStatus.PENDING_CONFIRMATION: (SlotState.RESERVED, False),
    BookingStatus.UNCONFIRMED_NO_ANSWER: (SlotState.RESERVED, False),
    BookingStatus.CONTRADICTION_HOLD: (SlotState.RESERVED, False),
    BookingStatus.CLARIFICATION_PENDING: (SlotState.RESERVED, False),
    BookingStatus.ESCALATED_HUMAN: (SlotState.RESERVED, False),
    BookingStatus.DNC_HOLD: (SlotState.RESERVED, False),
    BookingStatus.CONFIRMED_DISPATCHABLE: (SlotState.DISPATCHABLE, True),
    BookingStatus.RESCHEDULED_DISPATCHABLE: (SlotState.DISPATCHABLE, True),
    BookingStatus.WAITLIST_PROMOTED_DISPATCHABLE: (SlotState.DISPATCHABLE, True),
    BookingStatus.CANCELLED: (SlotState.RELEASED, False),
}

ALLOWED_VISIT_TRANSITIONS: dict[BookingStatus, frozenset[BookingStatus]] = {
    BookingStatus.PENDING_CONFIRMATION: frozenset(
        {
            BookingStatus.PENDING_CONFIRMATION,
            BookingStatus.UNCONFIRMED_NO_ANSWER,
            BookingStatus.CLARIFICATION_PENDING,
            BookingStatus.CONTRADICTION_HOLD,
            BookingStatus.ESCALATED_HUMAN,
            BookingStatus.DNC_HOLD,
            BookingStatus.CONFIRMED_DISPATCHABLE,
            BookingStatus.RESCHEDULED_DISPATCHABLE,
            BookingStatus.CANCELLED,
        }
    ),
    BookingStatus.UNCONFIRMED_NO_ANSWER: frozenset(
        {
            BookingStatus.UNCONFIRMED_NO_ANSWER,
            BookingStatus.CLARIFICATION_PENDING,
            BookingStatus.CONTRADICTION_HOLD,
            BookingStatus.ESCALATED_HUMAN,
            BookingStatus.DNC_HOLD,
            BookingStatus.CONFIRMED_DISPATCHABLE,
            BookingStatus.RESCHEDULED_DISPATCHABLE,
            BookingStatus.CANCELLED,
        }
    ),
    BookingStatus.CLARIFICATION_PENDING: frozenset(
        {
            BookingStatus.CLARIFICATION_PENDING,
            BookingStatus.CONTRADICTION_HOLD,
            BookingStatus.ESCALATED_HUMAN,
            BookingStatus.DNC_HOLD,
            BookingStatus.CONFIRMED_DISPATCHABLE,
            BookingStatus.RESCHEDULED_DISPATCHABLE,
            BookingStatus.CANCELLED,
        }
    ),
    BookingStatus.CONTRADICTION_HOLD: frozenset(
        {
            BookingStatus.CONTRADICTION_HOLD,
            BookingStatus.ESCALATED_HUMAN,
            BookingStatus.DNC_HOLD,
            BookingStatus.CONFIRMED_DISPATCHABLE,
            BookingStatus.RESCHEDULED_DISPATCHABLE,
            BookingStatus.CANCELLED,
        }
    ),
    BookingStatus.ESCALATED_HUMAN: frozenset(
        {
            BookingStatus.ESCALATED_HUMAN,
            BookingStatus.DNC_HOLD,
            BookingStatus.CONFIRMED_DISPATCHABLE,
            BookingStatus.RESCHEDULED_DISPATCHABLE,
            BookingStatus.CANCELLED,
        }
    ),
    BookingStatus.DNC_HOLD: frozenset(
        {
            BookingStatus.DNC_HOLD,
            BookingStatus.ESCALATED_HUMAN,
            BookingStatus.CANCELLED,
        }
    ),
    BookingStatus.CONFIRMED_DISPATCHABLE: frozenset(
        {
            BookingStatus.CONFIRMED_DISPATCHABLE,
            BookingStatus.RESCHEDULED_DISPATCHABLE,
            BookingStatus.CANCELLED,
            BookingStatus.ESCALATED_HUMAN,
            BookingStatus.DNC_HOLD,
        }
    ),
    BookingStatus.RESCHEDULED_DISPATCHABLE: frozenset(
        {
            BookingStatus.RESCHEDULED_DISPATCHABLE,
            BookingStatus.CANCELLED,
            BookingStatus.ESCALATED_HUMAN,
            BookingStatus.DNC_HOLD,
        }
    ),
    BookingStatus.WAITLIST_PROMOTED_DISPATCHABLE: frozenset(
        {
            BookingStatus.WAITLIST_PROMOTED_DISPATCHABLE,
            BookingStatus.CANCELLED,
            BookingStatus.ESCALATED_HUMAN,
            BookingStatus.DNC_HOLD,
        }
    ),
    BookingStatus.CANCELLED: frozenset(),
}


def validate_transition(source: BookingStatus, target: BookingStatus) -> None:
    """Enforce the finite-state transition matrix (H02)."""
    if target not in ALLOWED_VISIT_TRANSITIONS[source]:
        raise InvalidTransitionError(
            f"Illegal booking status transition from {source.value!r} to {target.value!r}"
        )


# ---------------------------------------------------------------------------
# Domain exceptions (IMPLEMENTATION-CONTRACTS.md v2.0 error table)
# ---------------------------------------------------------------------------


class VoxRelayError(Exception):
    """Base domain error."""

    code: str = "internal_error"
    retryable: bool = False


class ContractError(VoxRelayError):
    code = "invalid_input"
    retryable = False


class UnknownTargetError(VoxRelayError):
    code = "not_found"
    retryable = False


class StaleVersionError(VoxRelayError):
    code = "stale_version"
    retryable = False


class IdempotencyConflictError(VoxRelayError):
    code = "key_reused"
    retryable = False


class InvalidTransitionError(VoxRelayError):
    code = "invalid_transition"
    retryable = False


class SlotConflictError(VoxRelayError):
    code = "slot_conflict"
    retryable = False


class OfferExpiredError(VoxRelayError):
    code = "stale_offer"
    retryable = False


class ResolutionConsumedError(VoxRelayError):
    code = "already_resolved"
    retryable = False


class ModelTimeoutError(VoxRelayError):
    code = "llm_failure"
    retryable = False


class ModelOutputError(VoxRelayError):
    code = "llm_failure"
    retryable = False


class RetrievalError(VoxRelayError):
    code = "retrieval_error"
    retryable = False


class PersistenceUnavailableError(VoxRelayError):
    code = "store_unavailable"
    retryable = True


class AuditRevisionConflictError(VoxRelayError):
    code = "audit_revision_conflict"
    retryable = False


# Compatibility aliases
NotFoundError = UnknownTargetError
OfferConflictError = OfferExpiredError


# ---------------------------------------------------------------------------
# Validation & fingerprint helpers
# ---------------------------------------------------------------------------


def _validate_single_line_reason(value: str) -> str:
    stripped = value.strip()
    if not stripped:
        raise ValueError("Reason must not be blank")
    if "\n" in value or "\r" in value:
        raise ValueError("Reason must be a single line without newlines")
    return stripped


def _validate_idempotency_key(value: str) -> str:
    if not IDEMPOTENCY_KEY_RE.match(value):
        raise ValueError("Idempotency key must be 1-128 printable non-whitespace ASCII characters")
    return value


def _require_aware_datetime(value: datetime, label: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{label} must be timezone-aware")
    return value


def compute_request_fingerprint(
    operation_type: str,
    target_id: UUID | str | None,
    payload: dict[str, Any],
) -> str:
    """Deterministic SHA-256 fingerprint for idempotency payload-mismatch checks (H04)."""
    canonical = json.dumps(
        {
            "operation_type": operation_type,
            "target_id": str(target_id) if target_id is not None else None,
            "payload": payload,
        },
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


# ---------------------------------------------------------------------------
# Shared strict frozen Pydantic models (IMPLEMENTATION-CONTRACTS.md v2.0)
# ---------------------------------------------------------------------------


class StrictModel(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", frozen=True)


class Attempt(StrictModel):
    visit_id: UUID
    expected_version: int = Field(..., gt=0)
    request_key: str

    @field_validator("request_key")
    @classmethod
    def _check_key(cls, v: str) -> str:
        return _validate_idempotency_key(v)


class Identity(StrictModel):
    visit_id: UUID
    customer_id: UUID
    call_id: UUID
    correlation_id: UUID
    thread_id: str = Field(..., min_length=1, max_length=256)
    service_date: date


class Turn(StrictModel):
    call_id: UUID
    turn_id: UUID
    kind: TurnKind
    value: str | None = None

    @model_validator(mode="after")
    def _check_kind_value(self) -> Turn:
        if self.kind == TurnKind.SILENCE:
            if self.value is not None:
                raise ValueError("Silence turn must have value=None")
            return self
        if self.value is None:
            raise ValueError(f"{self.kind.value} turn requires a non-null string value")
        if self.kind == TurnKind.KEYPAD:
            if not (1 <= len(self.value) <= 32):
                raise ValueError("Keypad turn value must be 1-32 characters")
        elif self.kind == TurnKind.TEXT:
            if not self.value.strip() or len(self.value) > 2000:
                raise ValueError("Text turn value must be 1-2,000 non-blank characters")
        return self


class Slot(StrictModel):
    technician_id: UUID
    start: datetime
    end: datetime

    @model_validator(mode="after")
    def _validate_ist_one_hour_slot(self) -> Slot:
        _require_aware_datetime(self.start, "Slot start")
        _require_aware_datetime(self.end, "Slot end")
        service_day = self.start.astimezone(IST).date()
        validate_ist_interval(service_day, self.start, self.end, require_one_hour=True)
        return self


class Snapshot(StrictModel):
    identity: Identity
    version: int = Field(..., gt=0)
    booking_status: BookingStatus
    slot: Slot
    do_not_call: bool
    language: Language
    appliance_type: str = Field(..., min_length=1, max_length=128)
    active_ticket: UUID | None = None


class DetailContext(StrictModel):
    key: Literal["1", "3", 1, 3]
    service_date: date
    original_start: datetime
    language: Language

    @field_validator("original_start")
    @classmethod
    def _check_aware(cls, v: datetime) -> datetime:
        return _require_aware_datetime(v, "original_start")


class DetailExtraction(StrictModel):
    """Exact 12-field structured extraction contract (Ch 6 & IMPLEMENTATION-CONTRACTS.md v2.0)."""

    appliance_type: str | None
    appliance_problem: str | None
    address_landmark: str | None
    preferred_slot_raw: str | None
    preferred_slot_iso: str | None
    intent_signal: Intent
    is_ambiguous_time: bool
    is_urgent_safety_hazard: bool
    opt_out_detected: bool
    hazard_type: str | None
    customer_question: str | None
    detected_language: Language

    @model_validator(mode="after")
    def _check_consistency(self) -> DetailExtraction:
        if self.is_ambiguous_time and self.preferred_slot_iso is not None:
            raise ValueError("Ambiguous time must leave preferred_slot_iso as null")
        if self.preferred_slot_iso is not None:
            parsed = datetime.fromisoformat(self.preferred_slot_iso)
            _require_aware_datetime(parsed, "preferred_slot_iso")
        if self.intent_signal == Intent.URGENT_SAFETY_HAZARD and not self.is_urgent_safety_hazard:
            raise ValueError("intent_signal='urgent_safety_hazard' requires is_urgent_safety_hazard=True")
        if self.hazard_type is not None and self.hazard_type.strip() and not self.is_urgent_safety_hazard:
            raise ValueError("Non-null hazard_type requires is_urgent_safety_hazard=True")
        if self.is_urgent_safety_hazard and self.intent_signal not in (
            Intent.URGENT_SAFETY_HAZARD,
            Intent.DO_NOT_CALL,
        ):
            raise ValueError(
                "is_urgent_safety_hazard=True must pair with intent_signal='urgent_safety_hazard' or 'do_not_call'"
            )
        if self.intent_signal == Intent.DO_NOT_CALL and not self.opt_out_detected:
            raise ValueError("intent_signal='do_not_call' requires opt_out_detected=True")
        return self


class Evidence(StrictModel):
    doc_id: str = Field(..., min_length=1, max_length=64)
    fact_id: str = Field(..., min_length=1, max_length=64)
    score: float
    supported: bool

    @field_validator("score")
    @classmethod
    def _check_finite(cls, v: float) -> float:
        if not math.isfinite(v):
            raise ValueError("Evidence score must be finite")
        return v


class Answer(StrictModel):
    text: str = Field(..., min_length=1, max_length=2000)
    citations: list[str]
    evidence: list[Evidence]
    abstained: bool

    @model_validator(mode="after")
    def _check_abstention_and_citations(self) -> Answer:
        retrieved_facts = {ev.fact_id for ev in self.evidence}
        for citation in self.citations:
            if citation not in retrieved_facts:
                raise ValueError(f"Citation {citation!r} must be present in retrieved evidence")
        if self.abstained:
            if self.citations:
                raise ValueError("Abstained answer must not carry price/fact citations")
            if _QUOTED_AMOUNT_RE.search(self.text):
                raise ValueError("Abstained answer must not quote a currency amount")
        return self


class Flags(StrictModel):
    hazard: bool
    opt_out: bool
    source: str = Field(..., min_length=1, max_length=128)


class Proposal(StrictModel):
    action: Action
    identity: Identity
    expected_version: int = Field(..., gt=0)
    source: ProposalSource
    reason: str
    slot: Slot | None = None
    evidence: list[str]
    flags: Flags

    @field_validator("reason")
    @classmethod
    def _check_reason(cls, v: str) -> str:
        return _validate_single_line_reason(v)


class Verdict(StrictModel):
    allowed: bool
    route: VerdictRoute
    code: str = Field(..., min_length=1, max_length=64)
    flags: Flags
    violations: list[str]


class DecisionResult(StrictModel):
    action: Action
    visit_id: UUID
    version: int = Field(..., gt=0)
    booking_status: BookingStatus
    slot: Slot
    dispatchable: bool
    reason: str

    @field_validator("reason")
    @classmethod
    def _check_reason(cls, v: str) -> str:
        return _validate_single_line_reason(v)


class TurnResult(StrictModel):
    call_id: UUID
    correlation_id: UUID
    status: CallStatus
    reply: str = Field(..., min_length=1, max_length=2000)
    extraction: DetailExtraction | None = None
    ticket_id: UUID | None = None
    offer_token: UUID | None = None
    audit_status: AuditStatus
    decision: DecisionResult | None = None


class OfferReply(StrictModel):
    offer_token: UUID
    accepted: bool


class Resolution(StrictModel):
    expected_version: int = Field(..., gt=0)
    action: Literal[
        Action.RETAIN_UNCONFIRMED,
        Action.CONFIRM_VISIT,
        Action.CANCEL_VISIT,
        Action.RESCHEDULE_VISIT,
    ]
    slot: Slot | None = None
    notes: str = Field(..., min_length=1, max_length=1000)
    evidence: str = Field(..., min_length=1, max_length=1000)

    @field_validator("notes", "evidence")
    @classmethod
    def _check_non_blank(cls, v: str) -> str:
        stripped = v.strip()
        if not stripped:
            raise ValueError("Field must not be blank")
        return stripped

    @model_validator(mode="after")
    def _check_slot_for_reschedule(self) -> Resolution:
        if self.action == Action.RESCHEDULE_VISIT and self.slot is None:
            raise ValueError("RESCHEDULE_VISIT resolution requires a concrete Slot")
        return self


class Error(StrictModel):
    code: str = Field(..., min_length=1, max_length=64)
    message: str = Field(..., min_length=1, max_length=500)
    retryable: bool
    correlation_id: UUID


# Compatibility alias
ErrorResponse = Error


class QueueEntry(StrictModel):
    waitlist_id: UUID
    customer_id: UUID
    service_date: date
    priority_rank: int = Field(..., gt=0)
    created_at: datetime
    preferred_start: datetime
    preferred_end: datetime
    appliance_type: str = Field(..., min_length=1, max_length=128)
    status: str = Field(..., min_length=1, max_length=32)
    offer_token: UUID | None = None
    offered_slot: Slot | None = None
    expires_at: datetime | None = None
    source_visit_id: UUID | None = None


class Ticket(StrictModel):
    escalation_id: UUID
    identity: Identity
    thread_id: str = Field(..., min_length=1, max_length=256)
    reason_code: EscalationReasonCode
    priority: Priority
    status: EscalationStatus
    version: int = Field(..., gt=0)


class DetailOutcome(StrictModel):
    extraction: DetailExtraction | None = None
    flags: Flags
    answer: Answer | None = None
    next_route: str = Field(..., min_length=1, max_length=64)
    missing_fields: list[str] = Field(default_factory=list)
    reason: str

    @field_validator("reason")
    @classmethod
    def _check_reason(cls, v: str) -> str:
        return _validate_single_line_reason(v)


class ScheduleRow(StrictModel):
    technician_id: UUID
    technician_name: str
    visit_id: UUID
    customer_id: UUID
    customer_name: str
    appliance_type: str
    start_ist: datetime
    end_ist: datetime
    slot_start_ist: str
    slot_end_ist: str
    booking_status: BookingStatus
    slot_state: SlotState
    is_dispatchable: bool
    decision_reason: str
    version: int = Field(..., gt=0)


class CommandData(StrictModel):
    """Typed operational repository command (IMPLEMENTATION-CONTRACTS.md v2.0, D22)."""

    operation_type: str = Field(..., min_length=1, max_length=64)
    idempotency_key: str
    request_fingerprint: str = Field(..., min_length=1, max_length=128)
    target_visit_id: UUID
    proposal: Proposal
    ticket_id: UUID | None = None
    waitlist_id: UUID | None = None
    offer_token: UUID | None = None
    accepted: bool | None = None
    target_status: BookingStatus | None = None
    appliance_problem: str | None = None
    address_landmark: str | None = None
    do_not_call_reason: str | None = None
    escalation_summary: str | None = None
    resolution_notes: str | None = None

    @field_validator("idempotency_key")
    @classmethod
    def _check_key(cls, v: str) -> str:
        return _validate_idempotency_key(v)

    @model_validator(mode="after")
    def _check_target_matches_proposal(self) -> CommandData:
        if self.proposal.action != Action.PROMOTE_WAITLIST and self.target_visit_id != self.proposal.identity.visit_id:
            raise ValueError("target_visit_id must match proposal.identity.visit_id")
        return self


class StoredResult(StrictModel):
    operation_type: str
    idempotency_key: str
    decision: DecisionResult
    audit_revision: int = Field(..., gt=0)
    ticket_id: UUID | None = None
    offer_token: UUID | None = None
    waitlist_id: UUID | None = None
    freed_slot: Slot | None = None
    escalation_status: EscalationStatus | None = None
    replayed: bool = False
    outcome_status: str = "committed"


# ---------------------------------------------------------------------------
# MongoDB audit contracts (Ch 13, 03-MONGODB.md, D23)
# ---------------------------------------------------------------------------


class TranscriptEntry(StrictModel):
    turn_id: str
    speaker: str
    instant: datetime
    language: str | None = None
    text: str | None = None
    keypad: str | None = None


class DecisionHistoryEntry(StrictModel):
    event_id: str
    action: str
    reason: str
    instant: datetime


class AgentDecisionLog(StrictModel):
    action: str
    sent_to_human: bool
    one_line_reason: str

    @field_validator("one_line_reason")
    @classmethod
    def _check_reason(cls, v: str) -> str:
        return _validate_single_line_reason(v)


class HumanEscalationContext(StrictModel):
    escalation_id: UUID
    thread_id: str
    reason_code: str
    priority: str
    status: str
    resolution_action: str | None = None
    resolved_at: datetime | None = None


class AuditSnapshot(StrictModel):
    audit_revision: int = Field(..., gt=0)
    correlation_id: UUID
    call_id: UUID
    visit_id: UUID
    customer_id: UUID
    service_date: date
    timezone: str = "Asia/Kolkata"
    transcript: list[TranscriptEntry]
    extracted_json: DetailExtraction | None = None
    llm_invoked: bool = False
    extraction_source: str = "deterministic"
    rag_evidence: list[dict[str, Any]] = Field(default_factory=list)
    rag_abstained: bool = False
    trustguard_checks: dict[str, Any] = Field(default_factory=dict)
    agent_decision_log: AgentDecisionLog
    decision_history: list[DecisionHistoryEntry] = Field(default_factory=list)
    human_escalation_context: HumanEscalationContext | None = None
    created_at: datetime
    updated_at: datetime


class ReplaySummary(StrictModel):
    acknowledged: int = Field(..., ge=0)
    retained: int = Field(..., ge=0)
    failed: int = Field(..., ge=0)


class HumanCase(StrictModel):
    correlation_id: UUID
    visit_id: UUID
    escalation_id: UUID | None = None
    priority: str | None = None
    status: str | None = None
    reason: str
    created_at: datetime

    @property
    def one_line_reason(self) -> str:
        return self.reason


# ---------------------------------------------------------------------------
# LangGraph Shared State TypedDict (IMPLEMENTATION-CONTRACTS.md v2.0 §Graph state)
# ---------------------------------------------------------------------------


class _VoxRelayRequiredState(TypedDict):
    visit_id: str
    customer_id: str
    call_id: str
    correlation_id: str
    thread_id: str
    idempotency_key: str
    expected_version: int
    service_date: str
    current_visit_status: str
    current_slot: dict[str, Any]
    preferred_language: str
    do_not_call: bool


class VoxRelayState(_VoxRelayRequiredState, total=False):
    turn: dict[str, Any] | None
    ivr_outcome: str | None
    reply_message: str | None
    redacted_text: str | None
    extracted_detail: dict[str, Any] | None
    extraction_source: str | None
    rag_evidence: list[dict[str, Any]]
    rag_answer: str | None
    rag_abstained: bool
    verdict: dict[str, Any] | None
    proposal: dict[str, Any] | None
    result: dict[str, Any] | None
    escalation_id: str | None
    human_resolution: dict[str, Any] | None
    audit_status: str | None
    attempts: int
    status: str

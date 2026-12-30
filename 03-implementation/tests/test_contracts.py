"""Shared strict contract conformance tests (CP1 I11 — IMPLEMENTATION-CONTRACTS.md v2.0)."""

from __future__ import annotations

import uuid
from datetime import UTC, date, datetime, timedelta

import pytest
from pydantic import ValidationError

from voxrelay.clock import IST
from voxrelay.contracts import (
    ALLOWED_VISIT_TRANSITIONS,
    BOOKING_STATUS_TO_SLOT_STATE,
    IVR_PROMPT_EXACT,
    Action,
    Answer,
    Attempt,
    AuditRevisionConflictError,
    AuditStatus,
    BookingStatus,
    CallStatus,
    CommandData,
    ContractError,
    DecisionResult,
    DetailContext,
    DetailExtraction,
    DetailOutcome,
    Error,
    EscalationReasonCode,
    EscalationStatus,
    Evidence,
    Flags,
    HumanCase,
    IdempotencyConflictError,
    Identity,
    Intent,
    InvalidTransitionError,
    Language,
    ModelOutputError,
    ModelTimeoutError,
    OfferExpiredError,
    OfferReply,
    PersistenceUnavailableError,
    Priority,
    Proposal,
    ProposalSource,
    QueueEntry,
    Resolution,
    ResolutionConsumedError,
    RetrievalError,
    Slot,
    SlotConflictError,
    SlotState,
    Snapshot,
    StaleVersionError,
    Ticket,
    Turn,
    TurnKind,
    TurnResult,
    UnknownTargetError,
    Verdict,
    VerdictRoute,
    VoxRelayState,
    compute_request_fingerprint,
    validate_transition,
)

TECH_ID = uuid.UUID("11111111-0000-4000-8000-000000000001")
CUST_ID = uuid.UUID("22222222-0000-4000-8000-000000000001")
VISIT_ID = uuid.UUID("33333333-0000-4000-8000-000000000001")


def _sample_identity() -> Identity:
    call_id = uuid.uuid4()
    return Identity(
        visit_id=VISIT_ID,
        customer_id=CUST_ID,
        call_id=call_id,
        correlation_id=uuid.uuid4(),
        thread_id=f"visit:{VISIT_ID}:call:{call_id}",
        service_date=date(2026, 12, 30),
    )


def test_ivr_prompt_exact_u2019_literal() -> None:
    """Exact IVR prompt must use UTF-8 right single quotation mark U+2019 (L02)."""
    assert IVR_PROMPT_EXACT == "Press 1 to confirm tomorrow\u2019s visit, 2 to cancel, 3 to reschedule."
    assert "'" not in IVR_PROMPT_EXACT
    assert "\u2019" in IVR_PROMPT_EXACT


def test_slot_strict_frozen_validation() -> None:
    """Slot enforces aware timestamps, 1-hour duration, 08:00-20:00 IST, extra=forbid, and frozen=True."""
    start = datetime(2026, 12, 30, 9, 0, tzinfo=IST)
    end = start + timedelta(hours=1)
    slot = Slot(technician_id=TECH_ID, start=start, end=end)
    assert slot.technician_id == TECH_ID

    # Frozen immutability required by IMPLEMENTATION-CONTRACTS.md v2.0
    with pytest.raises(ValidationError):
        slot.technician_id = uuid.uuid4()  # type: ignore[misc]

    parsed = Slot.model_validate_json(slot.model_dump_json())
    assert parsed == slot

    with pytest.raises(ValidationError):
        Slot(technician_id=TECH_ID, start=datetime(2026, 12, 30, 9, 0), end=datetime(2026, 12, 30, 10, 0))

    with pytest.raises(ValidationError):
        Slot(technician_id=TECH_ID, start=start, end=start + timedelta(hours=2))

    with pytest.raises(ValidationError):
        Slot.model_validate(
            {"technician_id": TECH_ID, "start": start, "end": end, "extra_field": 1}
        )


def test_detail_extraction_twelve_fields_and_consistency() -> None:
    """DetailExtraction defines exact 12 fields and enforces ambiguity, ISO offset, hazard, and DNC rules."""
    assert len(DetailExtraction.model_fields) == 12

    valid = DetailExtraction(
        appliance_type="washer",
        appliance_problem="leaks",
        address_landmark="Lake Gate",
        preferred_slot_raw="Tomorrow at 9 AM",
        preferred_slot_iso="2026-12-30T09:00:00+05:30",
        intent_signal=Intent.CONFIRM_CONSISTENT,
        is_ambiguous_time=False,
        is_urgent_safety_hazard=False,
        opt_out_detected=False,
        hazard_type=None,
        customer_question=None,
        detected_language=Language.EN,
    )
    assert valid.detected_language == Language.EN

    # Combined hazard + DNC opt-out is valid (ADV-01)
    combined = DetailExtraction(
        appliance_type="ac",
        appliance_problem="burning smell",
        address_landmark=None,
        preferred_slot_raw=None,
        preferred_slot_iso=None,
        intent_signal=Intent.URGENT_SAFETY_HAZARD,
        is_ambiguous_time=False,
        is_urgent_safety_hazard=True,
        opt_out_detected=True,
        hazard_type="burning_smell",
        customer_question=None,
        detected_language=Language.HI,
    )
    assert combined.is_urgent_safety_hazard is True and combined.opt_out_detected is True

    # Ambiguous time cannot have ISO value
    with pytest.raises(ValidationError):
        DetailExtraction(
            appliance_type="washer",
            appliance_problem="leaks",
            address_landmark="Lake Gate",
            preferred_slot_raw="sometime after lunch",
            preferred_slot_iso="2026-12-30T14:00:00+05:30",
            intent_signal=Intent.RESCHEDULE_REQUEST,
            is_ambiguous_time=True,
            is_urgent_safety_hazard=False,
            opt_out_detected=False,
            hazard_type=None,
            customer_question=None,
            detected_language=Language.EN,
        )

    # Naive ISO rejected
    with pytest.raises(ValidationError):
        DetailExtraction(
            appliance_type="washer",
            appliance_problem=None,
            address_landmark=None,
            preferred_slot_raw=None,
            preferred_slot_iso="2026-12-30T09:00:00",
            intent_signal=Intent.UNCLEAR,
            is_ambiguous_time=False,
            is_urgent_safety_hazard=False,
            opt_out_detected=False,
            hazard_type=None,
            customer_question=None,
            detected_language=Language.EN,
        )

    # Hazard intent with is_urgent_safety_hazard=False rejected
    with pytest.raises(ValidationError):
        DetailExtraction(
            appliance_type="ac",
            appliance_problem="smoke",
            address_landmark=None,
            preferred_slot_raw=None,
            preferred_slot_iso=None,
            intent_signal=Intent.URGENT_SAFETY_HAZARD,
            is_ambiguous_time=False,
            is_urgent_safety_hazard=False,
            opt_out_detected=False,
            hazard_type="smoke",
            customer_question=None,
            detected_language=Language.EN,
        )

    # is_urgent_safety_hazard=True with confirm_consistent rejected
    with pytest.raises(ValidationError):
        DetailExtraction(
            appliance_type="ac",
            appliance_problem="smoke",
            address_landmark=None,
            preferred_slot_raw=None,
            preferred_slot_iso=None,
            intent_signal=Intent.CONFIRM_CONSISTENT,
            is_ambiguous_time=False,
            is_urgent_safety_hazard=True,
            opt_out_detected=False,
            hazard_type="smoke",
            customer_question=None,
            detected_language=Language.EN,
        )

    # do_not_call intent requires opt_out_detected=True
    with pytest.raises(ValidationError):
        DetailExtraction(
            appliance_type=None,
            appliance_problem=None,
            address_landmark=None,
            preferred_slot_raw=None,
            preferred_slot_iso=None,
            intent_signal=Intent.DO_NOT_CALL,
            is_ambiguous_time=False,
            is_urgent_safety_hazard=False,
            opt_out_detected=False,
            hazard_type=None,
            customer_question=None,
            detected_language=Language.EN,
        )


def test_turn_attempt_answer_resolution_and_fingerprint() -> None:
    """Validate Turn bounds, Attempt.request_key, Answer abstention, Resolution, and fingerprints."""
    call_id, turn_id = uuid.uuid4(), uuid.uuid4()
    assert Turn(call_id=call_id, turn_id=turn_id, kind=TurnKind.SILENCE, value=None).value is None
    assert Turn(call_id=call_id, turn_id=turn_id, kind=TurnKind.KEYPAD, value="7").value == "7"
    assert Turn(call_id=call_id, turn_id=turn_id, kind=TurnKind.TEXT, value="Water leaks").value == "Water leaks"

    with pytest.raises(ValidationError):
        Turn(call_id=call_id, turn_id=turn_id, kind=TurnKind.SILENCE, value="7")
    with pytest.raises(ValidationError):
        Turn(call_id=call_id, turn_id=turn_id, kind=TurnKind.KEYPAD, value=None)
    with pytest.raises(ValidationError):
        Turn(call_id=call_id, turn_id=turn_id, kind=TurnKind.KEYPAD, value="")
    with pytest.raises(ValidationError):
        Turn(call_id=call_id, turn_id=turn_id, kind=TurnKind.KEYPAD, value="1" * 33)
    with pytest.raises(ValidationError):
        Turn(call_id=call_id, turn_id=turn_id, kind=TurnKind.TEXT, value="   ")
    with pytest.raises(ValidationError):
        Turn(call_id=call_id, turn_id=turn_id, kind=TurnKind.TEXT, value="a" * 2001)

    with pytest.raises(ValidationError):
        Attempt(visit_id=VISIT_ID, expected_version=0, request_key="ok")
    with pytest.raises(ValidationError):
        Attempt(visit_id=VISIT_ID, expected_version=1, request_key="bad key with spaces")

    with pytest.raises(ValidationError):
        Evidence(doc_id="P01", score=float("nan"), fact_id="P01", supported=True)

    # Answer validates citations in evidence and forbids quoted amounts on abstention
    ev = Evidence(doc_id="P01", fact_id="P01", score=0.92, supported=True)
    ans_ok = Answer(text="AC inspection fee is INR 350.", citations=["P01"], evidence=[ev], abstained=False)
    assert ans_ok.citations == ["P01"]
    with pytest.raises(ValidationError):
        Answer(text="AC inspection fee is INR 350.", citations=["P99"], evidence=[ev], abstained=False)
    with pytest.raises(ValidationError):
        Answer(text="I don't know, maybe Rs. 500.", citations=[], evidence=[], abstained=True)

    with pytest.raises(ValidationError):
        Resolution(
            expected_version=2,
            action=Action.RESCHEDULE_VISIT,
            slot=None,
            notes="Need slot",
            evidence="Human note",
        )
    with pytest.raises(ValidationError):
        Resolution(
            expected_version=2,
            action=Action.CONFIRM_VISIT,
            slot=None,
            notes="ok",
            evidence="   ",
        )

    ident = _sample_identity()
    with pytest.raises(ValidationError):
        Proposal(
            action=Action.CONFIRM_VISIT,
            identity=ident,
            expected_version=1,
            source=ProposalSource.CUSTOMER,
            reason="Line 1\nLine 2",
            slot=None,
            evidence=["ok"],
            flags=Flags(hazard=False, opt_out=False, source="local"),
        )

    fp1 = compute_request_fingerprint("confirm", VISIT_ID, {"b": 2, "a": 1})
    fp2 = compute_request_fingerprint("confirm", VISIT_ID, {"a": 1, "b": 2})
    fp3 = compute_request_fingerprint("confirm", VISIT_ID, {"a": 1, "b": 3})
    assert fp1 == fp2 and fp1 != fp3


def test_v2_shared_models_exceptions_and_graph_state() -> None:
    """Verify all IMPLEMENTATION-CONTRACTS.md v2.0 models, exceptions, and VoxRelayState TypedDict."""
    ident = _sample_identity()
    slot = Slot(
        technician_id=TECH_ID,
        start=datetime(2026, 12, 30, 9, 0, tzinfo=IST),
        end=datetime(2026, 12, 30, 10, 0, tzinfo=IST),
    )
    snap = Snapshot(
        identity=ident,
        version=1,
        booking_status=BookingStatus.PENDING_CONFIRMATION,
        slot=slot,
        do_not_call=False,
        language=Language.EN,
        appliance_type="washer",
        active_ticket=None,
    )
    assert snap.identity.visit_id == VISIT_ID

    ctx = DetailContext(
        key="1",
        service_date=date(2026, 12, 30),
        original_start=slot.start,
        language=Language.HI,
    )
    assert ctx.key == "1"
    with pytest.raises(ValidationError):
        DetailContext(
            key="2",  # type: ignore[arg-type]
            service_date=date(2026, 12, 30),
            original_start=slot.start,
            language=Language.EN,
        )

    flags = Flags(hazard=False, opt_out=False, source="local")
    verdict = Verdict(allowed=True, route=VerdictRoute.PROCEED, code="ok", flags=flags, violations=[])
    assert verdict.allowed is True

    prop = Proposal(
        action=Action.CONFIRM_VISIT,
        identity=ident,
        expected_version=1,
        source=ProposalSource.CUSTOMER,
        reason="Confirmed slot with complete details.",
        slot=slot,
        evidence=["confirmed_key_1"],
        flags=flags,
    )
    cmd = CommandData(
        operation_type="confirm_visit",
        idempotency_key="k:confirm:1",
        request_fingerprint="a" * 64,
        target_visit_id=VISIT_ID,
        proposal=prop,
    )
    assert cmd.target_visit_id == VISIT_ID

    dec = DecisionResult(
        action=Action.CONFIRM_VISIT,
        visit_id=VISIT_ID,
        version=2,
        booking_status=BookingStatus.CONFIRMED_DISPATCHABLE,
        slot=slot,
        dispatchable=True,
        reason="Confirmed slot.",
    )
    tr = TurnResult(
        call_id=ident.call_id,
        correlation_id=ident.correlation_id,
        status=CallStatus.COMPLETE,
        reply="Confirmed.",
        audit_status=AuditStatus.ACKNOWLEDGED,
        decision=dec,
    )
    assert tr.status == CallStatus.COMPLETE

    offer = OfferReply(offer_token=uuid.uuid4(), accepted=True)
    assert offer.accepted is True

    err = Error(code="stale_version", message="Reload the visit.", retryable=False, correlation_id=ident.correlation_id)
    assert err.code == "stale_version"

    qe = QueueEntry(
        waitlist_id=uuid.uuid4(),
        customer_id=CUST_ID,
        service_date=date(2026, 12, 30),
        priority_rank=1,
        created_at=datetime(2026, 12, 29, 10, 0, tzinfo=UTC),
        preferred_start=datetime(2026, 12, 30, 9, 0, tzinfo=IST),
        preferred_end=datetime(2026, 12, 30, 17, 0, tzinfo=IST),
        appliance_type="ac",
        status="waiting",
    )
    assert qe.priority_rank == 1

    ticket = Ticket(
        escalation_id=uuid.uuid4(),
        identity=ident,
        thread_id=ident.thread_id,
        reason_code=EscalationReasonCode.AMBIGUOUS_TIME,
        priority=Priority.NORMAL,
        status=EscalationStatus.OPEN,
        version=2,
    )
    assert ticket.status == EscalationStatus.OPEN

    outcome = DetailOutcome(flags=flags, next_route="decision", reason="Complete details received.")
    assert outcome.next_route == "decision"

    hc = HumanCase(
        correlation_id=ident.correlation_id,
        visit_id=VISIT_ID,
        reason="Urgent hazard.",
        created_at=datetime(2026, 12, 29, 10, 0, tzinfo=UTC),
    )
    assert hc.reason == "Urgent hazard."

    # Verify all 12 spec exceptions + audit conflict exist with exact codes
    expected_codes = {
        ContractError: "invalid_input",
        UnknownTargetError: "not_found",
        StaleVersionError: "stale_version",
        IdempotencyConflictError: "key_reused",
        InvalidTransitionError: "invalid_transition",
        SlotConflictError: "slot_conflict",
        OfferExpiredError: "stale_offer",
        ResolutionConsumedError: "already_resolved",
        ModelTimeoutError: "llm_failure",
        ModelOutputError: "llm_failure",
        RetrievalError: "retrieval_error",
        PersistenceUnavailableError: "store_unavailable",
        AuditRevisionConflictError: "audit_revision_conflict",
    }
    for exc_cls, code in expected_codes.items():
        assert exc_cls.code == code

    # Verify VoxRelayState required & optional keys match IMPLEMENTATION-CONTRACTS.md
    assert {
        "visit_id",
        "customer_id",
        "call_id",
        "correlation_id",
        "thread_id",
        "idempotency_key",
        "expected_version",
        "service_date",
        "current_visit_status",
        "current_slot",
        "preferred_language",
        "do_not_call",
    } <= VoxRelayState.__required_keys__
    assert {
        "turn",
        "ivr_outcome",
        "reply_message",
        "redacted_text",
        "extracted_detail",
        "extraction_source",
        "rag_evidence",
        "rag_answer",
        "rag_abstained",
        "verdict",
        "proposal",
        "result",
        "escalation_id",
        "human_resolution",
        "audit_status",
        "attempts",
        "status",
    } <= VoxRelayState.__optional_keys__


def test_booking_status_mapping_and_transition_matrix() -> None:
    """Every BookingStatus maps to an exact SlotState and cancelled is strictly terminal (H02)."""
    assert len(BOOKING_STATUS_TO_SLOT_STATE) == 10
    for status, (slot_state, dispatchable) in BOOKING_STATUS_TO_SLOT_STATE.items():
        if dispatchable:
            assert slot_state == SlotState.DISPATCHABLE
        elif status == BookingStatus.CANCELLED:
            assert slot_state == SlotState.RELEASED
        else:
            assert slot_state == SlotState.RESERVED

    assert ALLOWED_VISIT_TRANSITIONS[BookingStatus.CANCELLED] == frozenset()
    with pytest.raises(InvalidTransitionError):
        validate_transition(BookingStatus.CANCELLED, BookingStatus.CONFIRMED_DISPATCHABLE)
    validate_transition(BookingStatus.PENDING_CONFIRMATION, BookingStatus.CONFIRMED_DISPATCHABLE)

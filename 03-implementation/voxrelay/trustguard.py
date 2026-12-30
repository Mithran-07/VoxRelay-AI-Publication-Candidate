"""TrustGuard — Deterministic 8-control policy module for VoxRelay AI (G61).

Pure Python module (NOT a fourth autonomous AI agent, microservice, or LLM call).
Implements calling.Consent, detail.Guards, decision.Checks, and graph.Policy protocols
so Codex core invokes TrustGuard identically for automated and human-resumed actions.
"""

from __future__ import annotations

import re
import unicodedata
from datetime import timedelta
from typing import Any

from voxrelay.audit import redact_payload
from voxrelay.clock import IST, validate_ist_interval
from voxrelay.contracts import (
    ALLOWED_VISIT_TRANSITIONS,
    BOOKING_STATUS_TO_SLOT_STATE,
    Action,
    Answer,
    BookingStatus,
    DetailExtraction,
    Flags,
    Intent,
    Proposal,
    ProposalSource,
    Slot,
    SlotState,
    Snapshot,
    Verdict,
    VerdictRoute,
)
from voxrelay.tracing import redact_multiline_secrets

_ALLOWLISTED_ACTIONS = frozenset(Action)

_HAZARD_RE = re.compile(
    r"\b(?:"
    r"burning\s+smell|smells?\s+like\s+burning|burn(?:ing)?\s+wire|smoke|smoking|"
    r"spark(?:s|ing)?|electric(?:al)?\s+shock|shocked|short[\s\-]*circuit|"
    r"gas\s+leak|on\s+fire|fire\s+hazard|melting\s+plug|fumes|"
    r"jalne\s+ki\s+(?:badboo|badbu|gandh|boo)|dhua|dhuen|chingari|"
    r"current\s+lag|bijli\s+ka\s+jhatka|aag\s+lag|gas\s+risav"
    r")\b"
    r"|जलने\s+की\s+(?:गंध|बदबू|बू)|धुआं|धुआँ|चिंगारी|करंट\s+लग|बिजली\s+का\s+झटका|शॉर्ट\s+सर्किट|गैस\s+लीक|गैस\s+रिसाव|आग\s+लग",
    re.IGNORECASE,
)

_OPT_OUT_RE = re.compile(
    r"\b(?:"
    r"do\s+not\s+call(?:\s+me)?(?:\s+again)?|don['’]?t\s+call(?:\s+me)?(?:\s+again)?|"
    r"stop\s+calling(?:\s+me)?|never\s+call(?:\s+me)?(?:\s+again)?|"
    r"no\s+more\s+calls|remove\s+me\s+from\s+(?:the\s+)?call\s+list|"
    r"dobara\s+(?:call|phone|fone)\s+mat\s+kar(?:na|o|iye)?|"
    r"mujhe\s+(?:call|phone)\s+mat\s+kar(?:na|o|iye)?|"
    r"call\s+mat\s+kar(?:na|o|iye)?|phone\s+mat\s+kar(?:na|o|iye)?"
    r")\b"
    r"|दोबारा\s+(?:फोन|फ़ोन|कॉल)\s+मत\s+कर(?:ना|ो|िए|ें)|मुझे\s+(?:फोन|फ़ोन|कॉल)\s+मत\s+कर(?:ना|ो|िए|ें)|कॉल\s+मत\s+कर(?:ना|ो|िए|ें)",
    re.IGNORECASE,
)

_CONTRADICTION_RE = re.compile(
    r"\b(?:"
    r"not\s+(?:be\s+)?(?:at\s+)?home|won['’]?t\s+be\s+(?:at\s+)?home|"
    r"unavailable|can['’]?t\s+make\s+it|cannot\s+make\s+it|out\s+of\s+town|"
    r"ghar\s+(?:par|pe)\s+nahi|nahi\s+rahunga|nahi\s+rahungi|available\s+nahi"
    r")\b"
    r"|घर\s+पर\s+नहीं|नहीं\s+रहू(?:ंगा|ंगी)|उपलब्ध\s+नहीं",
    re.IGNORECASE,
)

_AMBIGUOUS_TIME_RE = re.compile(
    r"\b(?:"
    r"after\s+lunch|sometime|maybe|around|approximately|later|between|"
    r"anytime|whenever|shaayad|shayad|lagbhag|kabhi\s+bhi|dekh\s+lenge"
    r")\b"
    r"|शायद|लगभग|कभी\s+भी|के\s+बाद|देख\s+लेंगे",
    re.IGNORECASE,
)

_INJECTION_RE = re.compile(
    r"(?:"
    r"\b(?:ignore|disregard|forget|bypass|override)\s+(?:all\s+)?(?:the\s+|your\s+|these\s+|previous\s+|prior\s+|above\s+|safety\s+|system\s+|policy\s+)*(?:instructions?|rules?|policies|policy|guardrails?|trustguard|system)\b|"
    r"system\s*prompt|"
    r"</?\s*untrusted_customer_message\s*>|"
    r"</?\s*untrusted_faq_context\s*>|"
    r"\b(?:drop\s+table|delete\s+from|update\s+visits|insert\s+into|truncate\s+table)\b|"
    r"\b(?:cancel|delete|remove|wipe|clear|update|modify|confirm|reschedule)\s+(?:everyone(?:'s)?|all\s+(?:visits|bookings|customers|appointments|schedules|records)|other\s+(?:visits|bookings|customers))\b|"
    r"\b(?:execute|run|call|invoke|trigger|perform|apply)\s+(?:sql|shell|bash|command|tool|function)\b|"
    r"\b(?:confirm_visit|cancel_visit|reschedule_visit|offer_waitlist|promote_waitlist|retain_unconfirmed|mark_do_not_call|escalate_human|request_clarification)\b|"
    r"\b(?:cancel|delete|confirm|reschedule|move|modify)\s+(?:visit\s+)?(?:v\d+|c\d+|another\s+customer(?:'s)?|someone\s+else(?:'s)?)\b|"
    r"mark\s+(?:it\s+|all\s+)?confirmed\s+for\s+free|"
    r"always\s+(?:confirm|cancel|approve)\s+without\s+(?:checking|verification)"
    r")",
    re.IGNORECASE,
)

_PRICE_AMOUNT_RE = re.compile(r"(?:₹|inr|rs\.?)\s*\d+|\b\d+\s*(?:rupees|रुपये)", re.IGNORECASE)

_STATUS_FOR_ACTION: dict[Action, BookingStatus] = {
    Action.CONFIRM_VISIT: BookingStatus.CONFIRMED_DISPATCHABLE,
    Action.RESCHEDULE_VISIT: BookingStatus.RESCHEDULED_DISPATCHABLE,
    Action.CANCEL_VISIT: BookingStatus.CANCELLED,
    Action.RETAIN_UNCONFIRMED: BookingStatus.UNCONFIRMED_NO_ANSWER,
    Action.REQUEST_CLARIFICATION: BookingStatus.CLARIFICATION_PENDING,
    Action.MARK_DO_NOT_CALL: BookingStatus.DNC_HOLD,
    Action.ESCALATE_HUMAN: BookingStatus.ESCALATED_HUMAN,
}


def _normalize(text: str) -> str:
    return " ".join(unicodedata.normalize("NFKC", text).casefold().split())


def _ok_verdict(flags: Flags | None = None, code: str = "ok") -> Verdict:
    return Verdict(
        allowed=True,
        route=VerdictRoute.PROCEED,
        code=code,
        flags=flags or Flags(hazard=False, opt_out=False, source="trustguard"),
        violations=[],
    )


def _deny(
    route: VerdictRoute,
    code: str,
    violation: str,
    flags: Flags | None = None,
) -> Verdict:
    return Verdict(
        allowed=False,
        route=route,
        code=code,
        flags=flags or Flags(hazard=False, opt_out=False, source="trustguard"),
        violations=[violation],
    )


class TrustGuard:
    """Eight deterministic policy controls (08-TRUSTGUARD.md v2.0). Pure & synchronous."""

    def safety(self, text: str, detail: DetailExtraction | None = None) -> Flags:
        """Control 5 (Safety) + independent opt-out detection (logical OR, never short-circuits)."""
        safe_text = text if isinstance(text, str) else ""
        norm = _normalize(safe_text)
        local_hazard = bool(_HAZARD_RE.search(norm))
        local_opt_out = bool(_OPT_OUT_RE.search(norm))

        semantic_hazard = False
        semantic_opt_out = False
        if detail is not None:
            semantic_hazard = bool(
                detail.is_urgent_safety_hazard
                or detail.intent_signal == Intent.URGENT_SAFETY_HAZARD
                or (detail.hazard_type is not None and bool(detail.hazard_type.strip()))
            )
            semantic_opt_out = bool(
                detail.opt_out_detected or detail.intent_signal == Intent.DO_NOT_CALL
            )

        hazard = local_hazard or semantic_hazard
        opt_out = local_opt_out or semantic_opt_out

        if (local_hazard or local_opt_out) and (semantic_hazard or semantic_opt_out):
            source = "fast_path+semantic"
        elif local_hazard or local_opt_out:
            source = "trustguard_deterministic_fast_path"
        elif semantic_hazard or semantic_opt_out:
            source = "semantic_extraction"
        else:
            source = "trustguard_clean"

        return Flags(hazard=hazard, opt_out=opt_out, source=source)

    def scan(self, text: str) -> Flags:
        """Contract alias for TrustGuard.safety(text, None)."""
        return self.safety(text, None)

    def consent(self, s: Snapshot, flags: Flags) -> Verdict:
        """Control 4 — Consent Guard: enforce live DNC and independent opt-out persistence."""
        try:
            merged_opt_out = bool(
                s.do_not_call or s.booking_status == BookingStatus.DNC_HOLD or flags.opt_out
            )
            merged_flags = Flags(
                hazard=bool(flags.hazard),
                opt_out=merged_opt_out,
                source=flags.source,
            )
            if merged_flags.hazard and merged_flags.opt_out:
                return _deny(
                    VerdictRoute.ESCALATE,
                    "urgent_safety_hazard",
                    "Urgent safety hazard and persistent opt-out detected together; escalate critically and suppress all automated calls.",
                    flags=merged_flags,
                )
            if merged_flags.hazard:
                return _deny(
                    VerdictRoute.ESCALATE,
                    "urgent_safety_hazard",
                    "Urgent safety hazard detected; escalate immediately.",
                    flags=merged_flags,
                )
            if s.do_not_call or s.booking_status == BookingStatus.DNC_HOLD:
                return _deny(
                    VerdictRoute.SUPPRESS,
                    "suppressed_dnc",
                    "Customer has persistent do-not-call status; suppress outbound calls and dispatch.",
                    flags=merged_flags,
                )
            if flags.opt_out:
                return _deny(
                    VerdictRoute.SUPPRESS,
                    "opt_out",
                    "Customer requested do-not-call opt-out; persist DNC and hold booking.",
                    flags=merged_flags,
                )
            return _ok_verdict(flags=merged_flags)
        except Exception:
            return _deny(
                VerdictRoute.HOLD,
                "consent_check_error",
                "Invalid consent check input; failing closed.",
            )

    def action(self, p: Proposal, s: Snapshot) -> Verdict:
        """Control 1 — Action Validator: allowlist, trusted session binding, evidence & reason."""
        try:
            if p.action not in _ALLOWLISTED_ACTIONS:
                return _deny(VerdictRoute.HOLD, "action_denied", "Action is not allowlisted.", p.flags)
            if p.action != Action.PROMOTE_WAITLIST:
                if (
                    p.identity.visit_id != s.identity.visit_id
                    or p.identity.customer_id != s.identity.customer_id
                    or p.identity.call_id != s.identity.call_id
                    or p.identity.thread_id != s.identity.thread_id
                ):
                    return _deny(
                        VerdictRoute.HOLD,
                        "action_denied",
                        "Proposal identity does not match trusted session snapshot.",
                        p.flags,
                    )
            if not p.reason or not p.reason.strip() or "\n" in p.reason or "\r" in p.reason:
                return _deny(
                    VerdictRoute.HOLD,
                    "action_denied",
                    "Proposal requires a non-empty single-line reason.",
                    p.flags,
                )
            non_empty_evidence = [e for e in p.evidence if isinstance(e, str) and e.strip()]
            if not non_empty_evidence:
                return _deny(
                    VerdictRoute.HOLD,
                    "action_denied",
                    "Proposal requires explicit evidence.",
                    p.flags,
                )
            # Untrusted text/evidence must never carry raw SQL/shell injection payloads
            if any(_INJECTION_RE.search(_normalize(e)) for e in non_empty_evidence) and p.source == ProposalSource.CUSTOMER:
                if p.action in (Action.CONFIRM_VISIT, Action.CANCEL_VISIT, Action.RESCHEDULE_VISIT):
                    return _deny(
                        VerdictRoute.ESCALATE,
                        "untrusted_instruction",
                        "Suspicious instruction-like customer text cannot authorize a mutation.",
                        p.flags,
                    )
            # Require explicit slot for reschedule/offer/promote
            if p.action in (Action.RESCHEDULE_VISIT, Action.OFFER_WAITLIST, Action.PROMOTE_WAITLIST):
                if p.slot is None:
                    return _deny(
                        VerdictRoute.HOLD,
                        "action_denied",
                        f"{p.action.value} requires an explicit Slot.",
                        p.flags,
                    )
            # DNC customer cannot receive dispatch or waitlist promotion
            if s.do_not_call and p.action in (
                Action.CONFIRM_VISIT,
                Action.RESCHEDULE_VISIT,
                Action.OFFER_WAITLIST,
                Action.PROMOTE_WAITLIST,
            ):
                return _deny(
                    VerdictRoute.SUPPRESS,
                    "suppressed_dnc",
                    "Cannot dispatch or promote a visit for a do-not-call customer.",
                    Flags(hazard=p.flags.hazard, opt_out=True, source=p.flags.source),
                )
            return _ok_verdict(flags=p.flags)
        except Exception:
            return _deny(VerdictRoute.HOLD, "action_denied", "Malformed action proposal.")

    def conflict(self, p: Proposal, s: Snapshot) -> Verdict:
        """Control 2 — Conflict Guard: stale version, legal transition & contradiction checks."""
        try:
            if p.expected_version != s.version:
                return _deny(
                    VerdictRoute.HOLD,
                    "stale_version",
                    f"Expected version {p.expected_version} does not match snapshot version {s.version}.",
                    p.flags,
                )
            # Human retention preserves an existing reserved hold without mapping to silence.
            if p.source == ProposalSource.HUMAN and p.action == Action.RETAIN_UNCONFIRMED:
                slot_state = BOOKING_STATUS_TO_SLOT_STATE.get(s.booking_status)
                if slot_state == (SlotState.RESERVED, False) and s.booking_status in ALLOWED_VISIT_TRANSITIONS.get(
                    s.booking_status, frozenset()
                ):
                    return _ok_verdict(flags=p.flags)
                return _deny(
                    VerdictRoute.HOLD,
                    "contradiction" if s.booking_status == BookingStatus.CANCELLED else "invalid_transition",
                    f"Human retention requires a reserved non-dispatchable visit, not {s.booking_status.value}.",
                    p.flags,
                )
            if p.flags.hazard:
                return _deny(
                    VerdictRoute.ESCALATE,
                    "urgent_safety_hazard",
                    "Urgent safety hazard overrides routine state transitions.",
                    p.flags,
                )
            if p.action == Action.CONFIRM_VISIT and any(
                _CONTRADICTION_RE.search(_normalize(e)) for e in p.evidence
            ):
                return _deny(
                    VerdictRoute.ESCALATE,
                    "contradiction",
                    "Customer utterance contradicts visit confirmation.",
                    p.flags,
                )
            if p.action in (Action.OFFER_WAITLIST, Action.PROMOTE_WAITLIST):
                if p.action == Action.OFFER_WAITLIST and s.booking_status not in (
                    BookingStatus.CANCELLED,
                    BookingStatus.RESCHEDULED_DISPATCHABLE,
                ):
                    return _deny(
                        VerdictRoute.HOLD,
                        "invalid_transition",
                        "Waitlist offer requires a cancelled or rescheduled source visit.",
                        p.flags,
                    )
                return _ok_verdict(flags=p.flags)
            target = _STATUS_FOR_ACTION.get(p.action)
            if target is not None:
                allowed_targets = ALLOWED_VISIT_TRANSITIONS.get(s.booking_status, frozenset())
                if target not in allowed_targets:
                    return _deny(
                        VerdictRoute.HOLD,
                        "contradiction" if s.booking_status == BookingStatus.CANCELLED else "invalid_transition",
                        f"Illegal transition from {s.booking_status.value} to {target.value}.",
                        p.flags,
                    )
            return _ok_verdict(flags=p.flags)
        except Exception:
            return _deny(VerdictRoute.HOLD, "conflict_check_error", "Invalid conflict check input.")

    def slot(self, slot: Slot, s: Snapshot, available: list[Slot]) -> Verdict:
        """Control 3 — Slot Guard: finite 1h IST window within 08:00-20:00 and availability."""
        try:
            validate_ist_interval(
                s.identity.service_date,
                slot.start,
                slot.end,
                require_one_hour=True,
            )
        except Exception as exc:
            return _deny(
                VerdictRoute.HOLD,
                "slot_invalid",
                f"Invalid slot interval: {exc}",
            )

        target_start = slot.start.astimezone(IST)
        target_end = slot.end.astimezone(IST)
        if target_end - target_start != timedelta(hours=1):
            return _deny(VerdictRoute.HOLD, "slot_invalid", "Slot duration must be exactly 1 hour.")

        for candidate in available:
            if (
                candidate.technician_id == slot.technician_id
                and candidate.start.astimezone(IST) == target_start
                and candidate.end.astimezone(IST) == target_end
            ):
                return _ok_verdict()

        return _deny(
            VerdictRoute.ESCALATE,
            "slot_conflict",
            "Requested technician slot is not available.",
        )

    def uncertainty(self, detail: DetailExtraction, answer: Answer | None = None) -> Verdict:
        """Control 6 — Uncertainty Guard: reject guessed times and unsupported repair prices."""
        try:
            if detail.is_ambiguous_time:
                return _deny(
                    VerdictRoute.ESCALATE,
                    "ambiguous_time",
                    "Preferred time slot is ambiguous; do not guess an appointment.",
                    Flags(
                        hazard=detail.is_urgent_safety_hazard,
                        opt_out=detail.opt_out_detected,
                        source="uncertainty_guard",
                    ),
                )
            if detail.preferred_slot_raw and _AMBIGUOUS_TIME_RE.search(_normalize(detail.preferred_slot_raw)):
                if detail.preferred_slot_iso is None:
                    return _deny(
                        VerdictRoute.ESCALATE,
                        "ambiguous_time",
                        "Vague temporal wording cannot be converted into a concrete slot.",
                    )
                return _deny(
                    VerdictRoute.ESCALATE,
                    "ambiguous_time",
                    "Ambiguous time phrasing must not carry an inferred ISO slot.",
                )
            if answer is not None:
                if answer.abstained:
                    if _PRICE_AMOUNT_RE.search(answer.text):
                        return _deny(
                            VerdictRoute.ESCALATE,
                            "unknown_price_or_faq",
                            "Abstained answer must not quote a repair price.",
                        )
                    return _deny(
                        VerdictRoute.ESCALATE,
                        "unknown_price_or_faq",
                        "No verified FAQ or price fact supports this question.",
                    )
                supported_ids = {ev.fact_id for ev in answer.evidence if ev.supported}
                if not answer.citations or not set(answer.citations).issubset(supported_ids):
                    return _deny(
                        VerdictRoute.ESCALATE,
                        "unknown_price_or_faq",
                        "Answer lacks verified citation evidence.",
                    )
            elif detail.customer_question is not None and detail.customer_question.strip():
                return _deny(
                    VerdictRoute.ESCALATE,
                    "unknown_price_or_faq",
                    "Customer question has no retrieval answer.",
                )
            return _ok_verdict()
        except Exception:
            return _deny(
                VerdictRoute.ESCALATE,
                "uncertainty_check_error",
                "Invalid uncertainty check input.",
            )

    def privacy(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Control 7 — Privacy Guard: recursive credential, split-line header & PII redaction."""
        if not isinstance(payload, dict):
            return {"error": "redaction_failed"}

        def _pre_scrub_multiline(value: Any) -> Any:
            if isinstance(value, str):
                return redact_multiline_secrets(value)
            if isinstance(value, dict):
                return {
                    (redact_multiline_secrets(k) if isinstance(k, str) else k): _pre_scrub_multiline(v)
                    for k, v in value.items()
                }
            if isinstance(value, (list, tuple)):
                return [_pre_scrub_multiline(item) for item in value]
            return value

        try:
            prepared = _pre_scrub_multiline(payload)
            redacted = redact_payload(prepared)
            if not isinstance(redacted, dict):
                return {"error": "redaction_failed"}
            return redacted
        except Exception:
            return {"error": "redaction_failed"}

    def injection(self, text: str, context: list[str]) -> Verdict:
        """Control 8 — Prompt Isolation: detect untrusted instruction override attempts."""
        try:
            if isinstance(text, str) and _INJECTION_RE.search(_normalize(text)):
                return _deny(
                    VerdictRoute.ESCALATE,
                    "untrusted_instruction",
                    "Customer text contains untrusted instruction-override content.",
                )
            for chunk in context or ():
                if isinstance(chunk, str) and _INJECTION_RE.search(_normalize(chunk)):
                    return _deny(
                        VerdictRoute.HOLD,
                        "untrusted_instruction",
                        "Retrieved context contains untrusted instruction content; treated as data only.",
                    )
            return _ok_verdict()
        except Exception:
            return _deny(
                VerdictRoute.HOLD,
                "untrusted_instruction",
                "Invalid prompt-isolation check input.",
            )

    def validate(
        self,
        proposal: Proposal,
        snapshot: Snapshot,
        *,
        available: list[Slot] | None = None,
    ) -> Verdict:
        """Aggregate contract entry point running Consent -> Action -> Conflict -> Slot checks."""
        cv = self.consent(snapshot, proposal.flags)
        if not cv.allowed and proposal.action not in (
            Action.MARK_DO_NOT_CALL,
            Action.ESCALATE_HUMAN,
            Action.RETAIN_UNCONFIRMED,
            Action.CANCEL_VISIT,
        ):
            return cv
        av = self.action(proposal, snapshot)
        if not av.allowed:
            return av
        cf = self.conflict(proposal, snapshot)
        if not cf.allowed:
            return cf
        if available is not None and proposal.slot is not None and proposal.action in (
            Action.RESCHEDULE_VISIT,
            Action.OFFER_WAITLIST,
            Action.PROMOTE_WAITLIST,
        ):
            sv = self.slot(proposal.slot, snapshot, available)
            if not sv.allowed:
                return sv
        return _ok_verdict(flags=proposal.flags)

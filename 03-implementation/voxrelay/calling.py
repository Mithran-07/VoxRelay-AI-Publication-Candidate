"""Calling Agent. A session belongs to a single bound call."""

from dataclasses import dataclass
from typing import Protocol
from uuid import UUID, uuid5

from . import contracts as c


class CallRepository(Protocol):
    async def start(self, attempt: c.Attempt) -> c.Snapshot: ...
    async def load(self, call_id: UUID) -> c.Snapshot: ...
    async def record_response(
        self, identity: c.Identity, turn: c.Turn, outcome: str, reply: str, key: str
    ) -> None: ...


class Consent(Protocol):
    def consent(self, s: c.Snapshot, flags: c.Flags) -> c.Verdict: ...
    def safety(self, text: str, detail: c.DetailExtraction | None) -> c.Flags: ...


def classify_key(value: str | None) -> c.CallOutcome:
    if value is None:
        return c.CallOutcome.NO_ANSWER
    if not isinstance(value, str):
        raise c.ContractError("A keypad value must be a string.")
    return {
        "1": c.CallOutcome.CONFIRMED_KEY_1,
        "2": c.CallOutcome.CANCELLED_KEY_2,
        "3": c.CallOutcome.RESCHEDULE_KEY_3,
    }.get(value, c.CallOutcome.INVALID_KEYPAD)


def detail_prompt(language: c.Language, key: str) -> str:
    if language == c.Language.HI:
        return (
            "पुष्टि दर्ज हुई है। " if key == "1" else "समय बदलने के लिए "
        ) + "कृपया खराबी, पास की पहचान और पसंदीदा समय बताएं।"
    if language == c.Language.HINGLISH:
        return (
            "Confirmation note kiya. " if key == "1" else "Time badalne ke liye "
        ) + "Problem, paas ka landmark aur pasand ka time batayein."
    lead = "Confirmation noted." if key == "1" else "Let's check a new time."
    return (
        lead + " Please describe the appliance problem, a nearby landmark and your preferred time."
    )


@dataclass(frozen=True)
class Response:
    outcome: c.CallOutcome
    status: c.CallStatus
    reply: str


def response(value: str | None, language: c.Language, retries: int = 0) -> Response:
    outcome = classify_key(value)
    if value in ("1", "3"):
        return Response(outcome, c.CallStatus.AWAITING_DETAILS, detail_prompt(language, value))
    if value == "2":
        return Response(
            outcome, c.CallStatus.COMPLETE, "Cancellation requested. I’ll check the booking."
        )
    if value is None:
        return Response(outcome, c.CallStatus.COMPLETE, "No answer. The visit remains unconfirmed.")
    if retries:
        return Response(
            outcome, c.CallStatus.COMPLETE, "No valid choice was received. Your visit is unchanged."
        )
    return Response(
        outcome, c.CallStatus.AWAITING_KEY, "That key is invalid. Please choose 1, 2 or 3."
    )


def can_contact(policy: Consent, s: c.Snapshot) -> bool:
    verdict = policy.consent(s, c.Flags(hazard=False, opt_out=False, source="precheck"))
    if s.do_not_call or s.booking_status == c.BookingStatus.DNC_HOLD or verdict.flags.opt_out:
        return False
    if not verdict.allowed or verdict.route != c.VerdictRoute.PROCEED:
        raise c.InvalidTransitionError("Contact was not authorized.")
    if s.active_ticket or s.booking_status in {
        c.BookingStatus.CANCELLED,
        c.BookingStatus.CONTRADICTION_HOLD,
        c.BookingStatus.ESCALATED_HUMAN,
    }:
        raise c.InvalidTransitionError("This visit is closed or under review.")
    return True


def result(s: c.Snapshot, status: c.CallStatus, reply: str) -> c.TurnResult:
    # The graph replaces this conservative status after an actual audit write.
    return c.TurnResult(
        call_id=s.identity.call_id,
        correlation_id=s.identity.correlation_id,
        status=status,
        reply=reply,
        audit_status=c.AuditStatus.AUDIT_UNAVAILABLE,
    )


class CallingAgent:
    def __init__(self, repo: CallRepository, policy: Consent):
        self.repo = repo
        self.policy = policy
        self._bound: c.Snapshot | None = None
        self._seen: dict[UUID, tuple[c.Turn, c.TurnResult]] = {}

    async def _fresh(self, attempt: c.Attempt) -> c.Snapshot:
        bound = await self.repo.start(attempt)
        if self._bound and self._bound.identity != bound.identity:
            raise c.InvalidTransitionError("Use a separate session for each call.")
        current = await self.repo.load(bound.identity.call_id)
        if current.identity != bound.identity or current.identity.visit_id != attempt.visit_id:
            raise c.InvalidTransitionError("Call identity mismatch.")
        self._bound = bound
        return current

    async def begin(self, attempt: c.Attempt) -> c.TurnResult:
        s = await self._fresh(attempt)
        if not can_contact(self.policy, s):
            return await self.suppress(s, uuid5(s.identity.call_id, "suppressed-start"))
        if s.version != attempt.expected_version:
            raise c.StaleVersionError()
        return result(s, c.CallStatus.AWAITING_KEY, c.IVR_PROMPT_EXACT)

    async def suppress(self, s: c.Snapshot, turn_id: UUID) -> c.TurnResult:
        event = c.Turn(call_id=s.identity.call_id, turn_id=turn_id, kind=c.TurnKind.SILENCE)
        reply = "Outreach suppressed."
        await self.repo.record_response(
            s.identity, event, c.CallOutcome.SUPPRESSED_DNC, reply, f"suppress-{turn_id}"
        )
        return result(s, c.CallStatus.SUPPRESSED, reply)

    async def record(self, s: c.Snapshot, turn: c.Turn, retries: int) -> c.TurnResult:
        if turn.kind == c.TurnKind.TEXT or turn.call_id != s.identity.call_id:
            raise c.InvalidTransitionError("Expected a keypad response for this call.")
        if not can_contact(self.policy, s):
            return await self.suppress(s, turn.turn_id)
        answer = response(turn.value, s.language, retries)
        await self.repo.record_response(
            s.identity, turn, answer.outcome, answer.reply, f"ivr-{turn.call_id}-{turn.turn_id}"
        )
        return result(s, answer.status, answer.reply)

    async def handle_key(self, attempt: c.Attempt, turn: c.Turn) -> c.TurnResult:
        s = await self._fresh(attempt)
        if turn.call_id != s.identity.call_id:
            raise c.InvalidTransitionError("Wrong call.")
        prior = self._seen.get(turn.turn_id)
        if prior:
            if prior[0] != turn:
                raise c.IdempotencyConflictError()
            return prior[1]
        if (
            self._seen
            and next(reversed(self._seen.values()))[1].status != c.CallStatus.AWAITING_KEY
        ):
            raise c.InvalidTransitionError("Key input has ended.")
        if not s.do_not_call and s.version != attempt.expected_version:
            raise c.StaleVersionError()
        reply = await self.record(s, turn, len(self._seen))
        self._seen[turn.turn_id] = (turn, reply)
        return reply


def inbound_flags(policy: Consent, text: str, detail: c.DetailExtraction | None = None) -> c.Flags:
    """Run both local checks even if the first one triggers a handoff."""
    local = policy.safety(text, detail)
    return c.Flags(
        hazard=local.hazard or bool(detail and detail.is_urgent_safety_hazard),
        opt_out=local.opt_out or bool(detail and detail.opt_out_detected),
        source="local_and_extracted" if detail else local.source,
    )

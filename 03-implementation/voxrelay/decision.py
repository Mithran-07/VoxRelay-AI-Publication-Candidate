"""Deterministic decisions. Only the injected repository commits a choice."""

from collections.abc import Mapping, Set
from dataclasses import dataclass
from datetime import date, datetime
from typing import Protocol
from uuid import UUID, uuid5

from . import contracts as c
from .clock import IST, Clock
from .contracts import (
    Action as A,
)
from .contracts import (
    BookingStatus as B,
)
from .contracts import (
    EscalationReasonCode as Reason,
)
from .contracts import (
    ProposalSource as Source,
)


class Repository(Protocol):
    async def load(self, call_id: UUID) -> c.Snapshot: ...
    async def lookup(
        self, operation_type: str, key: str, fingerprint: str
    ) -> c.StoredResult | None: ...
    async def apply(self, command: c.CommandData) -> c.StoredResult: ...
    async def available(
        self, day: date, start: datetime, end: datetime, exclude_visit: UUID | None = None
    ) -> list[c.Slot]: ...
    async def prepare_escalation(
        self, command: c.CommandData, reason_code: str, priority: c.Priority
    ) -> c.StoredResult: ...
    async def load_ticket(self, ticket: UUID) -> c.Ticket: ...
    async def consume(self, ticket: UUID, command: c.CommandData) -> c.StoredResult: ...
    async def queue(self, day: date, slot: c.Slot) -> list[c.QueueEntry]: ...
    async def load_offer(self, waitlist_id: UUID) -> c.QueueEntry: ...


class Checks(Protocol):
    def action(self, p: c.Proposal, s: c.Snapshot) -> c.Verdict: ...
    def conflict(self, p: c.Proposal, s: c.Snapshot) -> c.Verdict: ...
    def consent(self, s: c.Snapshot, flags: c.Flags) -> c.Verdict: ...
    def slot(self, slot: c.Slot, s: c.Snapshot, available: list[c.Slot]) -> c.Verdict: ...
    def uncertainty(self, detail: c.DetailExtraction, answer: c.Answer | None) -> c.Verdict: ...


Skills = Mapping[UUID, Set[str]]
TARGETS = {
    A.CONFIRM_VISIT: B.CONFIRMED_DISPATCHABLE,
    A.RESCHEDULE_VISIT: B.RESCHEDULED_DISPATCHABLE,
    A.CANCEL_VISIT: B.CANCELLED,
    A.RETAIN_UNCONFIRMED: B.UNCONFIRMED_NO_ANSWER,
    A.REQUEST_CLARIFICATION: B.CLARIFICATION_PENDING,
    A.MARK_DO_NOT_CALL: B.DNC_HOLD,
}
REASONS = {
    Reason.SLOT_FULL_NO_ALTERNATIVE: "The requested time is full, so the original slot remains reserved.",
    Reason.URGENT_SAFETY_HAZARD: "A safety concern requires urgent human review.",
    Reason.CONTRADICTORY_CONFIRMATION: "The customer is unavailable for the confirmed time, so the visit is on hold.",
    Reason.AMBIGUOUS_TIME: "The requested time is unclear, so the original slot remains reserved.",
    Reason.UNKNOWN_PRICE_OR_FAQ: "No verified answer is available, so a human review is needed.",
    Reason.LLM_FAILURE: "The details could not be verified, so the visit needs human review.",
    Reason.POLICY_CONFLICT: "The request needs human review before the visit can change.",
}


def require(v: c.Verdict) -> None:
    if not v.allowed or v.route != c.VerdictRoute.PROCEED or v.violations:
        raise c.InvalidTransitionError("Policy denied the proposed change.")


def propose(
    s: c.Snapshot,
    action: A,
    reason: str,
    source: Source,
    evidence: str,
    *,
    flags: c.Flags | None = None,
    slot: c.Slot | None = None,
) -> c.Proposal:
    return c.Proposal(
        identity=s.identity,
        expected_version=s.version,
        action=action,
        source=source,
        reason=reason,
        slot=slot,
        flags=flags or c.Flags(hazard=False, opt_out=False, source="recorded"),
        evidence=[evidence],
    )


def child_key(parent: str, stage: str) -> str:
    if not c.IDEMPOTENCY_KEY_RE.fullmatch(parent):
        raise c.ContractError("Invalid request key.")
    return c.compute_request_fingerprint(stage, parent, {})


def command(p: c.Proposal, key: str, **fields) -> c.CommandData:
    op = p.action.value.lower() if p.source != Source.HUMAN else "resolve_ticket"
    target = p.identity.visit_id
    body = {"proposal": p.model_dump(mode="json"), **fields}
    return c.CommandData(
        operation_type=op,
        idempotency_key=key,
        target_visit_id=target,
        request_fingerprint=c.compute_request_fingerprint(op, target, body),
        proposal=p,
        **fields,
    )


def technicians(s: c.Snapshot, wanted: c.Slot, free: list[c.Slot], skills: Skills) -> list[c.Slot]:
    """Availability is advisory. Only consider the requested interval."""
    if wanted.start.astimezone(IST).date() != s.identity.service_date:
        raise c.InvalidTransitionError("Requested day differs from the service day.")
    qualified = {
        r.technician_id: r
        for r in free
        if (r.start, r.end) == (wanted.start, wanted.end)
        and s.appliance_type in skills.get(r.technician_id, ())
    }
    return [qualified[t] for t in sorted(qualified, key=lambda t: (t != s.slot.technician_id, t))][
        :3
    ]


@dataclass(frozen=True)
class Evidence:
    """Trusted recorded IVR event plus validated Detail Agent output."""

    outcome: c.CallOutcome | None = None
    detail: c.DetailExtraction | None = None
    escalation: Reason | None = None


def validate_instruction(s: c.Snapshot, p: c.Proposal, proof: Evidence) -> None:
    if p.source in {Source.HUMAN, Source.QUEUE} or p.action not in TARGETS:
        raise c.InvalidTransitionError("Use the ticket or queue path.")
    c.validate_transition(s.booking_status, TARGETS[p.action])
    if p.action == A.CANCEL_VISIT:
        if p.source != Source.KEYPAD or proof.outcome != c.CallOutcome.CANCELLED_KEY_2:
            raise c.InvalidTransitionError("Cancellation requires recorded key 2.")
    if p.action == A.MARK_DO_NOT_CALL and not p.flags.opt_out:
        raise c.InvalidTransitionError("Missing opt-out.")
    if p.action == A.RETAIN_UNCONFIRMED and proof.outcome != c.CallOutcome.NO_ANSWER:
        raise c.InvalidTransitionError("Missing silence event.")
    if p.action not in {A.CONFIRM_VISIT, A.RESCHEDULE_VISIT}:
        return
    d = proof.detail
    confirm = p.action == A.CONFIRM_VISIT
    key = c.CallOutcome.CONFIRMED_KEY_1 if confirm else c.CallOutcome.RESCHEDULE_KEY_3
    intent = c.Intent.CONFIRM_CONSISTENT if confirm else c.Intent.RESCHEDULE_REQUEST
    if (
        proof.outcome != key
        or p.source != Source.CUSTOMER
        or not d
        or d.intent_signal != intent
        or d.opt_out_detected
        or d.is_urgent_safety_hazard
        or d.customer_question
        or d.is_ambiguous_time
        or not all(
            x and x.strip() for x in (d.appliance_problem, d.address_landmark, d.preferred_slot_raw)
        )
        or not d.preferred_slot_iso
        or not p.slot
        or (d.appliance_type and d.appliance_type != s.appliance_type)
        or datetime.fromisoformat(d.preferred_slot_iso) != p.slot.start
        or (confirm and p.slot != s.slot)
    ):
        raise c.InvalidTransitionError(
            "Complete, consistent confirmation or move evidence is required."
        )


def ranked(entries: list[c.QueueEntry], slot: c.Slot, skills: Skills) -> list[c.QueueEntry]:
    """Repository.queue already excludes opted-out and overlapping customers."""
    eligible = (
        e
        for e in entries
        if e.status == "waiting"
        and e.service_date == slot.start.astimezone(IST).date()
        and e.preferred_start <= slot.start
        and slot.end <= e.preferred_end
        and e.appliance_type in skills.get(slot.technician_id, ())
    )
    return sorted(eligible, key=lambda e: (e.priority_rank, e.created_at, e.waitlist_id))


@dataclass(frozen=True)
class OfferBinding:
    identity: c.Identity
    version: int
    slot: c.Slot
    waitlist_id: UUID
    customer: UUID


@dataclass(frozen=True)
class Recovery:
    reason: str
    offer: c.StoredResult | None = None
    pending: bool = False


class DecisionAgent:
    def __init__(self, repo: Repository, policy: Checks, clock: Clock, skills: Skills):
        self.repo, self.policy, self.clock, self.skills = repo, policy, clock, skills
        self.on_offer = None
        self.offers: dict[UUID, OfferBinding] = {}

    async def _lookup(self, cmd: c.CommandData) -> c.StoredResult | None:
        return await self.repo.lookup(
            cmd.operation_type, cmd.idempotency_key, cmd.request_fingerprint
        )

    async def _current(self, p: c.Proposal) -> c.Snapshot:
        s = await self.repo.load(p.identity.call_id)
        if s.identity != p.identity or not any(x.strip() for x in p.evidence):
            raise c.InvalidTransitionError("Missing evidence or mismatched identity.")
        if s.version != p.expected_version:
            raise c.StaleVersionError()
        if s.identity.service_date != self.clock.tomorrow_date():
            raise c.InvalidTransitionError("Service day changed.")
        return s

    def _check(self, s: c.Snapshot, p: c.Proposal) -> None:
        require(self.policy.action(p, s))
        conflict = self.policy.conflict(p, s)
        # An urgent denial directs the workflow to review. Only that exact
        # action can consume this verdict, after identity and version checks.
        if not (
            p.action == A.ESCALATE_HUMAN
            and p.flags.hazard
            and conflict.route == c.VerdictRoute.ESCALATE
            and conflict.code == Reason.URGENT_SAFETY_HAZARD
        ):
            require(conflict)
        if p.action not in {A.ESCALATE_HUMAN, A.MARK_DO_NOT_CALL, A.RETAIN_UNCONFIRMED}:
            if s.do_not_call or p.flags.opt_out or p.flags.hazard:
                raise c.InvalidTransitionError("Contact or dispatch prohibited.")
            require(self.policy.consent(s, p.flags))

    async def _available(self, s: c.Snapshot, wanted: c.Slot) -> list[c.Slot]:
        day = s.identity.service_date
        if wanted.start.astimezone(IST).date() != day:
            raise c.InvalidTransitionError("Wrong day.")
        free = await self.repo.available(day, wanted.start, wanted.end, s.identity.visit_id)
        return technicians(s, wanted, free, self.skills)

    async def decide(
        self, proposal: c.Proposal, *, proof: Evidence = Evidence(), key: str | None = None
    ) -> c.DecisionResult:
        saved = await self.execute(proposal, proof, key)
        await self.recover(proposal.identity, saved)
        return saved.decision

    async def execute(
        self, p: c.Proposal, proof: Evidence = Evidence(), key: str | None = None
    ) -> c.StoredResult:
        if p.source in {Source.HUMAN, Source.QUEUE}:
            raise c.InvalidTransitionError("Use a ticket or offer.")
        body = {
            "proposal": p.model_dump(mode="json"),
            "key": proof.outcome,
            "reason": proof.escalation,
            "details": proof.detail.model_dump(mode="json") if proof.detail else None,
        }
        fingerprint = c.compute_request_fingerprint("decision", p.identity.visit_id, body)
        base = child_key(key or fingerprint, "decision")
        # Each candidate has a separate key. Probe all deterministic stages before
        # reading mutable availability so retries also find an earlier winner.
        stages = ["primary", "review"] + [str(t) for t in self.skills]
        for stage in stages:
            saved = await self.repo.lookup("decision", child_key(base, stage), fingerprint)
            if saved:
                return saved
        s = await self._current(p)
        if s.active_ticket or s.booking_status == B.CANCELLED:
            raise c.InvalidTransitionError("Visit is closed or already waiting for review.")

        def build(proposal, stage, **fields):
            cmd = command(proposal, child_key(base, stage), **fields)
            return cmd.model_copy(
                update={"operation_type": "decision", "request_fingerprint": fingerprint}
            )

        async def escalate(reason: Reason) -> c.StoredResult:
            target = (
                B.CONTRADICTION_HOLD
                if reason == Reason.CONTRADICTORY_CONFIRMATION
                else B.ESCALATED_HUMAN
            )
            c.validate_transition(s.booking_status, target)
            urgency = {
                Reason.URGENT_SAFETY_HAZARD: c.Priority.CRITICAL,
                Reason.CONTRADICTORY_CONFIRMATION: c.Priority.HIGH,
            }.get(reason, c.Priority.NORMAL)
            request = propose(
                s, A.ESCALATE_HUMAN, REASONS[reason], Source.SYSTEM, reason.value, flags=p.flags
            )
            self._check(s, request)
            return await self.repo.prepare_escalation(
                build(request, "review", escalation_summary=request.reason), reason, urgency
            )

        if p.flags.hazard:
            return await escalate(Reason.URGENT_SAFETY_HAZARD)
        if p.flags.opt_out:
            p = propose(
                s,
                A.MARK_DO_NOT_CALL,
                "Customer requested no further contact.",
                Source.CUSTOMER,
                "opt_out",
                flags=p.flags,
            )
        elif s.do_not_call:
            raise c.InvalidTransitionError("Contact suppressed.")
        elif p.action == A.ESCALATE_HUMAN:
            return await escalate(proof.escalation or Reason.POLICY_CONFLICT)
        validate_instruction(s, p, proof)
        if p.action not in {A.RESCHEDULE_VISIT, A.CONFIRM_VISIT}:
            self._check(s, p)
            return await self.repo.apply(build(p, "primary"))
        assert proof.detail and p.slot
        require(self.policy.uncertainty(proof.detail, None))
        candidates = await self._available(s, p.slot)
        for candidate in candidates:
            if p.action == A.CONFIRM_VISIT and candidate != s.slot:
                continue
            if p.action == A.RESCHEDULE_VISIT and candidate == s.slot:
                return await escalate(Reason.POLICY_CONFLICT)
            choice = p.model_copy(update={"slot": candidate})
            self._check(s, choice)
            require(self.policy.slot(candidate, s, candidates))
            cmd = build(
                choice,
                str(candidate.technician_id),
                appliance_problem=proof.detail.appliance_problem,
                address_landmark=proof.detail.address_landmark,
            )
            try:
                return await self.repo.apply(cmd)
            except c.SlotConflictError:
                continue
        return await escalate(Reason.SLOT_FULL_NO_ALTERNATIVE)

    async def resolve(self, ticket: UUID, resolution: c.Resolution, key: str) -> c.DecisionResult:
        t = await self.repo.load_ticket(ticket)
        if t.escalation_id != ticket or t.thread_id != t.identity.thread_id:
            raise c.InvalidTransitionError("Wrong ticket or thread.")
        fingerprint = c.compute_request_fingerprint(
            "resolve_ticket", ticket, resolution.model_dump(mode="json")
        )
        stage = child_key(key, "resolve")
        saved = await self.repo.lookup("resolve_ticket", stage, fingerprint)
        if saved:
            return saved.decision
        if t.status not in {c.EscalationStatus.OPEN, c.EscalationStatus.IN_REVIEW}:
            raise c.ResolutionConsumedError()
        if resolution.expected_version != t.version:
            raise c.StaleVersionError()
        s = await self.repo.load(t.identity.call_id)
        if s.identity != t.identity or s.active_ticket != ticket:
            raise c.InvalidTransitionError("Ticket binding changed.")
        if s.version != resolution.expected_version:
            raise c.StaleVersionError()
        if resolution.action == A.RESCHEDULE_VISIT and not resolution.slot:
            raise c.InvalidTransitionError()
        if (
            resolution.action != A.RESCHEDULE_VISIT
            and resolution.slot
            and resolution.slot != s.slot
        ):
            raise c.InvalidTransitionError("Unexpected change of slot.")
        target = (
            s.booking_status
            if resolution.action == A.RETAIN_UNCONFIRMED
            else TARGETS[resolution.action]
        )
        c.validate_transition(s.booking_status, target)
        p = propose(
            s,
            resolution.action,
            "Human review recorded a verified decision.",
            Source.HUMAN,
            resolution.evidence,
            slot=resolution.slot or s.slot,
        )
        if p.action == A.RETAIN_UNCONFIRMED:
            # Human retention keeps the existing hold. The conflict guard's
            # keypad-silence target would incorrectly replace that hold.
            require(self.policy.action(p, s))
            if c.BOOKING_STATUS_TO_SLOT_STATE[s.booking_status] != (c.SlotState.RESERVED, False):
                raise c.InvalidTransitionError("Retention requires a reserved visit.")
        else:
            self._check(s, p)
        if p.action in {A.CONFIRM_VISIT, A.RESCHEDULE_VISIT}:
            if (
                s.identity.service_date != self.clock.tomorrow_date()
                or t.reason_code == Reason.URGENT_SAFETY_HAZARD
            ):
                raise c.InvalidTransitionError("Dispatch is prohibited.")
            options = await self._available(s, p.slot)
            if p.slot not in options:
                raise c.SlotConflictError()
            require(self.policy.slot(p.slot, s, options))
        cmd = command(p, stage, ticket_id=ticket, resolution_notes=resolution.notes).model_copy(
            update={"request_fingerprint": fingerprint}
        )
        result = await self.repo.consume(ticket, cmd)
        await self.recover(s.identity, result)
        return result.decision

    async def recover(self, identity: c.Identity, result: c.StoredResult) -> Recovery:
        d, slot = result.decision, result.freed_slot
        if not slot or d.action not in {A.CANCEL_VISIT, A.RESCHEDULE_VISIT}:
            return Recovery("No complete interval was released.")
        if (
            identity.visit_id != d.visit_id
            or slot.start.astimezone(IST).date() != identity.service_date
        ):
            raise c.InvalidTransitionError("Wrong release source.")
        if (
            d.action == A.RESCHEDULE_VISIT
            and d.slot.technician_id == slot.technician_id
            and d.slot.start < slot.end
            and slot.start < d.slot.end
        ):
            return Recovery("The old interval overlaps the new appointment.")
        return await self._offer(identity, d.version, slot, result.idempotency_key)

    async def _offer(
        self, identity: c.Identity, version: int, slot: c.Slot, parent: str
    ) -> Recovery:
        stage = child_key(parent, f"offer-{identity.visit_id}-{version}")
        fp = c.compute_request_fingerprint(
            "offer_waitlist",
            identity.visit_id,
            {"version": version, "release": parent, "slot": slot.model_dump(mode="json")},
        )
        try:
            saved = await self.repo.lookup("offer_waitlist", stage, fp)
            if not saved:
                s = await self.repo.load(identity.call_id)
                if (
                    s.identity != identity
                    or s.version != version
                    or s.booking_status not in {B.CANCELLED, B.RESCHEDULED_DISPATCHABLE}
                ):
                    raise c.StaleVersionError()
                day = identity.service_date
                if day != self.clock.tomorrow_date() or slot not in await self.repo.available(
                    day, slot.start, slot.end
                ):
                    return Recovery("The released interval is no longer available.")
                for row in ranked(await self.repo.queue(day, slot), slot, self.skills):
                    p = propose(
                        s,
                        A.OFFER_WAITLIST,
                        "Offered the released time to the next eligible customer.",
                        Source.QUEUE,
                        "committed release",
                        slot=slot,
                    )
                    require(self.policy.action(p, s))
                    require(self.policy.conflict(p, s))
                    cmd = command(
                        p,
                        stage,
                        waitlist_id=row.waitlist_id,
                        offer_token=uuid5(row.waitlist_id, stage),
                    ).model_copy(update={"request_fingerprint": fp})
                    try:
                        saved = await self.repo.apply(cmd)
                        break
                    except c.OfferExpiredError:
                        continue
                if not saved:
                    return Recovery("No eligible waiting customer matches this time.")
            if not saved.waitlist_id or not saved.offer_token:
                raise c.InvalidTransitionError("Incomplete offer.")
            entry = await self.repo.load_offer(saved.waitlist_id)
            if entry.status == "offered" and entry.offer_token == saved.offer_token:
                self.offers[saved.offer_token] = OfferBinding(
                    identity, version, slot, entry.waitlist_id, entry.customer_id
                )
                if self.on_offer:
                    await self.on_offer(saved.offer_token, self.offers[saved.offer_token])
            return Recovery(saved.decision.reason, saved)
        except (c.PersistenceUnavailableError, c.SlotConflictError):
            return Recovery(
                "The booking was saved. Waiting-list recovery is outstanding.", pending=True
            )

    async def advance(self, token: UUID) -> Recovery:
        """Continue a declined or timed-out offer. The next write retires expired offers."""
        binding = self.offers.get(token)
        if not binding:
            raise c.OfferExpiredError()
        row = await self.repo.load_offer(binding.waitlist_id)
        if row.offer_token != token or row.status not in {"offered", "declined", "expired"}:
            raise c.OfferExpiredError()
        if row.status == "offered" and (
            not row.expires_at or self.clock.now_utc() < row.expires_at
        ):
            raise c.InvalidTransitionError("The offer is still open.")
        return await self._offer(binding.identity, binding.version, binding.slot, str(token))

    async def accept(self, waitlist_id: UUID, reply: c.OfferReply, key: str) -> c.DecisionResult:
        stage = child_key(key, "accept")
        fp = c.compute_request_fingerprint(
            "promote_waitlist", waitlist_id, reply.model_dump(mode="json")
        )
        saved = await self.repo.lookup("promote_waitlist", stage, fp)
        if saved:
            return saved.decision
        binding = self.offers.get(reply.offer_token)
        if not binding or binding.waitlist_id != waitlist_id:
            raise c.OfferExpiredError()
        row = await self.repo.load_offer(waitlist_id)
        if (
            row.status != "offered"
            or row.offer_token != reply.offer_token
            or row.waitlist_id != waitlist_id
            or row.customer_id != binding.customer
            or row.source_visit_id != binding.identity.visit_id
            or row.offered_slot != binding.slot
            or not row.expires_at
            or row.service_date != self.clock.tomorrow_date()
        ):
            raise c.OfferExpiredError()
        if self.clock.now_utc() >= row.expires_at:
            await self.advance(reply.offer_token)
            raise c.OfferExpiredError()
        s = await self.repo.load(binding.identity.call_id)
        if s.identity != binding.identity or s.version != binding.version:
            raise c.StaleVersionError()
        reason = (
            "The waiting customer explicitly accepted this offer."
            if reply.accepted
            else "The customer declined, so the slot remains available."
        )
        p = propose(
            s,
            A.PROMOTE_WAITLIST,
            reason,
            Source.QUEUE,
            "mock acceptance" if reply.accepted else "decline",
            slot=binding.slot,
        )
        # The transaction owns the fresh candidate DNC and overlap checks.
        require(self.policy.action(p, s))
        require(self.policy.conflict(p, s))
        cmd = command(
            p,
            stage,
            waitlist_id=waitlist_id,
            offer_token=reply.offer_token,
            accepted=reply.accepted,
        ).model_copy(update={"request_fingerprint": fp})
        result = await self.repo.apply(cmd)
        if not reply.accepted:
            await self.advance(reply.offer_token)
        return result.decision

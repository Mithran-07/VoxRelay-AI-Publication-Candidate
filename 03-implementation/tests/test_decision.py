"""Controlled decisions. The repository double observes commands without running SQL."""

from datetime import datetime, timedelta
from uuid import uuid4
import pytest
from test_calling import CASES, SEED, IDS, Calls, PolicyDouble, flags, slot, snapshot, verdict
from voxrelay import contracts as c
from voxrelay.contracts import Action as A, BookingStatus as B, ProposalSource as Source
from voxrelay.decision import DecisionAgent, Evidence, Reason, TARGETS, propose, technicians
from voxrelay.clock import FixedClock

SKILLS = {IDS[t["alias"]]: set(t["supported_appliances"]) for t in SEED["technicians"]}


class Policy(PolicyDouble):
    def action(self, p, s):
        return verdict(self.allow)

    def conflict(self, p, s):
        return verdict(self.allow)

    def slot(self, slot, s, available):
        return verdict(slot in available)

    def uncertainty(self, detail, answer):
        return verdict(not detail.is_ambiguous_time)

    def injection(self, text, context):
        return verdict("delete all" not in text.lower())

    def privacy(self, payload):
        return payload.copy()


def extracted(**fields):
    d = CASES["reliability"][3]["variants"][0]["extraction"]
    return c.DetailExtraction.model_validate_json(__import__("json").dumps({**d, **fields}))


class Recorder(Calls):
    def __init__(self, s):
        super().__init__(s)
        self.clock = FixedClock(datetime.fromisoformat(CASES["clock"]))
        self.free = ["T3", "T2", "T1"]
        self.conflicts = set()
        self.commands: list[c.CommandData] = []
        self.ledger: dict[tuple[str, str], tuple[str, c.StoredResult]] = {}
        self.ticket: c.Ticket | None = None
        self.policy = Policy()
        self.agent = DecisionAgent(self, self.policy, self.clock, SKILLS)

    async def queue(self, day, slot) -> list[c.QueueEntry]:
        return []

    async def load_offer(self, waitlist_id) -> c.QueueEntry:
        raise c.UnknownTargetError()

    async def lookup(self, operation_type, key, fingerprint):
        entry = self.ledger.get((operation_type, key))
        if entry:
            if entry[0] != fingerprint:
                raise c.IdempotencyConflictError()
            return entry[1].model_copy(update={"replayed": True})

    async def available(self, day, start, end, exclude_visit=None):
        return [c.Slot(technician_id=IDS[t], start=start, end=end) for t in self.free]

    def save(self, cmd, target, *, ticket=None, freed=None):
        p = cmd.proposal
        self.s = self.s.model_copy(
            update={
                "slot": p.slot or self.s.slot,
                "version": self.s.version + 1,
                "booking_status": target,
                "do_not_call": self.s.do_not_call or p.flags.opt_out,
                "active_ticket": ticket,
            }
        )
        result = c.DecisionResult(
            action=p.action,
            visit_id=p.identity.visit_id,
            version=self.s.version,
            booking_status=target,
            slot=self.s.slot,
            dispatchable=c.BOOKING_STATUS_TO_SLOT_STATE[target][1],
            reason=p.reason,
        )
        return self.remember(cmd, result, ticket_id=ticket, freed_slot=freed)

    def remember(self, cmd, result, **fields):
        saved = c.StoredResult(
            operation_type=cmd.operation_type,
            idempotency_key=cmd.idempotency_key,
            decision=result,
            audit_revision=len(self.ledger) + 1,
            **fields,
        )
        self.ledger[cmd.operation_type, cmd.idempotency_key] = (cmd.request_fingerprint, saved)
        return saved

    async def apply(self, command: c.CommandData) -> c.StoredResult:
        self.commands.append(command)
        p = command.proposal
        if p.slot and p.slot.technician_id in self.conflicts:
            raise c.SlotConflictError()
        return self.save(
            command,
            TARGETS[p.action],
            freed=self.s.slot if p.action in {A.CANCEL_VISIT, A.RESCHEDULE_VISIT} else None,
        )

    async def prepare_escalation(self, command, reason_code, priority):
        self.commands.append(command)
        self.ticket = c.Ticket(
            escalation_id=uuid4(),
            identity=self.s.identity,
            thread_id=self.s.identity.thread_id,
            reason_code=reason_code,
            priority=priority,
            status=c.EscalationStatus.OPEN,
            version=self.s.version + 1,
        )
        status = (
            B.CONTRADICTION_HOLD
            if reason_code == Reason.CONTRADICTORY_CONFIRMATION
            else B.ESCALATED_HUMAN
        )
        return self.save(command, status, ticket=self.ticket.escalation_id)

    async def load_ticket(self, ticket):
        if not self.ticket or ticket != self.ticket.escalation_id:
            raise c.UnknownTargetError()
        return self.ticket

    async def consume(self, ticket, command):
        self.commands.append(command)
        self.ticket = self.ticket.model_copy(update={"status": c.EscalationStatus.RESOLVED})
        return self.save(
            command,
            self.s.booking_status
            if command.proposal.action == A.RETAIN_UNCONFIRMED
            else TARGETS[command.proposal.action],
        )


def move(s, start="16:00"):
    target = slot("T1", start)
    detail = extracted(
        intent_signal="reschedule_request",
        preferred_slot_iso=target.start.isoformat(),
        preferred_slot_raw=start,
    )
    return propose(
        s, A.RESCHEDULE_VISIT, "Customer requested a new time.", Source.CUSTOMER, "3", slot=target
    ), Evidence(c.CallOutcome.RESCHEDULE_KEY_3, detail)


def cancel(s):
    return propose(
        s, A.CANCEL_VISIT, "Customer cancelled using key 2.", Source.KEYPAD, "2"
    ), Evidence(c.CallOutcome.CANCELLED_KEY_2)


@pytest.mark.parametrize("case", CASES["selection"][:3])
def test_order(case):
    found = technicians(
        snapshot("V5"),
        slot(start=case["start"]),
        [slot(t, case["start"]) for t in reversed(case["eligible"])],
        SKILLS,
    )
    assert (found[0].technician_id if found else None) == IDS.get(case["choose"])


async def test_bounded_conflict_and_exact_replay():
    r = Recorder(snapshot("V5"))
    r.conflicts = {IDS["T2"]}
    p, proof = move(r.s)
    d = await r.agent.decide(p, proof=proof, key="move")
    assert d.slot == slot("T1", "16:00") and d.dispatchable
    assert await r.agent.decide(p, proof=proof, key="move") == d
    assert [m.proposal.slot.technician_id for m in r.commands] == [IDS["T2"], IDS["T1"]]
    assert len({m.idempotency_key for m in r.commands}) == 2
    with pytest.raises(c.IdempotencyConflictError):
        await r.agent.execute(*move(r.s, "14:00"), key="move")


async def test_exhaustion_preserves_original_and_escalates_once():
    r = Recorder(snapshot("V5"))
    old = r.s
    r.conflicts = set(SKILLS)
    result = await r.agent.execute(*move(old))
    assert result.decision.slot == old.slot and not result.decision.dispatchable
    assert r.ticket.reason_code == Reason.SLOT_FULL_NO_ALTERNATIVE and r.s.version == 2
    assert len(r.commands) == 4 and result.freed_slot is None


async def test_no_forged_action_or_illegal_transition():
    r = Recorder(snapshot())
    p, e = cancel(r.s)
    for bad, proof in [
        (p.model_copy(update={"source": Source.CUSTOMER}), e),
        (p, Evidence()),
        (move(r.s)[0], e),
    ]:
        with pytest.raises(c.InvalidTransitionError):
            await r.agent.execute(bad, proof)
    with pytest.raises(c.StaleVersionError):
        await r.agent.execute(p.model_copy(update={"expected_version": 2}), e)
    r.policy.allow = False
    with pytest.raises(c.InvalidTransitionError):
        await r.agent.execute(p, e)
    assert not r.commands
    r.policy.allow = True
    done = await r.agent.execute(p, e)
    assert done.decision.booking_status == B.CANCELLED and done.freed_slot == slot()
    with pytest.raises(c.InvalidTransitionError):
        await r.agent.execute(*move(r.s))


async def test_confirmation_requires_matching_evidence():
    r = Recorder(snapshot())
    p = propose(
        r.s,
        A.CONFIRM_VISIT,
        "Customer confirmed the original visit.",
        Source.CUSTOMER,
        "1",
        slot=r.s.slot,
    )
    for bad in [
        None,
        extracted(address_landmark=None),
        extracted(intent_signal="contradicts_confirmation"),
        extracted(preferred_slot_iso=slot(start="11:00").start.isoformat()),
    ]:
        with pytest.raises(c.InvalidTransitionError):
            await r.agent.execute(p, Evidence(c.CallOutcome.CONFIRMED_KEY_1, bad))
    assert not r.commands
    d = await r.agent.execute(p, Evidence(c.CallOutcome.CONFIRMED_KEY_1, extracted()))
    assert d.decision.dispatchable and d.decision.slot == slot()


async def test_critical_and_opt_out_override_booking():
    r = Recorder(snapshot())
    p, e = move(r.s)
    result = await r.agent.execute(p.model_copy(update={"flags": flags(True, True)}), e)
    assert (
        result.ticket_id
        and r.ticket.priority == "critical"
        and r.s.do_not_call
        and not result.decision.dispatchable
    )


def waiting(clock):
    return {
        IDS[x["alias"]]: c.QueueEntry(
            waitlist_id=IDS[x["alias"]],
            customer_id=IDS[x["customer_alias"]],
            service_date=clock.tomorrow_date(),
            priority_rank=x["priority_rank"],
            created_at=clock.now_utc(),
            preferred_start=slot(start=x["preferred_start_ist"]).start,
            preferred_end=slot(start=x["preferred_end_ist"]).start,
            appliance_type=x["appliance_type"],
            status="waiting",
        )
        for x in SEED["waiting_list"]
    }


class QueueRecorder(Recorder):
    def __init__(self, s):
        super().__init__(s)
        self.entries = waiting(self.clock)
        self.unavailable = False
        self.candidate_error = None

    async def queue(self, day, slot):
        if self.unavailable:
            raise c.PersistenceUnavailableError()
        return list(reversed(self.entries.values()))

    async def load_offer(self, waitlist_id):
        return self.entries[waitlist_id]

    async def apply(self, command):
        p = command.proposal
        if p.action not in {A.OFFER_WAITLIST, A.PROMOTE_WAITLIST}:
            return await super().apply(command)
        self.commands.append(command)
        row = self.entries[command.waitlist_id]
        if p.action == A.OFFER_WAITLIST:
            updates = {
                "status": "offered",
                "offer_token": command.offer_token,
                "source_visit_id": p.identity.visit_id,
                "offered_slot": p.slot,
                "expires_at": self.clock.offer_expires_at(),
            }
        else:
            if self.candidate_error:
                raise self.candidate_error()
            updates = {"status": "accepted_promoted" if command.accepted else "declined"}
        self.entries[row.waitlist_id] = row.model_copy(update=updates)
        accepted = command.accepted is True
        d = c.DecisionResult(
            action=p.action,
            visit_id=uuid4() if accepted else p.identity.visit_id,
            slot=p.slot,
            reason=p.reason,
            booking_status=B.WAITLIST_PROMOTED_DISPATCHABLE if accepted else self.s.booking_status,
            version=1 if accepted else self.s.version,
            dispatchable=accepted,
        )
        return self.remember(
            command, d, waitlist_id=row.waitlist_id, offer_token=command.offer_token
        )


async def offered():
    r = QueueRecorder(snapshot("V2"))
    saved = await r.agent.execute(*cancel(r.s))
    rec = await r.agent.recover(r.s.identity, saved)
    assert rec.offer.waitlist_id == IDS["W1"] and not rec.offer.decision.dispatchable
    return r, rec.offer


@pytest.mark.parametrize("index", range(5))
async def test_accept_requires_current_positive_reply(index):
    v = CASES["reliability"][4]["variants"][index]
    r, o = await offered()
    r.clock.advance(timedelta(seconds=v.get("elapsed_seconds", 0)))
    token = o.offer_token if v["token"] == "active" else uuid4()
    reply = c.OfferReply(offer_token=token, accepted=v["accepted"])
    if "error" in v["expect"]:
        with pytest.raises(c.OfferExpiredError):
            await r.agent.accept(IDS[v.get("path", "W1")], reply, "answer")
        assert not any(m.accepted for m in r.commands)
    else:
        d = await r.agent.accept(o.waitlist_id, reply, "answer")
        assert d.dispatchable == v["accepted"]
        assert await r.agent.accept(o.waitlist_id, reply, "answer") == d
        with pytest.raises(c.IdempotencyConflictError):
            await r.agent.accept(
                o.waitlist_id,
                c.OfferReply(offer_token=token, accepted=not reply.accepted),
                "answer",
            )
        with pytest.raises(c.OfferExpiredError):
            await r.agent.accept(o.waitlist_id, reply, "different")
    if index in (1, 2):
        assert r.entries[IDS["W2"]].status == "offered"


async def test_repeated_release_has_new_provenance():
    r = QueueRecorder(snapshot("V5"))
    a = await r.agent.execute(*move(r.s), key="A")
    first = await r.agent.recover(r.s.identity, a)
    await r.agent.accept(
        IDS["W1"], c.OfferReply(accepted=True, offer_token=first.offer.offer_token), "accept"
    )
    # The next available() answer represents the later cancellation of W1.
    await r.agent.execute(*move(r.s, "09:00"), key="B")
    again = await r.agent.execute(*move(r.s), key="C")
    later = await r.agent.recover(r.s.identity, again)
    assert a.freed_slot == again.freed_slot and again.decision.version == 4
    assert (
        later.offer.waitlist_id == IDS["W2"] and first.offer.offer_token != later.offer.offer_token
    )
    assert (await r.agent.recover(r.s.identity, a)).offer.replayed
    assert len([x for x in r.commands if x.proposal.action == A.OFFER_WAITLIST]) == 2


async def test_partial_overlap_and_recovery_failure():
    r = QueueRecorder(snapshot("V5"))
    saved = await r.agent.execute(*move(r.s, "08:30"))
    assert not (await r.agent.recover(r.s.identity, saved)).offer and len(r.commands) == 1
    r = QueueRecorder(snapshot("V2"))
    done = await r.agent.execute(*cancel(r.s))
    r.unavailable = True
    assert (await r.agent.recover(r.s.identity, done)).pending
    assert r.s.booking_status == B.CANCELLED
    r.unavailable = False
    assert (await r.agent.recover(r.s.identity, done)).offer


@pytest.mark.parametrize("case", CASES["selection"][3:])
def test_rank_and_eligibility(case):
    from voxrelay.decision import ranked

    r = QueueRecorder(snapshot())
    rows = list(r.entries.values())
    if "eligible" in case and case["eligible"]:
        rows = [e for e in rows if e.waitlist_id in {IDS[w] for w in case["eligible"]}]
    if "same_rank" in case:
        rows[1] = rows[1].model_copy(
            update={
                "priority_rank": 1,
                "created_at": rows[0].created_at - timedelta(seconds=int("earlier" in case)),
            }
        )
    ordered = ranked(rows[::-1], slot(start=case.get("start", "10:00")), SKILLS)
    assert (ordered[0].waitlist_id if ordered else None) == IDS.get(case["choose"])

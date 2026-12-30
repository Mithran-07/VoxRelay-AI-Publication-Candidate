"""C31 and C32, typed ports only. No live services."""

from pathlib import Path
from datetime import datetime, timedelta
from uuid import UUID, uuid4
import json
import pytest
from voxrelay import contracts as c
from voxrelay.calling import CallingAgent, classify_key
from voxrelay.clock import IST

ROOT = Path(__file__).resolve().parents[2]
CASES = json.loads((ROOT / "04-verification/evidence/codex-core-cases.json").read_text())
SEED = json.loads((ROOT / "03-implementation/fixtures/scenario.json").read_text())
IDS = {
    r["alias"]: UUID(r[k])
    for group, k in (
        ("visits", "visit_id"),
        ("customers", "customer_id"),
        ("technicians", "technician_id"),
        ("waiting_list", "waitlist_id"),
    )
    for r in SEED[group]
}


def slot(tech="T1", start="09:00"):
    t = datetime.fromisoformat(f"{CASES['service_date']}T{start}").replace(tzinfo=IST)
    return c.Slot(technician_id=IDS[tech], start=t, end=t + timedelta(hours=1))


def snapshot(alias="V1", **changes):
    row = CASES["visits"][alias]
    call = uuid4()
    current = slot(row["technician"], row["start"])
    identity = c.Identity(
        visit_id=IDS[alias],
        customer_id=IDS[row["customer"]],
        call_id=call,
        correlation_id=uuid4(),
        thread_id=f"visit:{IDS[alias]}:call:{call}",
        service_date=current.start.date(),
    )
    appliance = next(v["appliance_type"] for v in SEED["visits"] if v["alias"] == alias)
    return c.Snapshot(
        identity=identity,
        version=1,
        booking_status=c.BookingStatus.PENDING_CONFIRMATION,
        slot=current,
        do_not_call=False,
        language=c.Language.EN,
        appliance_type=appliance,
    ).model_copy(update=changes)


def turn(s, value, kind=None):
    return c.Turn(
        call_id=s.identity.call_id,
        turn_id=uuid4(),
        kind=kind or (c.TurnKind.SILENCE if value is None else c.TurnKind.KEYPAD),
        value=value,
    )


def flags(hazard=False, opt_out=False):
    return c.Flags(hazard=hazard, opt_out=opt_out, source="test")


def verdict(allowed=True, signals=None):
    return c.Verdict(
        allowed=allowed,
        code="ok" if allowed else "denied",
        route=c.VerdictRoute.PROCEED if allowed else c.VerdictRoute.HOLD,
        flags=signals or flags(),
        violations=[],
    )


class PolicyDouble:
    def __init__(self):
        self.signals = flags()
        self.allow = True

    def consent(self, s: c.Snapshot, flags: c.Flags) -> c.Verdict:
        return verdict(self.allow and not s.do_not_call, flags)

    def safety(self, text: str, detail: c.DetailExtraction | None) -> c.Flags:
        return self.signals


class Calls:
    def __init__(self, s: c.Snapshot):
        self.s = s
        self.attempt = c.Attempt(
            visit_id=s.identity.visit_id, expected_version=s.version, request_key="attempt"
        )
        self.events: dict[str, tuple[c.Turn, str, str]] = {}

    async def start(self, attempt: c.Attempt) -> c.Snapshot:
        if attempt.visit_id != self.s.identity.visit_id:
            raise c.UnknownTargetError()
        return self.s

    async def load(self, call_id: UUID) -> c.Snapshot:
        if self.s.identity.call_id != call_id:
            raise c.UnknownTargetError()
        return self.s

    async def record_response(
        self, identity: c.Identity, turn: c.Turn, outcome: str, reply: str, key: str
    ) -> None:
        assert identity == self.s.identity
        event = (turn, outcome, reply)
        if self.events.setdefault(key, event) != event:
            raise c.IdempotencyConflictError()


@pytest.mark.parametrize(
    "value,outcome,state",
    [
        ("1", "confirmed_key_1", "awaiting_details"),
        ("3", "reschedule_key_3", "awaiting_details"),
        ("2", "cancelled_key_2", "complete"),
        ("7", "invalid_keypad", "awaiting_key"),
        (" 1", "invalid_keypad", "awaiting_key"),
        ("01", "invalid_keypad", "awaiting_key"),
        (None, "no_answer", "complete"),
    ],
)
async def test_keys(value, outcome, state):
    repo = Calls(snapshot())
    agent = CallingAgent(repo, PolicyDouble())
    prompt = await agent.begin(repo.attempt)
    assert (
        prompt.reply
        == CASES["ivr_prompt"]
        == "Press 1 to confirm tomorrow’s visit, 2 to cancel, 3 to reschedule."
    )
    t = turn(repo.s, value)
    a = await agent.handle_key(repo.attempt, t)
    assert a.status == state and a.decision is None and repo.s.version == 1
    assert await agent.handle_key(repo.attempt, t) == a
    assert list(repo.events.values()) == [(t, outcome, a.reply)]
    if value in ("1", "3"):
        assert all(x in a.reply for x in ("problem", "landmark", "time"))
    if value == "2":
        assert "requested" in a.reply.lower() and "cancelled" not in a.reply.lower()
    with pytest.raises(c.IdempotencyConflictError):
        await agent.handle_key(
            repo.attempt, turn(repo.s, "9").model_copy(update={"turn_id": t.turn_id})
        )


@pytest.mark.parametrize("case", CASES["extra_calling"][:2])
async def test_single_retry(case):
    repo = Calls(snapshot())
    agent = CallingAgent(repo, PolicyDouble())
    for item in case["turns"]:
        r = await agent.handle_key(repo.attempt, turn(repo.s, item["value"]))
    assert r.status == case["expect"]["call_status"]
    assert [e[1] for e in repo.events.values()] == case["expect"]["outcomes"]
    with pytest.raises(c.InvalidTransitionError):
        await agent.handle_key(repo.attempt, turn(repo.s, "2"))


async def test_wrong_call_kind_version_and_storage_failure():
    repo = Calls(snapshot())
    agent = CallingAgent(repo, PolicyDouble())
    with pytest.raises(c.ContractError):
        classify_key(1)
    for t in [turn(snapshot(), "2"), turn(repo.s, "2", c.TurnKind.TEXT)]:
        with pytest.raises(c.InvalidTransitionError):
            await agent.handle_key(repo.attempt, t)
    with pytest.raises(c.StaleVersionError):
        await agent.handle_key(
            repo.attempt.model_copy(update={"expected_version": 2}), turn(repo.s, "1")
        )

    async def failed(*args):
        raise c.PersistenceUnavailableError()

    repo.record_response = failed
    with pytest.raises(c.PersistenceUnavailableError):
        await agent.handle_key(repo.attempt, turn(repo.s, "2"))
    assert not repo.events


@pytest.mark.parametrize("later", [True, False])
async def test_no_outreach_when_suppressed(later):
    repo = Calls(snapshot(do_not_call=not later))
    agent = CallingAgent(repo, PolicyDouble())
    a = await agent.begin(repo.attempt)
    if later:
        assert a.status == "awaiting_key"
        repo.s = repo.s.model_copy(update={"do_not_call": True, "version": 2})
        a = await agent.handle_key(repo.attempt, turn(repo.s, "1"))
    assert a.status == "suppressed" and "Press" not in a.reply
    [(event, outcome, _)] = repo.events.values()
    assert event.value is None and outcome == "suppressed_dnc"


async def test_block_unknown_consent_and_closed_bookings():
    policy = PolicyDouble()
    for state in [
        c.BookingStatus.CANCELLED,
        c.BookingStatus.ESCALATED_HUMAN,
        c.BookingStatus.PENDING_CONFIRMATION,
    ]:
        policy.allow = state != c.BookingStatus.PENDING_CONFIRMATION
        repo = Calls(snapshot(booking_status=state))
        with pytest.raises(c.InvalidTransitionError):
            await CallingAgent(repo, policy).begin(repo.attempt)
        assert not repo.events


@pytest.mark.parametrize("message", CASES["adversarial"][0]["texts"])
def test_preserve_combined_signals(message):
    from voxrelay.calling import inbound_flags

    guard = PolicyDouble()
    guard.signals = flags(True, True)
    assert inbound_flags(guard, message) == guard.signals

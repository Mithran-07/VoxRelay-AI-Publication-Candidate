"""Real LangGraph routing using an in-memory saver and typed doubles only."""

import asyncio
import json
import pytest
from langgraph.checkpoint.memory import InMemorySaver
from test_calling import CASES, snapshot, turn
from test_decision import QueueRecorder, SKILLS
from test_detail import Script, Search, partial, text_turn
from voxrelay import contracts as c
from voxrelay.graph import GraphService, thread


class Workflow(QueueRecorder):
    def __init__(self, alias="V1", *results):
        super().__init__(snapshot(alias))
        self.extractor = Script(*results)
        self.rag = Search()
        self.saver = InMemorySaver()
        self.writes = []
        self.audit_status = c.AuditStatus.ACKNOWLEDGED
        self.service = self.rebuild()

    def rebuild(self):
        return GraphService(
            self, self.policy, self.extractor, self.rag, self, self.clock, SKILLS, self.saver
        )

    async def audit_snapshot(self, call_id):
        i = self.s.identity
        assert i.call_id == call_id
        ticket = self.ticket
        return c.AuditSnapshot(
            audit_revision=1 + len(self.events) + len(self.commands),
            call_id=i.call_id,
            correlation_id=i.correlation_id,
            visit_id=i.visit_id,
            customer_id=i.customer_id,
            service_date=i.service_date,
            transcript=[],
            decision_history=[],
            created_at=self.clock.now_utc(),
            updated_at=self.clock.now_utc(),
            agent_decision_log=c.AgentDecisionLog(
                action="review" if ticket else "record",
                sent_to_human=bool(ticket),
                one_line_reason="Test audit.",
            ),
            human_escalation_context=c.HumanEscalationContext(
                escalation_id=ticket.escalation_id,
                thread_id=ticket.thread_id,
                reason_code=ticket.reason_code.value,
                status=ticket.status.value,
                priority=ticket.priority.value,
            )
            if ticket
            else None,
        )

    async def write(self, snapshot):
        self.writes.append(snapshot)
        return self.audit_status

    async def start_call(self):
        return await self.service.start(self.attempt)

    async def input(self, value, key, *, text=False):
        t = text_turn(self.s, value) if text else turn(self.s, value)
        return await self.service.submit(t, key)

    async def checkpoint(self):
        return await self.service.graph.aget_state(thread(self.s))


async def paused():
    r = Workflow("V3", partial(intent_signal="contradicts_confirmation"))
    await r.start_call()
    await r.input("1", "key")
    await r.input("Actually, I will not be home", "text", text=True)
    return r


def resolution():
    return c.Resolution.model_validate_json(
        json.dumps(CASES["reliability"][-1]["valid_resolution"])
    )


async def test_input_pauses_and_original_replay():
    r = Workflow()
    start = await r.start_call()
    assert start.reply == CASES["ivr_prompt"] and (await r.checkpoint()).next == ("AwaitKey",)
    with pytest.raises(c.InvalidTransitionError):
        await r.input("No", "bad", text=True)
    first = turn(r.s, "7")
    retry = await r.service.submit(first, "retry")
    assert retry.status == "awaiting_key"
    await r.input("3", "move")
    cp = await r.checkpoint()
    assert cp.next == ("CollectText",) and cp.values["attempts"] == 1
    json.dumps(cp.values)
    assert await r.service.submit(first, "retry") == retry
    assert await r.start_call() == start and len(r.events) == 2 and len(r.writes) == 3
    with pytest.raises(c.IdempotencyConflictError):
        await r.service.submit(turn(r.s, "1"), "retry")
    with pytest.raises(c.InvalidTransitionError):
        await r.input("1", "again")


async def test_unavailable_audit_preserves_ticket_without_interrupt():
    r = Workflow("V3", partial(intent_signal="contradicts_confirmation"))
    await r.start_call()
    await r.input("1", "key")
    r.audit_status = c.AuditStatus.AUDIT_UNAVAILABLE
    response = await r.input("Actually, I will not be home", "text", text=True)
    assert response.status == c.CallStatus.FAILED
    assert response.audit_status == c.AuditStatus.AUDIT_UNAVAILABLE
    assert response.ticket_id == r.ticket.escalation_id and r.ticket.status == "open"
    assert not (await r.checkpoint()).next
    assert len(r.commands) == 1


async def test_handoff_and_resume():
    r = await paused()
    assert (await r.checkpoint()).next == ("HumanHandoffWait",)
    assert r.writes[-1].human_escalation_context.status == "open"
    with pytest.raises(c.InvalidTransitionError):
        await r.input("2", "later")
    ticket = r.ticket.escalation_id
    with pytest.raises(c.StaleVersionError):
        await r.service.resume(
            ticket, resolution().model_copy(update={"expected_version": 1}), "stale"
        )
    assert r.ticket.status == "open"
    r.service = r.rebuild()
    d = await r.service.resume(ticket, resolution(), "human")
    assert (
        d.status == "complete" and r.ticket.status == "resolved" and not (await r.checkpoint()).next
    )
    assert await r.service.resume(ticket, resolution(), "human") == d
    with pytest.raises(c.ResolutionConsumedError):
        await r.service.resume(ticket, resolution(), "other")
    assert len(r.commands) == 2 and r.writes[-1].human_escalation_context.status == "resolved"


async def test_rejected_human_action_waits_again():
    r = await paused()
    ticket = r.ticket.escalation_id
    r.s = r.s.model_copy(update={"do_not_call": True})
    with pytest.raises(c.InvalidTransitionError):
        await r.service.resume(
            ticket, resolution().model_copy(update={"action": c.Action.CONFIRM_VISIT}), "deny"
        )
    assert r.ticket.status == "open" and (await r.checkpoint()).next == ("HumanHandoffWait",)
    outcomes = await asyncio.gather(
        *(r.service.resume(ticket, resolution(), k) for k in ("a", "b")), return_exceptions=True
    )
    assert sum(isinstance(v, c.ResolutionConsumedError) for v in outcomes) == 1
    assert sum(isinstance(v, c.TurnResult) for v in outcomes) == 1

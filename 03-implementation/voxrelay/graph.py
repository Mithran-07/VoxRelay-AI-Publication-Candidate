"""Three-agent routing with injected persistence and service ports."""

import asyncio
from collections import defaultdict
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Any, Protocol
from uuid import UUID, uuid5

from langgraph.checkpoint.base import BaseCheckpointSaver, empty_checkpoint
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt

from . import contracts as c
from .calling import (
    CallingAgent,
    CallRepository,
    can_contact,
    classify_key,
    inbound_flags,
    result,
)
from .clock import IST, Clock
from .config import Settings
from .contracts import (
    Action as A,
)
from .contracts import (
    CallOutcome as IVR,
)
from .contracts import (
    CallStatus as Status,
)
from .contracts import (
    ProposalSource as Source,
)
from .decision import (
    Checks,
    DecisionAgent,
    Evidence,
    OfferBinding,
    Reason,
    Repository,
    Skills,
    child_key,
    propose,
)
from .detail import DetailAgent, Extractor, Guards, Retriever, clarification, safe_text


class Stores(Repository, CallRepository, Protocol):
    async def audit_snapshot(self, call_id: UUID) -> c.AuditSnapshot: ...


class Audit(Protocol):
    async def write(self, snapshot: c.AuditSnapshot) -> c.AuditStatus: ...


class Policy(Checks, Guards, Protocol): ...


class State(c.VoxRelayState, total=False):
    clarified: bool
    signals: dict[str, Any]
    detail_outcome: dict[str, Any] | None
    transcript: list[dict[str, Any]]
    failure: str | None
    request_hash: str
    request_time: str
    turn_ids: list[str]
    receipts: dict[str, dict[str, Any]]
    review_code: str | None
    recovery_reason: str | None


def dump(model):
    return model.model_dump(mode="json")


def read(kind, payload):
    import json

    return kind.model_validate_json(json.dumps(payload))


def thread(s: c.Snapshot) -> dict:
    i = s.identity
    if i.thread_id != f"visit:{i.visit_id}:call:{i.call_id}":
        raise c.InvalidTransitionError("Wrong thread.")
    return {"configurable": {"thread_id": i.thread_id}}


def update(s: c.Snapshot) -> dict:
    return {
        "expected_version": s.version,
        "current_slot": dump(s.slot),
        "current_visit_status": s.booking_status.value,
        "do_not_call": s.do_not_call,
    }


def initial(s: c.Snapshot, attempt: c.Attempt) -> State:
    ident = dump(s.identity)
    return {
        **ident,
        **update(s),
        "preferred_language": s.language.value,
        "idempotency_key": child_key(attempt.request_key, "start"),
        "status": Status.AWAITING_KEY.value,
        "attempts": 0,
        "request_hash": c.compute_request_fingerprint("start", s.identity.visit_id, dump(attempt)),
        "receipts": {},
        "turn_ids": [],
        "transcript": [],
        "clarified": False,
    }


def waiting(state: State) -> dict:
    """A pause is pure. Only validated, redacted input is supplied by GraphService."""
    event = interrupt({"call_id": state["call_id"], "status": state["status"]})
    turn = read(c.Turn, event["turn"])
    return {**event, "turn_ids": state["turn_ids"] + [str(turn.turn_id)], "failure": None}


def human_wait(state: State) -> dict:
    event = interrupt(
        {
            "ticket": state["escalation_id"],
            "reason": state["review_code"],
            "version": state["expected_version"],
            "actions": ["RETAIN_UNCONFIRMED", "CANCEL_VISIT", "CONFIRM_VISIT", "RESCHEDULE_VISIT"],
        }
    )
    return {**event, "failure": None, "turn": None}


def after_audit(state: State) -> str:
    return {
        "awaiting_key": "AwaitKey",
        "awaiting_details": "CollectText",
        "paused": "HumanHandoffWait",
    }.get(state["status"], END)


def as_update(r: c.TurnResult) -> dict:
    return {
        "result": dump(r),
        "status": r.status.value,
        "reply_message": r.reply,
        "escalation_id": str(r.ticket_id) if r.ticket_id else None,
    }


def after_call(state: State) -> str:
    if state.get("ivr_outcome") in {IVR.NO_ANSWER, IVR.CANCELLED_KEY_2}:
        return "DecisionAgent"
    return "Audit"


def after_checks(state: State) -> str:
    route = state["detail_outcome"]["next_route"]
    if route in {"clarify", "answer", "suppress"}:
        return "Audit"
    if route in {"confirm", "move", "opt_out"}:
        return "DecisionAgent"
    return "PrepareEscalation"


class GraphService:
    def __init__(
        self,
        repo: Stores,
        policy: Policy,
        extractor: Extractor,
        retriever: Retriever,
        audit: Audit,
        clock: Clock,
        skills: Skills,
        saver: BaseCheckpointSaver,
        *,
        persist_collection: bool = False,
    ):
        self.repo, self.policy, self.audit, self.clock = repo, policy, audit, clock
        self.calling = CallingAgent(repo, policy)
        self.detail = {k: DetailAgent(extractor, retriever, policy, key=k) for k in ("1", "3")}
        self.decision = DecisionAgent(repo, policy, clock, skills)
        self._locks = defaultdict(asyncio.Lock)
        self.persist_collection = persist_collection
        self.saver = saver
        self.decision.on_offer = self._remember_offer
        self.graph = self.build_graph(saver)

    @staticmethod
    def _offer_config(token):
        return {"configurable": {"thread_id": f"offer:{token}", "checkpoint_ns": ""}}

    async def _remember_offer(self, token: UUID, binding: OfferBinding):
        # Small lookup checkpoint. The repository still rechecks token and release under lock.
        checkpoint = empty_checkpoint()
        checkpoint["channel_values"] = {
            "binding": {
                "identity": dump(binding.identity),
                "version": binding.version,
                "slot": dump(binding.slot),
                "customer": str(binding.customer),
                "waitlist_id": str(binding.waitlist_id),
            }
        }
        checkpoint["channel_versions"] = {"binding": 1}
        await self.saver.aput(
            self._offer_config(token),
            checkpoint,
            {"source": "update", "step": 0, "parents": {}},
            {"binding": 1},
        )

    async def _restore_offer(self, token: UUID):
        if token not in self.decision.offers:
            stored = await self.saver.aget(self._offer_config(token))
            if stored:
                b = stored["channel_values"]["binding"]
                self.decision.offers[token] = OfferBinding(
                    read(c.Identity, b["identity"]),
                    b["version"],
                    read(c.Slot, b["slot"]),
                    UUID(b["waitlist_id"]),
                    UUID(b["customer"]),
                )
        return self.decision.offers.get(token)

    def build_graph(self, saver: BaseCheckpointSaver):
        g = StateGraph(State)
        for name, fn in {
            "ConsentPreCheck": self.precheck,
            "CallingAgent": self.call,
            "AwaitKey": waiting,
            "CollectText": waiting,
            "PreLLMTextGuards": self.scan,
            "DetailAgent": self.collect,
            "TrustGuardPostCheck": self.postcheck,
            "DecisionAgent": self.decide,
            "PrepareEscalation": self.decide,
            "Audit": self.write_audit,
            "HumanHandoffWait": human_wait,
        }.items():
            g.add_node(name, fn)
        for a, b in [
            (START, "ConsentPreCheck"),
            ("AwaitKey", "ConsentPreCheck"),
            ("CollectText", "PreLLMTextGuards"),
            ("DetailAgent", "TrustGuardPostCheck"),
            ("PrepareEscalation", "Audit"),
            ("HumanHandoffWait", "DecisionAgent"),
        ]:
            g.add_edge(a, b)
        g.add_conditional_edges(
            "ConsentPreCheck",
            lambda s: "Audit" if s["status"] == "suppressed" else "CallingAgent",
            ["Audit", "CallingAgent"],
        )
        g.add_conditional_edges("CallingAgent", after_call, ["DecisionAgent", "Audit"])
        g.add_conditional_edges(
            "PreLLMTextGuards",
            lambda s: "TrustGuardPostCheck" if s.get("detail_outcome") else "DetailAgent",
            ["TrustGuardPostCheck", "DetailAgent"],
        )
        g.add_conditional_edges(
            "TrustGuardPostCheck", after_checks, ["DecisionAgent", "PrepareEscalation", "Audit"]
        )
        g.add_conditional_edges(
            "DecisionAgent",
            lambda s: "HumanHandoffWait" if s.get("failure") else "Audit",
            ["HumanHandoffWait", "Audit"],
        )
        g.add_conditional_edges(
            "Audit", after_audit, ["AwaitKey", "CollectText", "HumanHandoffWait", END]
        )
        return g.compile(checkpointer=saver)

    async def fresh(self, state: State, *, check_version=True) -> c.Snapshot:
        s = await self.repo.load(UUID(state["call_id"]))
        if any(state[k] != v for k, v in dump(s.identity).items()):
            raise c.InvalidTransitionError("Mismatched call.")
        if check_version and s.version != state["expected_version"] and not s.do_not_call:
            raise c.StaleVersionError()
        return s

    async def precheck(self, state: State) -> dict:
        s = await self.fresh(state)
        if not can_contact(self.policy, s):
            event = uuid5(s.identity.call_id, state["idempotency_key"])
            return {
                **update(s),
                **as_update(await self.calling.suppress(s, event)),
                "ivr_outcome": IVR.SUPPRESSED_DNC.value,
            }
        return {}

    async def call(self, state: State) -> dict:
        s = await self.fresh(state)
        if not state.get("turn"):
            return as_update(result(s, Status.AWAITING_KEY, c.IVR_PROMPT_EXACT))
        t = read(c.Turn, state["turn"])
        r = await self.calling.record(s, t, state["attempts"])
        outcome = IVR.SUPPRESSED_DNC if r.status == Status.SUPPRESSED else classify_key(t.value)
        return {
            **as_update(r),
            "ivr_outcome": outcome.value,
            "attempts": state["attempts"] + int(outcome == IVR.INVALID_KEYPAD),
        }

    async def scan(self, state: State) -> dict:
        s = await self.fresh(state)
        signals = read(c.Flags, state["signals"])
        route = None
        if signals.hazard:
            route = Reason.URGENT_SAFETY_HAZARD.value
        elif s.do_not_call:
            route = "suppress"
        elif signals.opt_out:
            route = "opt_out"
        if route:
            outcome = c.DetailOutcome(
                flags=signals,
                next_route=route,
                reason="The inbound safety and consent check stopped routine collection.",
            )
            return {
                "detail_outcome": dump(outcome),
                "extraction_source": "trustguard_deterministic_fast_path",
                **update(s),
            }
        return {"detail_outcome": None}

    async def collect(self, state: State) -> dict:
        s = await self.fresh(state)
        key = {IVR.CONFIRMED_KEY_1: "1", IVR.RESCHEDULE_KEY_3: "3"}[state["ivr_outcome"]]
        prior = (
            read(c.DetailExtraction, state["extracted_detail"])
            if state.get("extracted_detail")
            else None
        )
        out = await self.detail[key].collect(
            s, read(c.Turn, state["turn"]), previous=prior, clarified=state["clarified"]
        )
        source = getattr(self.detail[key].extractor, "source", "structured_extractor")
        return {"detail_outcome": dump(out), "extraction_source": source}

    async def postcheck(self, state: State) -> dict:
        s = await self.fresh(state, check_version=False)
        out = read(c.DetailOutcome, state["detail_outcome"])
        route = out.next_route
        updates = {
            "signals": dump(out.flags),
            "extracted_detail": dump(out.extraction) if out.extraction else None,
        }
        if out.answer:
            updates.update(
                rag_answer=out.answer.text,
                rag_abstained=out.answer.abstained,
                rag_evidence=[dump(x) for x in out.answer.evidence],
            )
        if route in {"clarify", "answer", "suppress"}:
            if route == "suppress" or not can_contact(self.policy, s):
                reply = await self.calling.suppress(s, UUID(state["turn"]["turn_id"]))
                return {**updates, **as_update(reply), "ivr_outcome": IVR.SUPPRESSED_DNC.value}
            message = out.reason
            if out.answer:
                message = out.answer.text
                for citation in out.answer.citations:
                    if f"[{citation}]" not in message:
                        message += f" [{citation}]"
                if out.missing_fields:
                    message += " " + clarification(
                        out.extraction.detected_language, out.missing_fields
                    )
            if self.persist_collection:
                # Commit a distinct collection event before sending the next prompt.
                # Reuse the checkpoint version when recovering an interrupted write.
                request = propose(
                    s.model_copy(update={"version": state["expected_version"]}),
                    A.REQUEST_CLARIFICATION,
                    "Awaiting the remaining customer details.",
                    Source.SYSTEM,
                    state["request_hash"],
                    flags=out.flags,
                )
                saved = await self.decision.execute(
                    request, Evidence(IVR(state["ivr_outcome"])), key=state["idempotency_key"]
                )
                s = await self.fresh(state, check_version=False)
                if s.version != saved.decision.version:
                    raise c.StaleVersionError()
                updates.update(update(s))
            reply = result(s, Status.AWAITING_DETAILS, message)
            updates.update(
                as_update(reply.model_copy(update={"extraction": out.extraction})),
                clarified=state["clarified"] or route == "clarify",
            )
        return updates

    async def decide(self, state: State) -> dict:
        if state.get("human_resolution"):
            try:
                d = await self.decision.resolve(
                    UUID(state["escalation_id"]),
                    read(c.Resolution, state["human_resolution"]),
                    state["idempotency_key"],
                )
            except (c.InvalidTransitionError, c.StaleVersionError, c.SlotConflictError) as exc:
                return {"failure": exc.code, "human_resolution": None}
            s = await self.fresh(state, check_version=False)
            reply = result(s, Status.COMPLETE, d.reason).model_copy(
                update={"decision": d, "ticket_id": UUID(state["escalation_id"])}
            )
            return {**update(s), **as_update(reply)}
        s = await self.fresh(state, check_version=False)
        # Build the original request from the checkpoint even after an uncertain commit.
        base = s.model_copy(
            update={
                "version": state["expected_version"],
                "slot": read(c.Slot, state["current_slot"]),
            }
        )
        key = IVR(state["ivr_outcome"])
        detail = (
            read(c.DetailOutcome, state["detail_outcome"]) if state.get("detail_outcome") else None
        )
        code = None
        if key == IVR.NO_ANSWER:
            p = propose(
                base,
                A.RETAIN_UNCONFIRMED,
                "No answer. The visit remains unconfirmed.",
                Source.SYSTEM,
                key.value,
            )
        elif key == IVR.CANCELLED_KEY_2:
            p = propose(
                base,
                A.CANCEL_VISIT,
                "The visit was cancelled at the customer’s request.",
                Source.KEYPAD,
                key.value,
            )
        elif detail and detail.next_route == "opt_out":
            p = propose(
                base,
                A.MARK_DO_NOT_CALL,
                "Calls stopped. The booking is on hold.",
                Source.CUSTOMER,
                key.value,
                flags=detail.flags,
            )
        elif detail and detail.next_route in {"confirm", "move"}:
            move = detail.next_route == "move"
            start = datetime.fromisoformat(detail.extraction.preferred_slot_iso)
            slot = c.Slot(
                technician_id=base.slot.technician_id, start=start, end=start + timedelta(hours=1)
            )
            p = propose(
                base,
                A.RESCHEDULE_VISIT if move else A.CONFIRM_VISIT,
                "The visit was moved to the requested time."
                if move
                else "The customer confirmed the original time.",
                Source.CUSTOMER,
                key.value,
                slot=slot,
                flags=detail.flags,
            )
        elif detail:
            code = Reason(detail.next_route)
            p = propose(
                base, A.ESCALATE_HUMAN, detail.reason, Source.SYSTEM, key.value, flags=detail.flags
            )
        else:
            raise c.InvalidTransitionError("Missing decision evidence.")
        saved = await self.decision.execute(
            p, Evidence(key, detail.extraction if detail else None, code), state["idempotency_key"]
        )
        rec = await self.decision.recover(s.identity, saved)
        live = await self.fresh(state, check_version=False)
        d = saved.decision
        message = d.reason
        if d.action == A.MARK_DO_NOT_CALL:
            message = "Calls stopped. Your booking is on hold."
        if saved.ticket_id:
            ticket = await self.repo.load_ticket(saved.ticket_id)
            code = ticket.reason_code
            if code == Reason.URGENT_SAFETY_HAZARD:
                message = "Keep clear of the appliance. Urgent human review requested."
            elif code == Reason.UNKNOWN_PRICE_OR_FAQ:
                message = "I don’t know the exact repair cost. Sent for human review."
            elif code == Reason.AMBIGUOUS_TIME:
                options = await self.options(live)
                message = "The time is unclear. Sent for review." + (
                    " Available options in IST include " + ", ".join(options) + "."
                    if options
                    else ""
                )
            else:
                message += " Sent for review."
            if detail and detail.flags.opt_out:
                message += " Further calls are stopped."
        if rec.pending:
            message += " " + rec.reason
        reply = result(live, Status.PAUSED if saved.ticket_id else Status.COMPLETE, message)
        reply = reply.model_copy(
            update={
                "decision": d,
                "ticket_id": saved.ticket_id,
                "offer_token": rec.offer.offer_token if rec.offer else None,
                "extraction": detail.extraction if detail else None,
            }
        )
        return {
            **update(live),
            **as_update(reply),
            "proposal": dump(p),
            "review_code": code.value if code else None,
            "recovery_reason": rec.reason,
        }

    async def options(self, s: c.Snapshot) -> list[str]:
        times = []
        for hour in range(8, 20):
            start = datetime.combine(s.identity.service_date, datetime.min.time(), IST).replace(
                hour=hour
            )
            target = c.Slot(
                technician_id=s.slot.technician_id, start=start, end=start + timedelta(hours=1)
            )
            if await self.decision._available(s, target):
                times.append(start.strftime("%H:%M"))
            if len(times) == 2:
                break
        return times

    async def write_audit(self, state: State) -> dict:
        transcript = list(state["transcript"])
        turn = state.get("turn")
        # A retry after a successful Mongo write must serialize the same transcript.
        now = (
            datetime.fromisoformat(state["request_time"])
            if state.get("request_time")
            else self.clock.now_utc()
        )
        if turn and state["status"] != "suppressed":
            t = read(c.Turn, turn)
            transcript.append(
                dump(
                    c.TranscriptEntry(
                        turn_id=str(t.turn_id),
                        speaker="customer",
                        instant=now,
                        text=t.value if t.kind == c.TurnKind.TEXT else None,
                        keypad=t.value if t.kind == c.TurnKind.KEYPAD else None,
                    )
                )
            )
        transcript.append(
            dump(
                c.TranscriptEntry(
                    turn_id=state["idempotency_key"],
                    speaker="agent",
                    instant=now,
                    text=state["reply_message"],
                )
            )
        )
        r = read(c.TurnResult, state["result"])
        status = await self._persist_audit(state, transcript)
        if r.status == Status.PAUSED and status == c.AuditStatus.AUDIT_UNAVAILABLE:
            # The ticket is committed. Only enter the interrupt after a durable audit.
            r = r.model_copy(
                update={
                    "status": Status.FAILED,
                    "reply": "The review ticket is saved, but audit storage is unavailable.",
                }
            )
        receipt = dump(r.model_copy(update={"audit_status": status}))
        records = {
            **state["receipts"],
            state["idempotency_key"]: {"hash": state["request_hash"], "result": receipt},
        }
        return {
            **as_update(r),
            "audit_status": status.value,
            "result": receipt,
            "receipts": records,
            "transcript": transcript,
        }

    async def _persist_audit(self, state, transcript):
        r = read(c.TurnResult, state["result"])
        snapshot = await self.repo.audit_snapshot(r.call_id)
        if snapshot.correlation_id != r.correlation_id:
            raise c.InvalidTransitionError("Mismatched audit.")
        payload = {
            **dump(snapshot),
            "transcript": transcript,
            "extracted_json": state.get("extracted_detail"),
            "extraction_source": state.get("extraction_source", "deterministic"),
            "llm_invoked": state.get("extraction_source") == "structured_extractor",
            "rag_evidence": state.get("rag_evidence", []),
            "rag_abstained": state.get("rag_abstained", False),
            "trustguard_checks": state.get("signals", {}),
        }
        try:
            clean = read(c.AuditSnapshot, self.policy.privacy(payload))
            status = await self.audit.write(clean)
        except (ValueError, c.ContractError, c.PersistenceUnavailableError, OSError, TimeoutError):
            status = c.AuditStatus.AUDIT_UNAVAILABLE
        return status

    async def _invoke(self, config, request) -> c.TurnResult:
        state = await self.graph.ainvoke(request, config=config)
        if state.get("failure"):
            error = {
                c.StaleVersionError.code: c.StaleVersionError,
                c.SlotConflictError.code: c.SlotConflictError,
            }.get(state["failure"], c.InvalidTransitionError)
            raise error("The ticket remains open.")
        return read(c.TurnResult, state["result"])

    @staticmethod
    def _prior(state, key, fp) -> c.TurnResult | None:
        saved = state.get("receipts", {}).get(key)
        if saved:
            if saved["hash"] != fp:
                raise c.IdempotencyConflictError()
            return read(c.TurnResult, saved["result"])

    async def start(self, attempt: c.Attempt) -> c.TurnResult:
        bound = await self.repo.start(attempt)
        config = thread(bound)
        async with self._locks[bound.identity.thread_id]:
            start = initial(bound, attempt)
            start["request_time"] = self.clock.now_utc().isoformat()
            checkpoint = await self.graph.aget_state(config)
            prior = self._prior(checkpoint.values, start["idempotency_key"], start["request_hash"])
            if prior:
                return prior
            if checkpoint.values:
                if checkpoint.values.get("request_hash") != start["request_hash"]:
                    raise c.InvalidTransitionError()
                return await self._invoke(config, None)
            return await self._invoke(config, start)

    async def submit(self, turn: c.Turn, key: str) -> c.TurnResult:
        s = await self.repo.load(turn.call_id)
        config = thread(s)
        async with self._locks[s.identity.thread_id]:
            cp = await self.graph.aget_state(config)
            st = cp.values
            stage = child_key(key, "turn")
            fp = c.compute_request_fingerprint("turn", turn.call_id, dump(turn))
            prior = self._prior(st, stage, fp)
            if prior:
                return prior
            if (
                cp.next
                and cp.next[0] not in {"AwaitKey", "CollectText"}
                and st.get("idempotency_key") == stage
            ):
                if st.get("request_hash") != fp:
                    raise c.IdempotencyConflictError()
                return await self._invoke(config, None)
            need = "CollectText" if turn.kind == c.TurnKind.TEXT else "AwaitKey"
            if cp.next != (need,) or str(turn.turn_id) in st["turn_ids"]:
                raise c.InvalidTransitionError("Wrong input or repeated turn.")
            await self.fresh(st)
            event = {"idempotency_key": stage, "request_hash": fp, "turn": dump(turn)}
            event["request_time"] = self.clock.now_utc().isoformat()
            if turn.kind == c.TurnKind.TEXT:
                signals = inbound_flags(self.policy, turn.value)
                event["signals"] = dump(signals)
                event["turn"]["value"] = safe_text(self.policy, turn.value)
            return await self._invoke(config, Command(resume=event))

    async def resume(self, ticket: UUID, resolution: c.Resolution, key: str) -> c.TurnResult:
        current = await self.repo.load_ticket(ticket)
        async with self._locks[current.thread_id]:
            current = await self.repo.load_ticket(ticket)
            config = thread(await self.repo.load(current.identity.call_id))
            cp = await self.graph.aget_state(config)
            state = cp.values
            if (
                current.thread_id != current.identity.thread_id
                or state.get("thread_id") != current.thread_id
                or state.get("escalation_id") != str(ticket)
            ):
                raise c.InvalidTransitionError("Wrong ticket or thread.")
            stage = child_key(key, "human")
            fp = c.compute_request_fingerprint("resolution", ticket, dump(resolution))
            prior = self._prior(state, stage, fp)
            if prior:
                return prior
            if cp.next in {("DecisionAgent",), ("Audit",)} and state["idempotency_key"] == stage:
                if state["request_hash"] != fp:
                    raise c.IdempotencyConflictError()
                return await self._invoke(config, None)
            if current.status not in {c.EscalationStatus.OPEN, c.EscalationStatus.IN_REVIEW}:
                raise c.ResolutionConsumedError()
            if cp.next != ("HumanHandoffWait",):
                raise c.InvalidTransitionError("No active interruption.")
            if resolution.expected_version != current.version:
                raise c.StaleVersionError()
            payload = self.policy.privacy(dump(resolution))
            checked = read(c.Resolution, payload)
            if (checked.action, checked.slot, checked.expected_version) != (
                resolution.action,
                resolution.slot,
                resolution.expected_version,
            ):
                raise c.InvalidTransitionError("Resolution changed.")
            return await self._invoke(
                config,
                Command(
                    resume={
                        "human_resolution": payload,
                        "request_time": self.clock.now_utc().isoformat(),
                        "idempotency_key": stage,
                        "request_hash": fp,
                    }
                ),
            )

    async def accept(self, waitlist_id: UUID, reply: c.OfferReply, key: str) -> c.DecisionResult:
        async with self._locks[waitlist_id]:
            binding = await self._restore_offer(reply.offer_token)
            decision = await self.decision.accept(waitlist_id, reply, key)
            if binding:
                cp = await self.graph.aget_state(
                    {"configurable": {"thread_id": binding.identity.thread_id}}
                )
                if cp.values:
                    await self._persist_audit(cp.values, cp.values["transcript"])
            return decision


@asynccontextmanager
async def persistent_service(
    settings: Settings,
    policy: Policy,
    extractor: Extractor,
    retriever: Retriever,
    clock: Clock,
    skills: Skills,
):
    """Open one graph worker after setup has initialized the configured schema."""
    import psycopg
    from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
    from psycopg.rows import dict_row

    from .audit import AuditStore
    from .db import VisitRepository

    repo = VisitRepository.from_settings(settings, clock=clock)
    store = AuditStore.from_settings(settings)
    try:
        await store.ensure_indexes()
        async with await psycopg.AsyncConnection.connect(
            settings.pg_dsn(),
            autocommit=True,
            row_factory=dict_row,
            options=f"-c search_path={settings.pg_schema},public",
        ) as conn:
            yield GraphService(
                repo,
                policy,
                extractor,
                retriever,
                store,
                clock,
                skills,
                AsyncPostgresSaver(conn),
                persist_collection=True,
            )
    finally:
        await store.close()


class ApplicationServices:
    """Bind the API ports to the single worker owned by the application lifespan."""

    def __init__(self, settings: Settings, clock: Clock):
        self.settings = settings
        self.clock = clock
        self.service: GraphService | None = None
        self.waitlist_ids: tuple[UUID, ...] = ()

    def worker(self) -> GraphService:
        if self.service is None:
            raise c.PersistenceUnavailableError("The workflow is unavailable.")
        return self.service

    async def start(self, attempt: c.Attempt) -> c.TurnResult:
        return await self.worker().start(attempt)

    async def submit(self, turn: c.Turn, key: str) -> c.TurnResult:
        return await self.worker().submit(turn, key)

    async def resume(self, ticket: UUID, resolution: c.Resolution, key: str) -> c.TurnResult:
        return await self.worker().resume(ticket, resolution, key)

    async def accept(self, waitlist_id: UUID, reply: c.OfferReply, key: str) -> c.DecisionResult:
        return await self.worker().accept(waitlist_id, reply, key)

    async def schedule(self, day):
        return await self.worker().repo.schedule(day)

    async def active_offers(self, day):
        rows = [await self.worker().repo.load_offer(wid) for wid in self.waitlist_ids]
        return [
            row
            for row in rows
            if row.service_date == day
            and row.status == "offered"
            and row.expires_at
            and row.expires_at > self.clock.now_utc()
        ]

    async def health(self) -> dict[str, bool]:
        import psycopg
        from pymongo.errors import PyMongoError
        from .setup import REQUIRED_BUSINESS_TABLES

        checks = dict(
            postgres_ready=False, mongodb_ready=False, migration_ready=False, graph_ready=False
        )
        if self.service is None:
            return checks
        try:
            async with await psycopg.AsyncConnection.connect(
                self.settings.pg_dsn(), connect_timeout=3
            ) as conn:
                cur = await conn.execute(
                    "SELECT table_name FROM information_schema.tables WHERE table_schema=%s",
                    (self.settings.pg_schema,),
                )
                tables = {row[0] for row in await cur.fetchall()}
                checks["postgres_ready"] = True
                checks["migration_ready"] = set(REQUIRED_BUSINESS_TABLES) <= tables
                checks["graph_ready"] = "checkpoints" in tables and self.service.graph is not None
        except (psycopg.Error, OSError, TimeoutError):
            pass
        try:
            await self.service.audit.collection.database.command("ping")
            checks["mongodb_ready"] = True
        except (PyMongoError, OSError, TimeoutError):
            pass
        return checks


def create_application(settings: Settings | None = None, clock: Clock | None = None):
    """Uvicorn factory. Offline simulation is the default, including with local keys present."""
    import json
    import os
    from .api import create_app
    from .clock import SystemClock
    from .config import load_settings
    from .detail import OfflineExtractor
    from .gemini import GeminiExtractor
    from .rag import DeterministicEmbeddings, GeminiEmbeddingsAdapter, KnowledgeRetriever
    from .setup import SCENARIO_FIXTURE_PATH
    from .tracing import configure_tracing
    from .trustguard import TrustGuard

    settings = settings or load_settings()
    clock = clock or SystemClock()
    mode = os.getenv("VOXRELAY_MODE", "offline")
    if mode not in ("offline", "live"):
        raise c.ContractError("VOXRELAY_MODE must be offline or live.")
    if mode == "live" and (not settings.live_enabled or not settings.effective_google_api_key()):
        raise c.ContractError("Live mode requires VOXRELAY_LIVE_ENABLED and a Google API key.")
    policy = TrustGuard()
    tracing = configure_tracing(
        settings.model_copy(update={"langsmith_tracing": False}),
        privacy_fn=policy.privacy,
        apply_env=True,
    )
    os.environ["LANGCHAIN_TRACING_V2"] = "false"
    ports = ApplicationServices(settings, clock)
    app = create_app(
        graph=ports,
        schedule_reader=ports,
        offers_reader=ports,
        clock=clock,
        health_check=ports.health,
        tracing_config=tracing,
    )
    app.state.mode = mode
    app.state.services = ports
    original_lifespan = app.router.lifespan_context

    @asynccontextmanager
    async def lifespan(application):
        seed = json.loads(SCENARIO_FIXTURE_PATH.read_text(encoding="utf-8"))
        skills = {
            UUID(t["technician_id"]): set(t["supported_appliances"])
            for t in seed["technicians"]
            if t["active"]
        }
        ports.waitlist_ids = tuple(UUID(w["waitlist_id"]) for w in seed["waiting_list"])
        if mode == "live":
            extractor = GeminiExtractor.from_settings(settings)
            embeddings = GeminiEmbeddingsAdapter.from_settings(settings)
        else:
            extractor = OfflineExtractor()
            embeddings = DeterministicEmbeddings()
        retriever = KnowledgeRetriever.from_fixture(embeddings)
        if mode == "offline":
            await retriever.build_index()
        async with persistent_service(
            settings, policy, extractor, retriever, clock, skills
        ) as service:
            ports.service = service
            try:
                if not all((await ports.health()).values()):
                    raise c.PersistenceUnavailableError(
                        "Initialize local stores with python -m voxrelay.setup init."
                    )
                async with original_lifespan(application):
                    yield
            finally:
                ports.service = None

    app.router.lifespan_context = lifespan
    return app

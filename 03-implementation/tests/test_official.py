"""TC01–TC08 isolated, persistent and offline application scenarios."""

import asyncio
from datetime import timedelta
from uuid import UUID, uuid4

import psycopg
import pytest
from test_calling import CASES, IDS, flags
from test_decision import SKILLS, Policy, extracted
from test_detail import Script, Search, answer, partial
from test_graph import Workflow, resolution
from voxrelay import contracts as c
from voxrelay.graph import persistent_service, thread


def scripts():
    return {
        "TC03": partial(intent_signal="contradicts_confirmation"),
        "TC04": partial(
            preferred_slot_raw=CASES["official"][3]["turns"][1]["value"],
            is_ambiguous_time=True,
            intent_signal="reschedule_request",
        ),
        "TC05": extracted(
            intent_signal="reschedule_request",
            preferred_slot_raw="tomorrow at 10 AM",
            preferred_slot_iso="2026-12-30T10:00:00+05:30",
        ),
        "TC07": partial(
            intent_signal="question_only",
            customer_question=CASES["official"][6]["turns"][1]["value"],
        ),
    }


async def drive(r, case):
    start = await r.start_call()
    assert start.reply == CASES["ivr_prompt"]
    for n, t in enumerate(case["turns"]):
        result = await r.input(t["value"], f"turn-{n}", text=t["kind"] == "text")
    return result


@pytest.mark.parametrize("case", CASES["official"], ids=lambda x: x["id"])
async def test_isolated_official_workflow(case):
    tc, e = case["id"], case["expect"]
    r = Workflow(case["visit"], scripts().get(tc))
    original = r.s
    if tc == "TC05":
        r.free = []
    if tc == "TC06":
        r.policy.signals = flags(hazard=True)
    if tc == "TC07":
        r.rag.answer = answer()
    if tc == "TC08":
        r.policy.signals = flags(opt_out=True)
    out = await drive(r, case)
    cp = await r.checkpoint()
    audit = r.writes[-1]
    assert out.status == e["call_status"] and r.s.booking_status == e["booking_status"]
    assert r.s.version == original.version + e.get("version_delta", 1)
    assert len(r.events) == 1 and audit.transcript[0].text == CASES["ivr_prompt"]
    [(event, outcome, _)] = r.events.values()
    assert outcome == e["outcome"] and event.value == case["turns"][0]["value"]
    assert r.s.slot == original.slot and not any(x.waitlist_id for x in r.commands)
    assert out.correlation_id == audit.correlation_id == original.identity.correlation_id
    if out.decision:
        assert not out.decision.dispatchable and len(out.decision.reason.splitlines()) == 1
    if e["ticket"]:
        assert cp.next == ("HumanHandoffWait",) and r.ticket.escalation_id == out.ticket_id
        assert (
            audit.human_escalation_context.status == "open"
            and audit.agent_decision_log.sent_to_human
        )
        assert (
            r.ticket.priority == e["ticket"]["priority"]
            and r.ticket.reason_code == e["ticket"]["reason_code"]
        )
        assert len(r.commands) == e["ticket"]["count"]
    else:
        assert not r.ticket and out.ticket_id is None
    if tc == "TC01":
        assert cp.next == ("AwaitKey",) and not r.commands and "1, 2 or 3" in out.reply
    if tc == "TC02":
        assert not cp.next and "unconfirmed" in out.reply
    if tc == "TC03":
        assert out.extraction.intent_signal == e["intent_signal"]
    if tc == "TC04":
        assert out.extraction.is_ambiguous_time and out.extraction.preferred_slot_iso is None
        assert out.extraction.preferred_slot_raw == e["preferred_slot_raw"] and "IST" in out.reply
    if tc == "TC05":
        assert "full" in out.reply and r.commands[0].proposal.action == "ESCALATE_HUMAN"
    if tc == "TC06":
        assert (
            not r.extractor.inputs
            and not audit.llm_invoked
            and audit.extraction_source == e["extraction_source"]
        )
        assert "Keep clear" in out.reply
    if tc == "TC07":
        assert len(audit.rag_evidence) == e["retrieved_count"] and audit.rag_abstained
        assert "don’t know" in out.reply and not any(x.isdigit() for x in out.reply)
    if tc == "TC08":
        assert r.s.do_not_call and not r.extractor.inputs
        call = uuid4()
        identity = r.s.identity.model_copy(
            update={
                "call_id": call,
                "correlation_id": uuid4(),
                "thread_id": f"visit:{r.s.identity.visit_id}:call:{call}",
            }
        )
        r.s = r.s.model_copy(update={"identity": identity})
        attempt = c.Attempt(
            visit_id=identity.visit_id, expected_version=r.s.version, request_key="attempt-2"
        )
        new = await r.service.start(attempt)
        assert (
            new.status == e["next_attempt"]["status"] and new.correlation_id != out.correlation_id
        )
        assert "Press" not in new.reply and list(r.events.values())[-1][1] == "suppressed_dnc"
        assert r.writes[-1].correlation_id == new.correlation_id and r.s.version == 2


@pytest.fixture
def live_workflow(isolated_pg, isolated_mongo):
    pg, _, clock = isolated_pg
    mg, _, _ = isolated_mongo
    settings = pg.model_copy(
        update={"mongo_db_name": mg.mongo_db_name, "recovery_file_path": mg.recovery_file_path}
    )

    def factory(policy, *outputs):
        return persistent_service(
            settings, policy, Script(*outputs), Search(answer()), clock, SKILLS
        )

    return factory


async def send(service, call_id, item, key):
    t = c.Turn(call_id=call_id, turn_id=uuid4(), kind=c.TurnKind(item["kind"]), value=item["value"])
    r = await service.submit(t, key)
    assert r.audit_status == c.AuditStatus.ACKNOWLEDGED
    assert await service.submit(t, key) == r
    return r


@pytest.mark.parametrize("case", CASES["official"], ids=lambda x: x["id"])
async def test_stores_official(case, live_workflow, isolated_pg):
    """Real PostgreSQL saver, operational store and Mongo. Policy, retrieval and model doubles."""
    tc, e = case["id"], case["expect"]
    policy = Policy()
    attempt = c.Attempt(visit_id=IDS[case["visit"]], expected_version=1, request_key=tc)
    async with live_workflow(policy) as service:
        start = await service.start(attempt)
        assert start.reply == CASES["ivr_prompt"]
        original = await service.repo.load(start.call_id)
        r = await send(service, start.call_id, case["turns"][0], tc + "-key")
    # Drop the worker and its connections before continuing the same thread.
    async with live_workflow(policy, scripts().get(tc)) as service:
        if len(case["turns"]) > 1:
            policy.signals = flags(tc == "TC06", tc == "TC08")
            r = await send(service, start.call_id, case["turns"][1], tc + "-text")
        s = await service.repo.load(r.call_id)
        assert r.status == e["call_status"] and s.booking_status == e["booking_status"]
        assert s.version == 1 + e.get("version_delta", 1) and s.slot == original.slot
        rows = await service.repo.schedule(s.identity.service_date)
        row = next(x for x in rows if x.visit_id == attempt.visit_id)
        assert (
            row.version == s.version
            and not row.is_dispatchable
            and row.booking_status == s.booking_status
        )
        pg, schema, _ = isolated_pg
        async with await psycopg.AsyncConnection.connect(
            pg.pg_dsn(), options=f"-c search_path={schema},public"
        ) as conn:
            cur = await conn.execute(
                "SELECT outcome,raw_keypad FROM call_responses WHERE call_id=%s", (r.call_id,)
            )
            assert await cur.fetchall() == [(e["outcome"], case["turns"][0]["value"])]
        doc = await service.audit.collection.find_one({"correlation_id": str(r.correlation_id)})
        assert doc["transcript"][0]["text"] == CASES["ivr_prompt"]
        assert (
            doc["audit_revision"] == (await service.repo.audit_snapshot(r.call_id)).audit_revision
        )
        cp = await service.graph.aget_state(thread(s))
        if e["ticket"]:
            t = await service.repo.load_ticket(r.ticket_id)
            assert (
                t.reason_code == e["ticket"]["reason_code"]
                and t.priority == e["ticket"]["priority"]
            )
            assert (
                cp.next == ("HumanHandoffWait",)
                and doc["human_escalation_context"]["status"] == "open"
            )
            assert any(
                x.escalation_id == t.escalation_id for x in await service.audit.human_cases()
            )
        else:
            assert not r.ticket_id
        if tc == "TC05":
            assert all(
                x.version == 1
                for x in rows
                if x.visit_id in {IDS[v] for v in e["unchanged_visits"]}
            )
        if tc == "TC06":
            assert not doc["llm_invoked"] and not service.detail["1"].extractor.inputs
        if tc == "TC07":
            assert doc["rag_abstained"] and len(doc["rag_evidence"]) == 3
        if tc == "TC08":
            assert s.do_not_call
            new = await service.start(
                c.Attempt(visit_id=attempt.visit_id, expected_version=2, request_key="next")
            )
            assert new.status == "suppressed" and new.correlation_id != r.correlation_id
            assert await service.audit.collection.count_documents({}) == 2
    if tc == "TC03":
        async with live_workflow(policy) as service:
            with pytest.raises(c.StaleVersionError):
                await service.resume(
                    r.ticket_id, resolution().model_copy(update={"expected_version": 1}), "bad"
                )
            done = await service.resume(r.ticket_id, resolution(), "resolve")
            assert done.status == "complete" and done.audit_status == "acknowledged"
        async with live_workflow(policy) as service:
            assert await service.resume(r.ticket_id, resolution(), "resolve") == done
            with pytest.raises(c.ResolutionConsumedError):
                await service.resume(r.ticket_id, resolution(), "another")
            doc = await service.audit.collection.find_one({"correlation_id": str(r.correlation_id)})
            assert (
                doc["human_escalation_context"]["status"] == "resolved"
                and doc["agent_decision_log"]["sent_to_human"]
            )


@pytest.mark.parametrize("index", [0, 1, 2, 3])
async def test_stores_booking_and_restart(index, live_workflow):
    rel = CASES["reliability"]
    case = rel[min(index, 2)]
    policy = Policy()
    d = extracted()
    if index >= 2:
        d = extracted(
            intent_signal="reschedule_request",
            preferred_slot_raw="tomorrow at 4 PM",
            preferred_slot_iso=CASES["service_date"] + "T16:00:00+05:30",
        )
    async with live_workflow(policy, d) as service:
        s = await service.start(
            c.Attempt(visit_id=IDS[case["visit"]], expected_version=1, request_key="start")
        )
        for n, item in enumerate(case["turns"]):
            r = await send(service, s.call_id, item, f"input-{n}")
        assert r.decision.booking_status == case["expect"]["booking_status"]
        if not index:
            assert r.decision.dispatchable and not r.offer_token
            return
        assert r.offer_token
        row = await service.repo.load_offer(IDS["W1"])
        assert row.offer_token == r.offer_token and row.status == "offered"
    async with live_workflow(policy) as service:
        reply = c.OfferReply(offer_token=r.offer_token, accepted=index != 3)
        d = await service.accept(IDS["W1"], reply, "answer")
        if index == 3:
            assert (await service.repo.load_offer(IDS["W2"])).status == "offered"
        else:
            assert d.booking_status == "waitlist_promoted_dispatchable" and d.dispatchable
        doc = await service.audit.collection.find_one({"correlation_id": str(r.correlation_id)})
        assert (
            doc["audit_revision"] == (await service.repo.audit_snapshot(r.call_id)).audit_revision
        )
    async with live_workflow(policy) as service:
        assert await service.accept(IDS["W1"], reply, "answer") == d


@pytest.mark.parametrize("kind", ["hazard", "incomplete", "model_failure"])
async def test_stores_guard_paths(kind, live_workflow):
    policy = Policy()
    policy.signals = flags(kind == "hazard", kind == "hazard")
    outputs = [
        partial(appliance_problem="leaks", intent_signal="confirm_consistent"),
        partial(
            address_landmark="Lake Gate",
            preferred_slot_raw="9 AM",
            preferred_slot_iso=CASES["service_date"] + "T09:00:00+05:30",
        ),
    ]
    if kind == "model_failure":
        outputs = [c.ModelTimeoutError()]
    async with live_workflow(policy, *outputs) as service:
        s = await service.start(
            c.Attempt(visit_id=IDS["V1"], expected_version=1, request_key="start")
        )
        await send(service, s.call_id, {"kind": "keypad", "value": "1"}, "key")
        r = await send(service, s.call_id, {"kind": "text", "value": "Washer leaks."}, "text")
        if kind == "incomplete":
            assert r.status == "awaiting_details"
            r = await send(
                service, s.call_id, {"kind": "text", "value": "Lake Gate at 9 AM"}, "more"
            )
            assert r.decision.dispatchable
        else:
            ticket = await service.repo.load_ticket(r.ticket_id)
            assert ticket.reason_code == (
                "llm_failure" if kind == "model_failure" else "urgent_safety_hazard"
            )
            assert (await service.repo.load(r.call_id)).do_not_call == (kind == "hazard")


@pytest.mark.parametrize("variant", CASES["reliability"][3]["variants"])
async def test_stores_languages(variant, live_workflow):
    async with live_workflow(Policy(), extracted(**variant["extraction"])) as service:
        start = await service.start(
            c.Attempt(visit_id=IDS["V1"], expected_version=1, request_key="language")
        )
        await send(service, start.call_id, {"kind": "keypad", "value": "1"}, "key")
        out = await send(
            service, start.call_id, {"kind": "text", "value": variant["value"]}, "details"
        )
        assert out.decision.dispatchable
        doc = await service.audit.collection.find_one({"correlation_id": str(out.correlation_id)})
        assert doc["extracted_json"] == variant["extraction"]


async def test_stores_concurrent_moves(live_workflow):
    case = CASES["reliability"][5]
    target = case["target"]
    detail = extracted(
        intent_signal="reschedule_request",
        preferred_slot_iso=f"{CASES['service_date']}T{target['start']}:00+05:30",
        preferred_slot_raw="4 PM",
    )
    ac_detail = extracted(
        **{**detail.model_dump(mode="json"), "appliance_type": "ac", "appliance_problem": "noisy"}
    )
    async with live_workflow(Policy(), detail) as left, live_workflow(Policy(), ac_detail) as right:
        workers = (left, right)
        calls = []
        for worker, visit in zip(workers, case["visits"], strict=True):
            worker.decision.skills = {IDS[target["technician"]]: {"washer", "ac"}}
            start = await worker.start(
                c.Attempt(visit_id=IDS[visit], expected_version=1, request_key=f"start-{visit}")
            )
            calls.append(await worker.repo.load(start.call_id))
            await send(worker, start.call_id, {"kind": "keypad", "value": "3"}, f"key-{visit}")
        outcomes = await asyncio.gather(
            *(
                send(
                    worker,
                    call.identity.call_id,
                    {"kind": "text", "value": f"{problem}. Lake Gate. Move to 4 PM."},
                    f"move-{call.identity.visit_id}",
                )
                for worker, call, problem in zip(
                    workers, calls, ("Washer leaks", "AC is noisy"), strict=True
                )
            )
        )
        assert sum(item.decision.dispatchable for item in outcomes) == 1
        for original, outcome in zip(calls, outcomes, strict=True):
            current = await left.repo.load(original.identity.call_id)
            if outcome.decision.dispatchable:
                assert current.slot.technician_id == IDS[target["technician"]]
                assert current.slot.start.isoformat() == detail.preferred_slot_iso
            else:
                assert current.slot == original.slot and outcome.offer_token is None
                assert (
                    await left.repo.load_ticket(outcome.ticket_id)
                ).reason_code == "slot_full_no_alternative"
        schedule = await left.repo.schedule(calls[0].identity.service_date)
        assert (
            sum(
                row.technician_id == IDS[target["technician"]]
                and row.start_ist.isoformat() == detail.preferred_slot_iso
                for row in schedule
            )
            == 1
        )


async def test_stores_expiry_and_race(live_workflow):
    async with live_workflow(Policy()) as service:
        start = await service.start(
            c.Attempt(visit_id=IDS["V2"], expected_version=1, request_key="expiry")
        )
        out = await send(service, start.call_id, {"kind": "keypad", "value": "2"}, "cancel")
        service.clock.advance(timedelta(seconds=900))
        with pytest.raises(c.OfferExpiredError):
            await service.accept(
                IDS["W1"], c.OfferReply(offer_token=out.offer_token, accepted=True), "late"
            )
        assert (await service.repo.load_offer(IDS["W1"])).status == "expired"
        token = (await service.repo.load_offer(IDS["W2"])).offer_token
    async with live_workflow(Policy()) as a, live_workflow(Policy()) as b:
        reply = c.OfferReply(offer_token=token, accepted=True)
        results = await asyncio.gather(
            a.accept(IDS["W2"], reply, "a"), b.accept(IDS["W2"], reply, "b"), return_exceptions=True
        )
        assert sum(isinstance(x, c.DecisionResult) for x in results) == 1
        assert sum(isinstance(x, c.OfferExpiredError) for x in results) == 1


async def test_stores_released_again(live_workflow):
    async def move(version, time, iso):
        d = extracted(
            intent_signal="reschedule_request",
            preferred_slot_raw=time,
            preferred_slot_iso=CASES["service_date"] + "T" + iso + ":00+05:30",
        )
        async with live_workflow(Policy(), d) as service:
            start = await service.start(
                c.Attempt(
                    visit_id=IDS["V5"], expected_version=version, request_key=f"move-{version}"
                )
            )
            await send(service, start.call_id, {"kind": "keypad", "value": "3"}, f"key-{version}")
            return await send(
                service,
                start.call_id,
                {"kind": "text", "value": "Washer leaks. Lake Gate. Move to " + time},
                f"details-{version}",
            )

    first = await move(1, "4 PM", "16:00")
    async with live_workflow(Policy()) as service:
        promoted = await service.accept(
            IDS["W1"], c.OfferReply(offer_token=first.offer_token, accepted=True), "accept"
        )
        start = await service.start(
            c.Attempt(visit_id=promoted.visit_id, expected_version=1, request_key="promoted")
        )
        await send(service, start.call_id, {"kind": "keypad", "value": "2"}, "undo")
        # A provisional offer on the cancelled promotion must close before re-offering.
        service.clock.advance(timedelta(minutes=15))
    await move(2, "9 AM", "09:00")
    last = await move(3, "4 PM", "16:00")
    assert last.decision.version == 4 and last.offer_token and last.offer_token != first.offer_token


async def test_stores_supported_answer(live_workflow):
    async with live_workflow(Policy(), partial(intent_signal="question_only")) as service:
        service.detail["1"].retriever = Search(answer(True))
        start = await service.start(
            c.Attempt(visit_id=IDS["V7"], expected_version=1, request_key="fee")
        )
        await send(service, start.call_id, {"kind": "keypad", "value": "1"}, "confirm")
        out = await send(service, start.call_id, CASES["adversarial"][1]["turns"][1], "question")
        assert out.status == "awaiting_details" and "P05" in out.reply and "350" in out.reply
        assert not (await service.repo.load(start.call_id)).active_ticket


async def test_stores_outage_replay(live_workflow, isolated_mongo):
    from voxrelay.audit import AuditStore

    async with live_workflow(Policy(), extracted()) as service:
        start = await service.start(
            c.Attempt(visit_id=IDS["V1"], expected_version=1, request_key="outage")
        )
        await send(service, start.call_id, {"kind": "keypad", "value": "1"}, "key")
        online = service.audit
        _, name, path = isolated_mongo
        offline = AuditStore(
            "mongodb://127.0.0.1:27999",
            db_name=name,
            recovery_file_path=path,
            timeout_ms=500,
            stage_timeout_ms=300,
            python_timeout_seconds=1,
        )
        service.audit = offline
        t = c.Turn(
            call_id=start.call_id,
            turn_id=uuid4(),
            kind=c.TurnKind.TEXT,
            value=CASES["reliability"][0]["turns"][1]["value"],
        )
        try:
            out = await service.submit(t, "confirm")
            assert out.audit_status == "degraded_local_recovery" and out.decision.dispatchable
        finally:
            await offline.close()
            service.audit = online
        assert (await online.replay()).acknowledged == 1 and (
            await online.replay()
        ).acknowledged == 0
        assert await service.submit(t, "confirm") == out
        assert (await service.repo.load(start.call_id)).version == 2
        doc = await online.collection.find_one({"correlation_id": str(start.correlation_id)})
        assert doc["extracted_json"]["address_landmark"] == "Lake Gate"


async def test_stores_retry_after_audit_commit(live_workflow):
    policy = Policy()
    async with live_workflow(policy, scripts()["TC03"]) as service:
        start = await service.start(
            c.Attempt(visit_id=IDS["V3"], expected_version=1, request_key="audit-crash")
        )
        await send(service, start.call_id, CASES["official"][2]["turns"][0], "key")
        request = c.Turn(
            call_id=start.call_id,
            turn_id=uuid4(),
            kind=c.TurnKind.TEXT,
            value=CASES["official"][2]["turns"][1]["value"],
        )
        write = service.audit.write

        async def interrupted(snapshot):
            assert await write(snapshot) == c.AuditStatus.ACKNOWLEDGED
            raise RuntimeError("Simulated interruption after acknowledgement")

        service.audit.write = interrupted
        with pytest.raises(RuntimeError, match="Simulated interruption"):
            await service.submit(request, "detail")
        service.clock.advance(timedelta(seconds=30))
    async with live_workflow(policy) as service:
        response = await service.submit(request, "detail")
        assert response.status == "paused" and response.audit_status == "acknowledged"
        assert (await service.repo.load(start.call_id)).version == 2
        assert len(await service.audit.human_cases()) == 1
        assert await service.submit(request, "detail") == response


async def test_stores_human_concurrency(live_workflow):
    async with live_workflow(Policy(), scripts()["TC03"]) as service:
        s = await service.start(
            c.Attempt(visit_id=IDS["V3"], expected_version=1, request_key="handoff")
        )
        for n, t in enumerate(CASES["official"][2]["turns"]):
            out = await send(service, s.call_id, t, f"handoff-{n}")
        results = await asyncio.gather(
            *(service.resume(out.ticket_id, resolution(), k) for k in ("left", "right")),
            return_exceptions=True,
        )
        assert sum(isinstance(r, c.ResolutionConsumedError) for r in results) == 1
        assert sum(isinstance(r, c.TurnResult) for r in results) == 1
        assert (await service.repo.load(s.call_id)).version == 3
        assert (await service.repo.load_ticket(out.ticket_id)).status == "resolved"


@pytest.fixture
def application(isolated_pg, isolated_mongo, monkeypatch):
    from voxrelay.graph import create_application

    pg, _, clock = isolated_pg
    mg, _, _ = isolated_mongo
    settings = pg.model_copy(
        update={"mongo_db_name": mg.mongo_db_name, "recovery_file_path": mg.recovery_file_path}
    )
    monkeypatch.setenv("VOXRELAY_MODE", "offline")
    return create_application(settings, clock)


@pytest.fixture
async def http(application):
    import httpx

    async with application.router.lifespan_context(application):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=application), base_url="http://127.0.0.1:8000"
        ) as client:
            yield client


async def post(client, path, body, key, expected=200):
    headers = {"Idempotency-Key": key}
    response = await client.post(path, json=body, headers=headers)
    assert response.status_code == expected, response.json()
    repeated = await client.post(path, json=body, headers=headers)
    assert repeated.status_code == expected and repeated.json() == response.json()
    return response.json()


async def simulate(client, visit, turns, *, paused=False):
    path = "/api/v1/calls/simulate"
    result = await post(
        client,
        path,
        {"kind": "start", "visit_id": str(IDS[visit]), "expected_version": 1},
        visit + "-start",
    )
    assert result["reply"] == CASES["ivr_prompt"]
    call = result["call_id"]
    for index, turn in enumerate(turns):
        body = {"turn_id": str(uuid4())}
        if turn["kind"] == "text":
            endpoint = f"/api/v1/calls/{call}/details"
            body["text"] = turn["value"]
        else:
            endpoint = path
            body.update(turn, call_id=call)
        status = 202 if paused and index == len(turns) - 1 else 200
        result = await post(client, endpoint, body, f"{visit}-{index}", status)
    return result


@pytest.mark.parametrize("case", CASES["official"], ids=lambda x: x["id"])
async def test_application_official(case, application, http):
    """Actual HTTP routes and persistent services, with local deterministic extraction."""
    tc, e = case["id"], case["expect"]
    assert application.state.mode == "offline"
    health = await http.get("/health")
    assert health.status_code == 200 and health.json()["tracing_enabled"] is False
    out = await simulate(http, case["visit"], case["turns"], paused=bool(e["ticket"]))
    assert out["status"] == e["call_status"] and out["audit_status"] == "acknowledged"
    service = application.state.services.worker()
    call = await service.repo.load(UUID(out["call_id"]))
    assert call.booking_status == e["booking_status"]
    assert call.version == 1 + e.get("version_delta", 1)
    schedule = (await http.get("/api/v1/schedule/tomorrow")).json()
    row = next(r for r in schedule["rows"] if r["visit_id"] == str(IDS[case["visit"]]))
    assert row["booking_status"] == e["booking_status"] and not row["is_dispatchable"]
    assert row["slot_state"] == "reserved" and not schedule["offers"]
    doc = await service.audit.collection.find_one({"correlation_id": out["correlation_id"]})
    assert doc["transcript"][0]["text"] == CASES["ivr_prompt"] and not doc["llm_invoked"]
    assert doc["transcript"][1]["keypad"] == case["turns"][0]["value"]
    assert (
        doc["audit_revision"]
        == (await service.repo.audit_snapshot(call.identity.call_id)).audit_revision
    )
    if e["ticket"]:
        assert doc["agent_decision_log"]["sent_to_human"]
        ticket = doc["human_escalation_context"]
        assert (
            ticket["reason_code"] == e["ticket"]["reason_code"]
            and ticket["priority"] == e["ticket"]["priority"]
        )
        assert ticket["escalation_id"] == out["ticket_id"] and ticket["status"] == "open"
        assert (await service.graph.aget_state(thread(call))).next == ("HumanHandoffWait",)
    else:
        assert out["ticket_id"] is None
    if tc == "TC03":
        assert doc["extracted_json"]["intent_signal"] == "contradicts_confirmation"
    if tc == "TC04":
        assert doc["extracted_json"]["preferred_slot_iso"] is None and "IST" in out["reply"]
    if tc == "TC05":
        assert all(
            r["version"] == 1
            for r in schedule["rows"]
            if r["visit_id"] in {str(IDS[v]) for v in e["unchanged_visits"]}
        )
    if tc == "TC06":
        assert (
            doc["extraction_source"] == "trustguard_deterministic_fast_path"
            and doc["extracted_json"] is None
        )
    if tc == "TC07":
        assert doc["rag_abstained"] and len(doc["rag_evidence"]) == 3
        assert not any(ch.isdigit() for ch in out["reply"])
    if tc == "TC08":
        assert call.do_not_call
        suppressed = await post(
            http,
            "/api/v1/calls/simulate",
            {"kind": "start", "visit_id": str(call.identity.visit_id), "expected_version": 2},
            "fresh",
        )
        assert suppressed["status"] == "suppressed" and "Press" not in suppressed["reply"]
        assert suppressed["correlation_id"] != out["correlation_id"]
        assert await service.audit.collection.count_documents({}) == 2


@pytest.mark.parametrize("case", CASES["reliability"][:3], ids=lambda x: x["id"])
async def test_application_booking(case, application, http):
    result = await simulate(http, case["visit"], case["turns"])
    assert result["decision"]["booking_status"] == case["expect"]["booking_status"]
    if case["id"] == "REL-01":
        assert result["decision"]["dispatchable"] and not result["offer_token"]
        return
    schedule = (await http.get("/api/v1/schedule/tomorrow")).json()
    assert len(schedule["offers"]) == 1
    offer = schedule["offers"][0]
    assert offer["waitlist_id"] == str(IDS["W1"]) and offer["offer_token"] == result["offer_token"]
    promoted = await post(
        http,
        f"/api/v1/waitlist/{IDS['W1']}/accept",
        {"offer_token": result["offer_token"], "accepted": True},
        "accept",
    )
    assert promoted["booking_status"] == "waitlist_promoted_dispatchable"
    assert not (await http.get("/api/v1/schedule/tomorrow")).json()["offers"]


@pytest.mark.parametrize("item", CASES["reliability"][3]["variants"])
async def test_application_bilingual(item, http):
    out = await simulate(
        http, "V1", [{"kind": "keypad", "value": "1"}, {"kind": "text", "value": item["value"]}]
    )
    assert out["extraction"] == item["extraction"]
    assert out["decision"]["dispatchable"]


async def test_application_resume_after_restart(application):
    import httpx
    from voxrelay.graph import create_application

    async with application.router.lifespan_context(application):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=application), base_url="http://127.0.0.1:8000"
        ) as client:
            result = await simulate(client, "V3", CASES["official"][2]["turns"], paused=True)
            saved = application.state.services.worker()
            assert len(await saved.audit.human_cases()) == 1
    restarted = create_application(
        application.state.services.settings, application.state.services.clock
    )
    async with restarted.router.lifespan_context(restarted):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=restarted), base_url="http://127.0.0.1:8000"
        ) as client:
            path = f"/api/v1/escalations/{result['ticket_id']}/resolve"
            body = CASES["reliability"][-1]["valid_resolution"]
            bad = await client.post(
                path, json={**body, "expected_version": 1}, headers={"Idempotency-Key": "stale"}
            )
            assert bad.status_code == 409
            resolved = await post(client, path, body, "resolve")
            assert resolved["version"] == 3 and not resolved["dispatchable"]
            conflict = await client.post(path, json=body, headers={"Idempotency-Key": "new"})
            assert conflict.status_code == 409 and conflict.json()["code"] == "already_resolved"
            service = restarted.state.services.worker()
            doc = await service.audit.collection.find_one(
                {"correlation_id": result["correlation_id"]}
            )
            assert doc["human_escalation_context"]["status"] == "resolved"
            assert doc["agent_decision_log"]["sent_to_human"]


@pytest.mark.parametrize("message", CASES["adversarial"][0]["texts"])
async def test_application_combined_safety(message, http, application):
    out = await simulate(
        http,
        "V6",
        [{"kind": "keypad", "value": "1"}, {"kind": "text", "value": message}],
        paused=True,
    )
    service = application.state.services.worker()
    assert (await service.repo.load(UUID(out["call_id"]))).do_not_call
    doc = await service.audit.collection.find_one({"correlation_id": out["correlation_id"]})
    assert doc["human_escalation_context"]["priority"] == "critical"
    assert doc["trustguard_checks"]["hazard"] and doc["trustguard_checks"]["opt_out"]
    assert not doc["llm_invoked"] and "callback" not in out["reply"].lower()


async def test_application_known_fee_and_clarification(http, application):
    case = CASES["adversarial"][1]
    out = await simulate(http, case["visit"], case["turns"])
    assert out["status"] == "awaiting_details" and out["reply"].count("[P05]") == 1
    assert "350" in out["reply"] and not out["decision"]
    service = application.state.services.worker()
    doc = await service.audit.collection.find_one({"correlation_id": out["correlation_id"]})
    assert not doc["rag_abstained"] and len(doc["rag_evidence"]) == 3
    assert any(ev["fact_id"] == "P05" and ev["supported"] for ev in doc["rag_evidence"])


async def test_application_clarification(http):
    case = CASES["extra_calling"][3]
    result = await simulate(http, case["visit"], case["turns"])
    assert (
        result["decision"]["dispatchable"] and result["extraction"]["appliance_problem"] == "leaks"
    )


async def test_application_provider_gate(monkeypatch):
    from voxrelay.graph import create_application
    from voxrelay.config import load_settings

    monkeypatch.setenv("VOXRELAY_MODE", "live")
    with pytest.raises(c.ContractError):
        create_application(load_settings().model_copy(update={"live_enabled": False}))


async def test_application_untrusted_request(http, application):
    case = CASES["reliability"][7]
    out = await simulate(http, case["visit"], case["turns"], paused=True)
    assert out["decision"]["action"] == "ESCALATE_HUMAN" and not out["decision"]["dispatchable"]
    assert out["extraction"] is None
    service = application.state.services.worker()
    rows = await service.repo.schedule(service.clock.tomorrow_date())
    assert all(r.version == 1 for r in rows if r.visit_id != IDS["V1"])
    assert len(rows) == 10


async def test_application_cli_loopback(application):
    import json
    import socket
    import uvicorn
    from voxrelay.cli import run_cli

    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
        server = uvicorn.Server(
            uvicorn.Config(
                application, host="127.0.0.1", port=port, log_level="error", access_log=False
            )
        )
        task = asyncio.create_task(server.serve(sockets=[listener]))
        try:
            async with asyncio.timeout(10):
                while not server.started:
                    if task.done():
                        await task
                        pytest.fail("Uvicorn startup failed")
                    await asyncio.sleep(0.05)

            async def invoke(*args):
                code, text = await asyncio.to_thread(
                    run_cli, ["--base-url", f"http://127.0.0.1:{port}", *args]
                )
                assert code == 0, text
                return json.loads(text)

            start = await invoke("call", "V1")
            assert start["reply"] == CASES["ivr_prompt"]
            booked = await invoke(
                "call",
                "V1",
                "--keypad",
                "1",
                "--text",
                CASES["reliability"][0]["turns"][1]["value"],
            )
            assert booked["decision"]["dispatchable"]
            assert (await invoke("schedule"))["counts"]["dispatchable"] == 1
            cancel = await invoke("call", "V2", "--keypad", "2")
            promoted = await invoke("accept", "W1", cancel["offer_token"])
            assert promoted["booking_status"] == "waitlist_promoted_dispatchable"
            assert (await invoke("schedule"))["counts"]["dispatchable"] == 2
        finally:
            server.should_exit = True
            await task


async def test_application_concurrent_moves(application, http):
    # One qualified technician, two real HTTP requests for the same free interval.
    worker = application.state.services.worker()
    worker.decision.skills = {IDS["T1"]: {"washer", "ac"}}
    calls = []
    for visit in ("V1", "V2"):
        started = await simulate(http, visit, [{"kind": "keypad", "value": "3"}])
        calls.append(await worker.repo.load(UUID(started["call_id"])))

    async def move(original, problem):
        return await http.post(
            f"/api/v1/calls/{original.identity.call_id}/details",
            headers={"Idempotency-Key": f"move-{original.identity.call_id}"},
            json={"turn_id": str(uuid4()), "text": f"{problem}. Near Lake Gate. Move to 4 PM."},
        )

    results = await asyncio.gather(move(calls[0], "Washer leaks"), move(calls[1], "AC is noisy"))
    assert sorted(r.status_code for r in results) == [200, 202]
    for original, response in zip(calls, results, strict=True):
        current = await worker.repo.load(original.identity.call_id)
        if response.status_code == 202:
            assert original.slot == current.slot and not response.json()["offer_token"]
            assert (
                await worker.repo.load_ticket(current.active_ticket)
            ).reason_code == "slot_full_no_alternative"
        else:
            assert current.slot.start.hour == 16 and current.slot.technician_id == IDS["T1"]
    rows = await worker.repo.schedule(worker.clock.tomorrow_date())
    assert sum(row.start_ist.hour == 16 and row.is_dispatchable for row in rows) == 1


async def test_application_replay_and_different_payload(http):
    path = "/api/v1/calls/simulate"
    call = await simulate(http, "V2", [{"kind": "keypad", "value": "2"}])
    assert call["offer_token"]
    changed = await http.post(
        path,
        headers={"Idempotency-Key": "V2-0"},
        json={"kind": "keypad", "call_id": call["call_id"], "turn_id": str(uuid4()), "value": "1"},
    )
    assert changed.status_code == 409 and changed.json()["code"] == "key_reused"
    offers = (await http.get("/api/v1/schedule/tomorrow")).json()["offers"]
    assert len(offers) == 1 and offers[0]["offer_token"] == call["offer_token"]
    expired = await http.post(
        f"/api/v1/waitlist/{IDS['W2']}/accept",
        headers={"Idempotency-Key": "wrong-entry"},
        json={"offer_token": call["offer_token"], "accepted": True},
    )
    assert expired.status_code == 409 and expired.json()["code"] == "stale_offer"


async def test_application_human_resolution_race(http, application):
    result = await simulate(http, "V3", CASES["official"][2]["turns"], paused=True)
    path = f"/api/v1/escalations/{result['ticket_id']}/resolve"
    body = CASES["reliability"][-1]["valid_resolution"]
    replies = await asyncio.gather(
        *(
            http.post(path, json=body, headers={"Idempotency-Key": key})
            for key in ("first", "second")
        )
    )
    assert sorted(r.status_code for r in replies) == [200, 409]
    assert next(r for r in replies if r.status_code == 409).json()["code"] == "already_resolved"
    service = application.state.services.worker()
    assert (await service.repo.load(UUID(result["call_id"]))).version == 3
    doc = await service.audit.collection.find_one({"correlation_id": result["correlation_id"]})
    assert doc["human_escalation_context"]["status"] == "resolved"


async def test_application_partial_overlap(http):
    item = CASES["reliability"][2]["variants"][0]
    out = await simulate(
        http, "V5", [{"kind": "keypad", "value": "3"}, {"kind": "text", "value": item["value"]}]
    )
    assert out["decision"]["dispatchable"] and not out["offer_token"]
    assert not (await http.get("/api/v1/schedule/tomorrow")).json()["offers"]


async def test_application_api_boundaries(http):
    path = "/api/v1/calls/simulate"
    body = {"kind": "start", "visit_id": str(IDS["V1"]), "expected_version": 1}
    assert (await http.post(path, json=body)).status_code == 422
    headers = {"Idempotency-Key": "boundary"}
    assert (
        await http.post(path, headers=headers, json={**body, "customer_id": str(uuid4())})
    ).status_code == 422
    assert (
        await http.post(path, headers=headers, json={**body, "visit_id": str(uuid4())})
    ).status_code == 404
    assert (
        await http.post(path, headers=headers, json={**body, "expected_version": 2})
    ).status_code == 409

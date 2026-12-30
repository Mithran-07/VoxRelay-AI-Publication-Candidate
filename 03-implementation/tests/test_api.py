"""ASGITransport tests for FastAPI (G63), CLI client, and LangSmith tracing redaction."""

from __future__ import annotations

import uuid
from datetime import date, datetime, timedelta
from typing import Any

import httpx

from voxrelay.api import create_app
from voxrelay.cli import derive_request_key, run_cli
from voxrelay.clock import IST, FixedClock
from voxrelay.config import Settings
from voxrelay.contracts import (
    Action,
    AuditStatus,
    BookingStatus,
    CallStatus,
    DecisionResult,
    OfferExpiredError,
    OfferReply,
    Resolution,
    ScheduleRow,
    Slot,
    SlotState,
    Turn,
    TurnResult,
)
from voxrelay.tracing import (
    TRACE_SCENARIOS,
    configure_tracing,
    sanitize_trace_data,
    verify_redaction_gate,
)

TECH_1 = uuid.UUID("11111111-0000-4000-8000-000000000001")
CUST_1 = uuid.UUID("22222222-0000-4000-8000-000000000001")
VISIT_1 = uuid.UUID("33333333-0000-4000-8000-000000000001")
CALL_1 = uuid.UUID("44444444-0000-4000-8000-000000000001")
CORR_1 = uuid.UUID("55555555-0000-4000-8000-000000000001")
TICKET_1 = uuid.UUID("66666666-0000-4000-8000-000000000001")
WL_1 = uuid.UUID("77777777-0000-4000-8000-000000000001")
TOKEN_1 = uuid.UUID("88888888-0000-4000-8000-000000000001")


def _slot(hour: int = 10) -> Slot:
    s = datetime(2026, 12, 30, hour, 0, tzinfo=IST)
    return Slot(technician_id=TECH_1, start=s, end=s + timedelta(hours=1))


def _decision(action: Action = Action.RETAIN_UNCONFIRMED, status: BookingStatus = BookingStatus.ESCALATED_HUMAN) -> DecisionResult:
    return DecisionResult(
        action=action,
        visit_id=VISIT_1,
        version=2,
        booking_status=status,
        slot=_slot(),
        dispatchable=status == BookingStatus.CONFIRMED_DISPATCHABLE,
        reason="Decision recorded safely.",
    )


class _StubGraph:
    def __init__(self, *, expire_offer: bool = False, reject_resolution: bool = False) -> None:
        self.expire_offer = expire_offer
        self.reject_resolution = reject_resolution

    async def start(self, attempt: Any) -> TurnResult:
        return TurnResult(
            call_id=CALL_1,
            correlation_id=CORR_1,
            status=CallStatus.AWAITING_KEY,
            reply="Press 1 to confirm tomorrow\u2019s visit, 2 to cancel, 3 to reschedule.",
            audit_status=AuditStatus.ACKNOWLEDGED,
        )

    async def submit(self, turn: Turn, key: str) -> TurnResult:
        if turn.value and "burning" in turn.value.lower():
            return TurnResult(
                call_id=CALL_1,
                correlation_id=CORR_1,
                status=CallStatus.PAUSED,
                reply="Keep clear of the appliance. Urgent review requested. Calls stopped.",
                ticket_id=TICKET_1,
                audit_status=AuditStatus.ACKNOWLEDGED,
                decision=_decision(Action.ESCALATE_HUMAN, BookingStatus.ESCALATED_HUMAN),
            )
        return TurnResult(
            call_id=CALL_1,
            correlation_id=CORR_1,
            status=CallStatus.AWAITING_DETAILS,
            reply="Confirmation noted. Please describe the appliance problem, a nearby landmark and your preferred time.",
            audit_status=AuditStatus.ACKNOWLEDGED,
        )

    async def resume(self, ticket: UUID, resolution: Resolution, key: str) -> TurnResult:
        if self.reject_resolution:
            return TurnResult(
                call_id=CALL_1,
                correlation_id=CORR_1,
                status=CallStatus.PAUSED,
                reply="Resolution rejected; ticket remains open.",
                ticket_id=ticket,
                audit_status=AuditStatus.ACKNOWLEDGED,
                decision=None,
            )
        return TurnResult(
            call_id=CALL_1,
            correlation_id=CORR_1,
            status=CallStatus.COMPLETE,
            reply="Resolution applied.",
            ticket_id=ticket,
            audit_status=AuditStatus.ACKNOWLEDGED,
            decision=_decision(Action.RETAIN_UNCONFIRMED, BookingStatus.UNCONFIRMED_NO_ANSWER),
        )

    async def accept(self, waitlist_id: UUID, reply: OfferReply, key: str) -> DecisionResult:
        if self.expire_offer:
            raise OfferExpiredError("Offer expired.")
        return _decision(Action.PROMOTE_WAITLIST, BookingStatus.WAITLIST_PROMOTED_DISPATCHABLE)


class _StubSchedule:
    async def schedule(self, day: date) -> list[ScheduleRow]:
        s = _slot()
        return [
            ScheduleRow(
                technician_id=TECH_1,
                technician_name="Tech One",
                visit_id=VISIT_1,
                customer_id=CUST_1,
                customer_name="Cust One",
                appliance_type="ac",
                start_ist=s.start,
                end_ist=s.end,
                slot_start_ist="2026-12-30 10:00",
                slot_end_ist="11:00",
                booking_status=BookingStatus.PENDING_CONFIRMATION,
                slot_state=SlotState.RESERVED,
                is_dispatchable=False,
                decision_reason="Awaiting customer confirmation.",
                version=1,
            )
        ]


async def test_all_six_endpoints_happy_paused_and_error_paths() -> None:
    clock = FixedClock(datetime(2026, 12, 29, 10, 0, tzinfo=IST))
    app = create_app(
        graph=_StubGraph(),
        schedule_reader=_StubSchedule(),
        clock=clock,
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8000") as client:
        # 1. GET /health
        r_health = await client.get("/health")
        assert r_health.status_code == 200
        assert r_health.json()["tracing_enabled"] is False

        # 2. GET /api/v1/schedule/tomorrow
        r_sched = await client.get("/api/v1/schedule/tomorrow")
        assert r_sched.status_code == 200
        assert r_sched.json()["service_date"] == "2026-12-30"
        assert r_sched.json()["counts"]["total"] == 1

        # 3. Missing Idempotency-Key -> 422
        r_missing = await client.post(
            "/api/v1/calls/simulate",
            json={"kind": "start", "visit_id": str(VISIT_1), "expected_version": 1},
        )
        assert r_missing.status_code == 422
        assert r_missing.json()["code"] == "invalid_input"

        # 4. POST /api/v1/calls/simulate (start) -> 200
        r_start = await client.post(
            "/api/v1/calls/simulate",
            headers={"Idempotency-Key": "k-start-1"},
            json={"kind": "start", "visit_id": str(VISIT_1), "expected_version": 1},
        )
        assert r_start.status_code == 200
        assert r_start.json()["status"] == "awaiting_key"

        # 5. Reused Idempotency-Key with different payload -> 409 key_reused
        r_reuse = await client.post(
            "/api/v1/calls/simulate",
            headers={"Idempotency-Key": "k-start-1"},
            json={"kind": "start", "visit_id": str(VISIT_1), "expected_version": 2},
        )
        assert r_reuse.status_code == 409
        assert r_reuse.json()["code"] == "key_reused"

        # 6. POST /api/v1/calls/{id}/details (hazard) -> 202 paused
        r_det = await client.post(
            f"/api/v1/calls/{CALL_1}/details",
            headers={"Idempotency-Key": "k-det-1"},
            json={"turn_id": str(uuid.uuid4()), "text": "There is a burning smell."},
        )
        assert r_det.status_code == 202
        assert r_det.json()["ticket_id"] == str(TICKET_1)

        # 7. POST /api/v1/escalations/{id}/resolve -> 200 DecisionResult
        r_res = await client.post(
            f"/api/v1/escalations/{TICKET_1}/resolve",
            headers={"Idempotency-Key": "k-res-1"},
            json={
                "expected_version": 2,
                "action": "RETAIN_UNCONFIRMED",
                "slot": None,
                "notes": "Reviewed safety report.",
                "evidence": "Transcript hazard entry",
            },
        )
        assert r_res.status_code == 200
        assert r_res.json()["booking_status"] == "unconfirmed_no_answer"

        # 8. POST /api/v1/waitlist/{id}/accept -> 200
        r_acc = await client.post(
            f"/api/v1/waitlist/{WL_1}/accept",
            headers={"Idempotency-Key": "k-acc-1"},
            json={"offer_token": str(TOKEN_1), "accepted": True},
        )
        assert r_acc.status_code == 200
        assert r_acc.json()["action"] == "PROMOTE_WAITLIST"


async def test_api_stale_offer_rejected_resolution_and_unavailable_store() -> None:
    app_err = create_app(graph=_StubGraph(expire_offer=True, reject_resolution=True))
    transport = httpx.ASGITransport(app=app_err)
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8000") as client:
        assert (await client.get("/health")).status_code == 503
        assert (await client.get("/api/v1/schedule/tomorrow")).status_code == 503

        r_stale = await client.post(
            f"/api/v1/waitlist/{WL_1}/accept",
            headers={"Idempotency-Key": "k-stale-1"},
            json={"offer_token": str(TOKEN_1), "accepted": True},
        )
        assert r_stale.status_code == 409 and r_stale.json()["code"] == "stale_offer"

        r_rej = await client.post(
            f"/api/v1/escalations/{TICKET_1}/resolve",
            headers={"Idempotency-Key": "k-rej-1"},
            json={
                "expected_version": 2,
                "action": "RETAIN_UNCONFIRMED",
                "slot": None,
                "notes": "Still pending",
                "evidence": "Review notes",
            },
        )
        assert r_rej.status_code == 409 and r_rej.json()["code"] == "invalid_transition"


def test_cli_schedule_call_human_cases_and_stable_keys() -> None:
    assert derive_request_key("call", "V1", "1") == derive_request_key("call", "V1", "1")
    code, out = run_cli(
        ["human-cases"],
        human_cases_loader=lambda: [{"escalation_id": str(TICKET_1), "reason": "Hazard"}],
    )
    assert code == 0 and str(TICKET_1) in out


def test_tracing_disabled_by_default_and_redaction_gate() -> None:
    assert verify_redaction_gate() is True
    assert len(TRACE_SCENARIOS) == 2
    assert {s["kind"] for s in TRACE_SCENARIOS} == {"success", "failure"}
    assert all(s["trace_url"] == "NOT_EXECUTED" for s in TRACE_SCENARIOS)

    s_off = Settings(
        _env_file=None,
        DATABASE_URL="postgresql://voxrelay:x@127.0.0.1:5439/voxrelay",
        MONGODB_URI="mongodb://127.0.0.1:27019/voxrelay",
        LANGSMITH_TRACING=False,
    )
    assert configure_tracing(s_off).enabled is False

    s_no_key = Settings(
        _env_file=None,
        DATABASE_URL="postgresql://voxrelay:x@127.0.0.1:5439/voxrelay",
        MONGODB_URI="mongodb://127.0.0.1:27019/voxrelay",
        LANGSMITH_TRACING=True,
        LANGSMITH_API_KEY=None,
        LANGSMITH_PROJECT="voxrelay-ai",
    )
    cfg_no_key = configure_tracing(s_no_key)
    assert cfg_no_key.enabled is False and cfg_no_key.reason == "missing_credentials_or_project"

    # Fail closed if privacy_fn breaks
    s_on = Settings(
        _env_file=None,
        DATABASE_URL="postgresql://voxrelay:x@127.0.0.1:5439/voxrelay",
        MONGODB_URI="mongodb://127.0.0.1:27019/voxrelay",
        LANGSMITH_TRACING=True,
        LANGSMITH_API_KEY="lsv2_synthetic_test_key_123456",
        LANGSMITH_PROJECT="voxrelay-ai",
    )
    cfg_fail = configure_tracing(s_on, privacy_fn=lambda d: d)
    assert cfg_fail.enabled is False and cfg_fail.reason == "redaction_self_check_failed"

    cfg_ok = configure_tracing(s_on)
    assert cfg_ok.enabled is True and cfg_ok.redaction_verified is True

    scrubbed = sanitize_trace_data(
        {"err": RuntimeError("Bearer secret_tok_9876543210"), "api_key": "AIzaSyDummyKeyForTest123456789012345"}
    )
    assert "secret_tok_9876543210" not in str(scrubbed)
    assert "AIzaSyDummyKeyForTest" not in str(scrubbed)


async def test_v64_raw_keypad_whitespace_preservation_and_json_content_type(isolated_pg, isolated_mongo, monkeypatch) -> None:
    import json

    from voxrelay.api import SimulateKeypadBody
    from voxrelay.calling import classify_key
    from voxrelay.graph import create_application

    # Direct body validation preserves leading/trailing whitespace verbatim
    for raw_val in (" 1", "1 ", "7", "01"):
        parsed = SimulateKeypadBody.model_validate_json(
            json.dumps({"kind": "keypad", "call_id": str(CALL_1), "turn_id": str(uuid.uuid4()), "value": raw_val})
        )
        assert parsed.value == raw_val
        assert classify_key(parsed.value) == "invalid_keypad"

    # Non-JSON Content-Type rejected with 415 on all 4 POST endpoints
    app_stub = create_app(graph=_StubGraph(), schedule_reader=_StubSchedule())
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app_stub), base_url="http://127.0.0.1:8000") as client:
        for path, raw_body in (
            ("/api/v1/calls/simulate", "kind=start"),
            (f"/api/v1/calls/{CALL_1}/details", "text=hello"),
            (f"/api/v1/escalations/{TICKET_1}/resolve", "action=RETAIN_UNCONFIRMED"),
            (f"/api/v1/waitlist/{WL_1}/accept", "accepted=true"),
        ):
            for headers in (
                {"Idempotency-Key": "ct-1", "Content-Type": "text/plain"},
                {"Idempotency-Key": "ct-2", "Content-Type": "application/x-www-form-urlencoded"},
                {"Idempotency-Key": "ct-3"},
            ):
                resp = await client.post(path, content=raw_body.encode("utf-8"), headers=headers)
                assert resp.status_code == 415, (path, headers, resp.status_code, resp.text)
                assert resp.json()["code"] == "unsupported_media_type"

    # Integrated persistence check: " 1", "1 ", "01", "7", and silence match CallingAgent & DB
    pg, _, clock = isolated_pg
    mg, _, _ = isolated_mongo
    settings = pg.model_copy(
        update={"mongo_db_name": mg.mongo_db_name, "recovery_file_path": mg.recovery_file_path}
    )
    monkeypatch.setenv("VOXRELAY_MODE", "offline")
    app = create_application(settings, clock)
    v1 = "33333333-0000-4000-8000-000000000001"
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1:8000") as client:
            start = (
                await client.post(
                    "/api/v1/calls/simulate",
                    headers={"Idempotency-Key": "ws-start"},
                    json={"kind": "start", "visit_id": v1, "expected_version": 1},
                )
            ).json()
            call_id = start["call_id"]
            # Attempt 1: " 1" must stay invalid_keypad & awaiting_key (pending, v1)
            r1 = await client.post(
                "/api/v1/calls/simulate",
                headers={"Idempotency-Key": "ws-k1"},
                json={"kind": "keypad", "call_id": call_id, "turn_id": str(uuid.uuid4()), "value": " 1"},
            )
            assert r1.status_code == 200 and r1.json()["status"] == "awaiting_key"
            assert "invalid" in r1.json()["reply"].lower()
            # Attempt 2: "1 " exhausts the single retry and completes with unchanged booking
            r2 = await client.post(
                "/api/v1/calls/simulate",
                headers={"Idempotency-Key": "ws-k2"},
                json={"kind": "keypad", "call_id": call_id, "turn_id": str(uuid.uuid4()), "value": "1 "},
            )
            assert r2.status_code == 200 and r2.json()["status"] == "complete"
            rows = (await client.get("/api/v1/schedule/tomorrow")).json()["rows"]
            row = next(r for r in rows if r["visit_id"] == v1)
            assert row["booking_status"] == "pending_confirmation" and row["version"] == 1 and not row["is_dispatchable"]
            # Verify raw values persisted verbatim in Mongo transcript
            worker = app.state.services.worker()
            doc = await worker.audit.collection.find_one({"correlation_id": start["correlation_id"]})
            keypads = [t["keypad"] for t in doc["transcript"] if t["speaker"] == "customer"]
            assert keypads == [" 1", "1 "]


def test_v64_tracing_recursive_roots_split_headers_and_anonymizer() -> None:
    import json

    from voxrelay.tracing import build_langsmith_anonymizer, redact_multiline_secrets
    from voxrelay.trustguard import TrustGuard

    guard = TrustGuard()
    assert verify_redaction_gate(guard.privacy) is True
    assert verify_redaction_gate(lambda d: d) is False

    cases = {
        "nested": {"payload": [{"api_key": "MOCK_TRACE_VALUE"}]},
        "list": [{"api_key": "MOCK_TRACE_VALUE"}],
        "split_header": {"note": "Authorization: Bearer\nMOCK_TRACE_VALUE"},
        "folded_header": {"note": "Authorization:\r\n  Bearer\r\n  MOCK_TRACE_VALUE"},
        "split_after_redact": {"note": "Authorization: [REDACTED]\nMOCK_TRACE_VALUE"},
        "bare_scheme": "Bearer\nMOCK_TRACE_VALUE",
        "exception": {"error": RuntimeError("api_key=MOCK_TRACE_VALUE")},
        "nested_exception": {"metadata": {"error": RuntimeError("Authorization: Bearer\nMOCK_TRACE_VALUE")}},
        "split_kv": {"note": "api_key:\nMOCK_TRACE_VALUE"},
    }
    anonymizer = build_langsmith_anonymizer(guard.privacy)
    for name, sample in cases.items():
        for fn_name, fn in (("sanitize", lambda x: sanitize_trace_data(x, privacy_fn=guard.privacy)), ("anonymizer", anonymizer)):
            out = fn(sample)
            blob = json.dumps(out, ensure_ascii=False, default=str)
            assert "MOCK_TRACE_VALUE" not in blob, (name, fn_name, out)

    # Idempotency and no corruption of normal multiline text
    normal = "Line 1: washer leaks\nLine 2: near Lake Gate"
    assert redact_multiline_secrets(normal) == normal
    split_once = redact_multiline_secrets("Authorization: Bearer\nMOCK_TRACE_VALUE")
    assert redact_multiline_secrets(split_once) == split_once


async def test_v64_schedule_aliases_offers_cli_resolve_move_and_suppressed_stop(
    isolated_pg, isolated_mongo, monkeypatch
) -> None:
    import asyncio
    import json
    import socket

    import uvicorn

    from voxrelay.graph import create_application

    pg, _, clock = isolated_pg
    mg, _, _ = isolated_mongo
    settings = pg.model_copy(
        update={"mongo_db_name": mg.mongo_db_name, "recovery_file_path": mg.recovery_file_path}
    )
    monkeypatch.setenv("VOXRELAY_MODE", "offline")
    app = create_application(settings, clock)

    # Local CLI validation rejects missing or invalid slot args for RESCHEDULE_VISIT
    bad_missing, msg_missing = run_cli(
        ["resolve", str(TICKET_1), "RESCHEDULE_VISIT", "--expected-version", "2", "--notes", "n", "--evidence", "e"]
    )
    assert bad_missing == 1 and "requires --technician" in msg_missing
    bad_extra, msg_extra = run_cli(
        [
            "resolve",
            str(TICKET_1),
            "RETAIN_UNCONFIRMED",
            "--expected-version",
            "2",
            "--technician",
            "T2",
            "--notes",
            "n",
            "--evidence",
            "e",
        ]
    )
    assert bad_extra == 1 and "only allowed for RESCHEDULE_VISIT" in msg_extra
    bad_dur, msg_dur = run_cli(
        [
            "resolve",
            str(TICKET_1),
            "RESCHEDULE_VISIT",
            "--expected-version",
            "2",
            "--technician",
            "T2",
            "--start",
            "2026-12-30T16:00:00+05:30",
            "--end",
            "2026-12-30T18:00:00+05:30",
            "--notes",
            "n",
            "--evidence",
            "e",
        ]
    )
    assert bad_dur == 1 and "invalid_input" in msg_dur

    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
        base = f"http://127.0.0.1:{port}"
        server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error", access_log=False))
        task = asyncio.create_task(server.serve(sockets=[listener]))
        try:
            async with asyncio.timeout(10):
                while not server.started:
                    if task.done():
                        await task
                        raise AssertionError("Uvicorn startup failed")
                    await asyncio.sleep(0.05)

            async def cli(*args: str) -> tuple[int, dict[str, Any]]:
                code, text = await asyncio.to_thread(run_cli, ["--base-url", base, *args])
                return code, json.loads(text)

            # Schedule exposes fixture aliases and active offer alias/slot/expiry
            code, sched = await cli("schedule")
            assert code == 0 and {r["alias"] for r in sched["rows"]} == {f"V{i}" for i in range(1, 11)}
            code, cancel = await cli("call", "V2", "--keypad", "2")
            assert code == 0 and cancel["offer_token"]
            code, sched_after = await cli("schedule")
            assert code == 0 and len(sched_after["offers"]) == 1
            offer = sched_after["offers"][0]
            assert offer["alias"] == "W1" and offer["slot"] == offer["offered_slot"] and offer["expiry"] == offer["expires_at"]

            # Create contradiction hold on V3, reject occupied slot via CLI, then move to free slot via CLI
            code, paused = await cli("call", "V3", "--keypad", "1", "--text", "Actually, I will not be home")
            assert code == 0 and paused["status"] == "paused" and paused["ticket_id"]
            ticket_id = paused["ticket_id"]
            code_occ, err_occ = await cli(
                "resolve",
                ticket_id,
                "RESCHEDULE_VISIT",
                "--expected-version",
                "2",
                "--technician",
                "T2",
                "--start",
                "2026-12-30T10:00:00+05:30",
                "--end",
                "2026-12-30T11:00:00+05:30",
                "--notes",
                "Try occupied slot",
                "--evidence",
                "Human review",
            )
            assert code_occ == 1 and err_occ["code"] == "slot_conflict"
            code_ok, moved = await cli(
                "resolve",
                ticket_id,
                "RESCHEDULE_VISIT",
                "--expected-version",
                "2",
                "--technician",
                "T1",
                "--start",
                "2026-12-30T16:00:00+05:30",
                "--end",
                "2026-12-30T17:00:00+05:30",
                "--notes",
                "Moved to free slot",
                "--evidence",
                "Customer confirmed 4 PM",
            )
            assert code_ok == 0 and moved["booking_status"] == "rescheduled_dispatchable" and moved["dispatchable"] is True
            assert moved["slot"]["start"] == "2026-12-30T16:00:00+05:30"

            # CLI stops immediately after suppressed DNC start (no keypad/detail POSTs sent)
            code_dnc, dnc_res = await cli("call", "V8", "--keypad", "1", "--text", "Do not call me again")
            assert code_dnc == 0 and dnc_res["decision"]["booking_status"] == "dnc_hold"
            code_sup, sup_res = await cli(
                "call",
                "V8",
                "--expected-version",
                "2",
                "--keypad",
                "1",
                "--text",
                "Washer leaks near Lake Gate at 9 AM.",
            )
            assert code_sup == 0 and sup_res["status"] == "suppressed"
            assert "Press" not in sup_res["reply"] and sup_res["correlation_id"] != dnc_res["correlation_id"]
            # Confirm only 2 Mongo docs exist for V8 (original + suppressed start, zero follow-up turns)
            worker = app.state.services.worker()
            v8_docs = await worker.audit.collection.find({"visit_id": "33333333-0000-4000-8000-000000000008"}).to_list(10)
            assert len(v8_docs) == 2
            sup_doc = next(d for d in v8_docs if d["correlation_id"] == sup_res["correlation_id"])
            assert all(t["speaker"] != "customer" for t in sup_doc["transcript"])
        finally:
            server.should_exit = True
            await task

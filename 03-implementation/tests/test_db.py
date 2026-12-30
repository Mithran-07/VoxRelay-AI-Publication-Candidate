"""CP2 PostgreSQL schema, clock, and transactional invariant tests (D21, D22)."""

from __future__ import annotations

import asyncio
import pathlib
import uuid
from datetime import UTC, date, datetime, timedelta

import psycopg
import pytest
from psycopg import errors as pg_errors
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.range import Range
from pydantic import ValidationError

from voxrelay.audit import AuditStore
from voxrelay.clock import IST, FixedClock, parse_ist_slot
from voxrelay.config import Settings
from voxrelay.contracts import (
    Action,
    Attempt,
    AuditStatus,
    BookingStatus,
    CallOutcome,
    CommandData,
    DetailExtraction,
    EscalationReasonCode,
    EscalationStatus,
    Flags,
    IdempotencyConflictError,
    Identity,
    Intent,
    InvalidTransitionError,
    Language,
    OfferExpiredError,
    Priority,
    Proposal,
    ProposalSource,
    ResolutionConsumedError,
    Slot,
    SlotConflictError,
    StaleVersionError,
    Turn,
    TurnKind,
    UnknownTargetError,
    compute_request_fingerprint,
)
from voxrelay.db import VisitRepository
from voxrelay.setup import REQUIRED_BUSINESS_TABLES, TOMORROW_SQL_PATH, init_postgres

T1_ID = uuid.UUID("11111111-0000-4000-8000-000000000001")
T2_ID = uuid.UUID("11111111-0000-4000-8000-000000000002")
T3_ID = uuid.UUID("11111111-0000-4000-8000-000000000003")

C01_ID = uuid.UUID("22222222-0000-4000-8000-000000000001")
C02_ID = uuid.UUID("22222222-0000-4000-8000-000000000002")
C03_ID = uuid.UUID("22222222-0000-4000-8000-000000000003")
C05_ID = uuid.UUID("22222222-0000-4000-8000-000000000005")
C06_ID = uuid.UUID("22222222-0000-4000-8000-000000000006")
C08_ID = uuid.UUID("22222222-0000-4000-8000-000000000008")
C11_ID = uuid.UUID("22222222-0000-4000-8000-000000000011")
C12_ID = uuid.UUID("22222222-0000-4000-8000-000000000012")

V1_ID = uuid.UUID("33333333-0000-4000-8000-000000000001")
V2_ID = uuid.UUID("33333333-0000-4000-8000-000000000002")
V3_ID = uuid.UUID("33333333-0000-4000-8000-000000000003")
V5_ID = uuid.UUID("33333333-0000-4000-8000-000000000005")
V6_ID = uuid.UUID("33333333-0000-4000-8000-000000000006")
V8_ID = uuid.UUID("33333333-0000-4000-8000-000000000008")
W1_ID = uuid.UUID("44444444-0000-4000-8000-000000000001")
W2_ID = uuid.UUID("44444444-0000-4000-8000-000000000002")
W3_ID = uuid.UUID("44444444-0000-4000-8000-000000000003")
W4_ID = uuid.UUID("44444444-0000-4000-8000-000000000004")


def _make_identity(
    visit_id: uuid.UUID,
    customer_id: uuid.UUID,
    *,
    service_date: date = date(2026, 12, 30),
    call_id: uuid.UUID | None = None,
    correlation_id: uuid.UUID | None = None,
) -> Identity:
    cid = call_id or uuid.uuid4()
    return Identity(
        visit_id=visit_id,
        customer_id=customer_id,
        call_id=cid,
        correlation_id=correlation_id or uuid.uuid4(),
        thread_id=f"visit:{visit_id}:call:{cid}",
        service_date=service_date,
    )


def _make_cmd(
    *,
    operation_type: str,
    action: Action,
    identity: Identity,
    expected_version: int,
    idempotency_key: str,
    reason: str,
    source: ProposalSource = ProposalSource.CUSTOMER,
    slot: Slot | None = None,
    hazard: bool = False,
    opt_out: bool = False,
    ticket_id: uuid.UUID | None = None,
    waitlist_id: uuid.UUID | None = None,
    offer_token: uuid.UUID | None = None,
    accepted: bool | None = None,
    target_status: BookingStatus | None = None,
    appliance_problem: str | None = None,
    address_landmark: str | None = None,
    do_not_call_reason: str | None = None,
    escalation_summary: str | None = None,
    resolution_notes: str | None = None,
) -> CommandData:
    proposal = Proposal(
        action=action,
        identity=identity,
        expected_version=expected_version,
        source=source,
        reason=reason,
        slot=slot,
        evidence=["test_evidence"],
        flags=Flags(hazard=hazard, opt_out=opt_out, source="test"),
    )
    fp = compute_request_fingerprint(
        operation_type,
        identity.visit_id,
        {
            "action": action.value,
            "expected_version": expected_version,
            "slot": slot.model_dump(mode="json") if slot else None,
            "waitlist_id": str(waitlist_id) if waitlist_id else None,
            "offer_token": str(offer_token) if offer_token else None,
            "accepted": accepted,
            "appliance_problem": appliance_problem,
            "address_landmark": address_landmark,
            "opt_out": opt_out,
            "hazard": hazard,
            "resolution_notes": resolution_notes,
        },
    )
    return CommandData(
        operation_type=operation_type,
        idempotency_key=idempotency_key,
        request_fingerprint=fp,
        target_visit_id=identity.visit_id,
        proposal=proposal,
        ticket_id=ticket_id,
        waitlist_id=waitlist_id,
        offer_token=offer_token,
        accepted=accepted,
        target_status=target_status,
        appliance_problem=appliance_problem,
        address_landmark=address_landmark,
        do_not_call_reason=do_not_call_reason,
        escalation_summary=escalation_summary,
        resolution_notes=resolution_notes,
    )


def test_clock_ist_midnight_boundary_and_slot_validation() -> None:
    """Verify IST midnight rollover, 15-min offer expiry, and operating-hour bounds (D21, M01)."""
    before_midnight = FixedClock(datetime(2026, 12, 29, 18, 29, 59, tzinfo=UTC))
    assert before_midnight.today_date() == date(2026, 12, 29)
    assert before_midnight.tomorrow_date() == date(2026, 12, 30)
    assert before_midnight.offer_expires_at() == datetime(2026, 12, 29, 18, 44, 59, tzinfo=UTC)

    at_midnight = FixedClock(datetime(2026, 12, 29, 18, 30, 0, tzinfo=UTC))
    assert at_midnight.today_date() == date(2026, 12, 30)
    assert at_midnight.tomorrow_date() == date(2026, 12, 31)

    with pytest.raises(ValueError, match="timezone-aware"):
        FixedClock(datetime(2026, 12, 29, 10, 0))

    s, e = parse_ist_slot(date(2026, 12, 30), "19:00", "20:00")
    assert s.tzinfo == IST and (e - s) == timedelta(hours=1)

    with pytest.raises(ValueError, match="outside 08:00-20:00"):
        parse_ist_slot(date(2026, 12, 30), "07:00", "08:00")
    with pytest.raises(ValueError, match="outside 08:00-20:00"):
        parse_ist_slot(date(2026, 12, 30), "19:30", "20:30")
    with pytest.raises(ValueError, match="exactly 1 hour"):
        parse_ist_slot(date(2026, 12, 30), "10:00", "12:00")


async def test_schema_repeat_init_saver_and_tomorrow_query(
    isolated_pg: tuple[Settings, str, FixedClock],
) -> None:
    """Verify idempotent re-init, LangGraph saver tables, and bound tomorrow.sql query (D21, M03)."""
    settings, schema, clock = isolated_pg

    async with await psycopg.AsyncConnection.connect(settings.pg_dsn()) as conn:
        async with conn.transaction():
            async with conn.cursor() as cur:
                await cur.execute(sql.SQL("SET LOCAL search_path TO {}, public").format(sql.Identifier(schema)))
                await cur.execute(
                    "UPDATE visits SET appliance_problem = 'door latch issue' WHERE visit_id = %s",
                    (V1_ID,),
                )

    second = await init_postgres(settings, clock=clock, schema=schema, seed=True, init_saver=True)
    assert second.migration_applied is False
    assert second.saver_initialized is True
    assert second.seeded_customers == 0
    assert second.seeded_technicians == 0
    assert second.seeded_visits == 0
    assert second.seeded_waitlist == 0

    query = TOMORROW_SQL_PATH.read_text(encoding="utf-8")
    async with await psycopg.AsyncConnection.connect(settings.pg_dsn(), row_factory=dict_row) as conn:
        async with conn.cursor() as cur:
            await cur.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(schema)))

            await cur.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = %s",
                (schema,),
            )
            tables = {row["table_name"] for row in await cur.fetchall()}
            assert set(REQUIRED_BUSINESS_TABLES) <= tables
            assert {"checkpoints", "checkpoint_blobs", "checkpoint_writes"} <= tables

            await cur.execute("SELECT appliance_problem FROM visits WHERE visit_id = %s", (V1_ID,))
            row = await cur.fetchone()
            assert row is not None and row["appliance_problem"] == "door latch issue"

            await cur.execute(query, {"tomorrow_date": clock.tomorrow_date()})
            rows = await cur.fetchall()
            assert len(rows) == 10
            assert all(r["slot_state"] == "reserved" and r["is_dispatchable"] is False for r in rows)
            assert [r["technician_name"] for r in rows] == sorted(r["technician_name"] for r in rows)


async def test_schema_rejects_bad_ranges_and_accepts_adjacent_slots(
    isolated_pg: tuple[Settings, str, FixedClock],
) -> None:
    """Verify M01 finite IST range checks (empty, infinity, closed, midnight) and adjacency acceptance."""
    settings, schema, clock = isolated_pg
    day = clock.tomorrow_date()

    bad_range_sqls = [
        "'empty'::tstzrange",
        f"tstzrange(NULL, '{day.isoformat()} 10:00:00+05:30'::timestamptz, '[)')",
        f"tstzrange('{day.isoformat()} 09:00:00+05:30'::timestamptz, NULL, '[)')",
        f"tstzrange('-infinity'::timestamptz, '{day.isoformat()} 10:00:00+05:30'::timestamptz, '[)')",
        f"tstzrange('{day.isoformat()} 09:00:00+05:30'::timestamptz, 'infinity'::timestamptz, '[)')",
        f"tstzrange('{day.isoformat()} 14:00:00+05:30'::timestamptz, '{day.isoformat()} 15:00:00+05:30'::timestamptz, '[]')",
        f"tstzrange('{day.isoformat()} 07:00:00+05:30'::timestamptz, '{day.isoformat()} 08:00:00+05:30'::timestamptz, '[)')",
        f"tstzrange('{day.isoformat()} 19:30:00+05:30'::timestamptz, '{day.isoformat()} 20:30:00+05:30'::timestamptz, '[)')",
        f"tstzrange('{day.isoformat()} 23:30:00+05:30'::timestamptz, '{(day + timedelta(days=1)).isoformat()} 00:30:00+05:30'::timestamptz, '[)')",
        f"tstzrange('{day.isoformat()} 14:00:00+05:30'::timestamptz, '{day.isoformat()} 16:00:00+05:30'::timestamptz, '[)')",
    ]

    async with await psycopg.AsyncConnection.connect(settings.pg_dsn()) as conn:
        for bad_expr in bad_range_sqls:
            with pytest.raises(pg_errors.CheckViolation):
                async with conn.transaction():
                    async with conn.cursor() as cur:
                        await cur.execute(sql.SQL("SET LOCAL search_path TO {}, public").format(sql.Identifier(schema)))
                        await cur.execute(
                            f"""
                            INSERT INTO visits (
                                visit_id, customer_id, technician_id, service_date, slot_range,
                                booking_status, appliance_type, correlation_id, version
                            )
                            VALUES (%s, %s, %s, %s, {bad_expr}, 'pending_confirmation', 'ac', %s, 1)
                            """,
                            (uuid.uuid4(), C11_ID, T2_ID, day, uuid.uuid4()),
                        )

        async with conn.transaction():
            async with conn.cursor() as cur:
                await cur.execute(sql.SQL("SET LOCAL search_path TO {}, public").format(sql.Identifier(schema)))
                for start_s, end_s, cust in (("12:00", "13:00", C11_ID), ("13:00", "14:00", C12_ID), ("19:00", "20:00", C11_ID)):
                    s_dt, e_dt = parse_ist_slot(day, start_s, end_s)
                    r = Range(s_dt, e_dt, "[)")
                    vid, cid = uuid.uuid4(), uuid.uuid4()
                    await cur.execute(
                        """
                        INSERT INTO visits (
                            visit_id, customer_id, technician_id, service_date, slot_range,
                            booking_status, appliance_type, correlation_id, version
                        )
                        VALUES (%s, %s, %s, %s, %s, 'pending_confirmation', 'ac', %s, 1)
                        """,
                        (vid, cust, T2_ID, day, r, cid),
                    )
                    await cur.execute(
                        """
                        INSERT INTO final_schedule (
                            visit_id, customer_id, technician_id, service_date, slot_range,
                            booking_status, slot_state, is_dispatchable, decision_reason,
                            correlation_id, last_idempotency_key
                        )
                        VALUES (%s, %s, %s, %s, %s, 'pending_confirmation', 'reserved', FALSE,
                                'Adjacent slot test.', %s, %s)
                        """,
                        (vid, cust, T2_ID, day, r, cid, f"adj:{vid}"),
                    )


async def test_schema_enforces_reciprocal_pairs_state_mapping_and_exclusions(
    isolated_pg: tuple[Settings, str, FixedClock],
) -> None:
    """Verify H02 reciprocal 1:1 pairing, state-mapping checks, H03 customer/tech exclusions, and M02 composite FKs."""
    settings, schema, clock = isolated_pg
    day = clock.tomorrow_date()
    s15, e15 = parse_ist_slot(day, "15:00", "16:00")
    r15 = Range(s15, e15, "[)")

    async with await psycopg.AsyncConnection.connect(settings.pg_dsn()) as conn:
        with pytest.raises(pg_errors.ForeignKeyViolation):
            async with conn.transaction():
                async with conn.cursor() as cur:
                    await cur.execute(sql.SQL("SET LOCAL search_path TO {}, public").format(sql.Identifier(schema)))
                    await cur.execute(
                        """
                        INSERT INTO visits (
                            visit_id, customer_id, technician_id, service_date, slot_range,
                            booking_status, appliance_type, correlation_id, version
                        )
                        VALUES (%s, %s, %s, %s, %s, 'pending_confirmation', 'ac', %s, 1)
                        """,
                        (uuid.uuid4(), C11_ID, T2_ID, day, r15, uuid.uuid4()),
                    )

        with pytest.raises(pg_errors.ForeignKeyViolation):
            async with conn.transaction():
                async with conn.cursor() as cur:
                    await cur.execute(sql.SQL("SET LOCAL search_path TO {}, public").format(sql.Identifier(schema)))
                    vid, cid = uuid.uuid4(), uuid.uuid4()
                    await cur.execute(
                        """
                        INSERT INTO visits (
                            visit_id, customer_id, technician_id, service_date, slot_range,
                            booking_status, appliance_type, correlation_id, version
                        )
                        VALUES (%s, %s, %s, %s, %s, 'pending_confirmation', 'ac', %s, 1)
                        """,
                        (vid, C11_ID, T2_ID, day, r15, cid),
                    )
                    await cur.execute(
                        """
                        INSERT INTO final_schedule (
                            visit_id, customer_id, technician_id, service_date, slot_range,
                            booking_status, slot_state, is_dispatchable, decision_reason,
                            correlation_id, last_idempotency_key
                        )
                        VALUES (%s, %s, %s, %s, %s, 'pending_confirmation', 'reserved', FALSE,
                                'Divergent tech.', %s, %s)
                        """,
                        (vid, C11_ID, T3_ID, day, r15, cid, f"div:{vid}"),
                    )

        with pytest.raises(pg_errors.CheckViolation):
            async with conn.transaction():
                async with conn.cursor() as cur:
                    await cur.execute(sql.SQL("SET LOCAL search_path TO {}, public").format(sql.Identifier(schema)))
                    await cur.execute("UPDATE visits SET booking_status = 'cancelled' WHERE visit_id = %s", (V1_ID,))
                    await cur.execute(
                        """
                        UPDATE final_schedule
                        SET booking_status = 'cancelled', slot_state = 'dispatchable', is_dispatchable = TRUE
                        WHERE visit_id = %s
                        """,
                        (V1_ID,),
                    )

        s09, e09 = parse_ist_slot(day, "09:00", "10:00")
        r09 = Range(s09, e09, "[)")
        with pytest.raises(pg_errors.ExclusionViolation):
            async with conn.transaction():
                async with conn.cursor() as cur:
                    await cur.execute(sql.SQL("SET LOCAL search_path TO {}, public").format(sql.Identifier(schema)))
                    vid, cid = uuid.uuid4(), uuid.uuid4()
                    await cur.execute(
                        """
                        INSERT INTO visits (
                            visit_id, customer_id, technician_id, service_date, slot_range,
                            booking_status, appliance_type, correlation_id, version
                        )
                        VALUES (%s, %s, %s, %s, %s, 'pending_confirmation', 'ac', %s, 1)
                        """,
                        (vid, C11_ID, T1_ID, day, r09, cid),
                    )
                    await cur.execute(
                        """
                        INSERT INTO final_schedule (
                            visit_id, customer_id, technician_id, service_date, slot_range,
                            booking_status, slot_state, is_dispatchable, decision_reason,
                            correlation_id, last_idempotency_key
                        )
                        VALUES (%s, %s, %s, %s, %s, 'pending_confirmation', 'reserved', FALSE,
                                'Overlap tech.', %s, %s)
                        """,
                        (vid, C11_ID, T1_ID, day, r09, cid, f"ovt:{vid}"),
                    )

        s12, e12 = parse_ist_slot(day, "12:00", "13:00")
        r12 = Range(s12, e12, "[)")
        c04_id = uuid.UUID("22222222-0000-4000-8000-000000000004")
        with pytest.raises(pg_errors.ExclusionViolation):
            async with conn.transaction():
                async with conn.cursor() as cur:
                    await cur.execute(sql.SQL("SET LOCAL search_path TO {}, public").format(sql.Identifier(schema)))
                    vid, cid = uuid.uuid4(), uuid.uuid4()
                    await cur.execute(
                        """
                        INSERT INTO visits (
                            visit_id, customer_id, technician_id, service_date, slot_range,
                            booking_status, appliance_type, correlation_id, version
                        )
                        VALUES (%s, %s, %s, %s, %s, 'pending_confirmation', 'ac', %s, 1)
                        """,
                        (vid, c04_id, T2_ID, day, r12, cid),
                    )
                    await cur.execute(
                        """
                        INSERT INTO final_schedule (
                            visit_id, customer_id, technician_id, service_date, slot_range,
                            booking_status, slot_state, is_dispatchable, decision_reason,
                            correlation_id, last_idempotency_key
                        )
                        VALUES (%s, %s, %s, %s, %s, 'pending_confirmation', 'reserved', FALSE,
                                'Overlap cust.', %s, %s)
                        """,
                        (vid, c04_id, T2_ID, day, r12, cid, f"ovc:{vid}"),
                    )

        with pytest.raises(pg_errors.ForeignKeyViolation):
            async with conn.transaction():
                async with conn.cursor() as cur:
                    await cur.execute(sql.SQL("SET LOCAL search_path TO {}, public").format(sql.Identifier(schema)))
                    await cur.execute(
                        """
                        INSERT INTO call_responses (
                            call_id, visit_id, customer_id, raw_keypad, outcome,
                            reply_message, correlation_id, idempotency_key
                        )
                        VALUES (%s, %s, %s, '1', 'confirmed_key_1', 'ok', %s, %s)
                        """,
                        (uuid.uuid4(), V1_ID, C02_ID, uuid.uuid4(), f"badfk:{uuid.uuid4()}"),
                    )

        pref_s, pref_e = parse_ist_slot(day, "09:00", "17:00", require_one_hour=False)
        with pytest.raises(pg_errors.UniqueViolation):
            async with conn.transaction():
                async with conn.cursor() as cur:
                    await cur.execute(sql.SQL("SET LOCAL search_path TO {}, public").format(sql.Identifier(schema)))
                    await cur.execute(
                        """
                        INSERT INTO waiting_list (
                            customer_id, service_date, preferred_slot_range,
                            appliance_type, priority_rank, status
                        )
                        VALUES (%s, %s, %s, 'ac', 5, 'waiting')
                        """,
                        (C11_ID, day, Range(pref_s, pref_e, "[)")),
                    )

        tok = uuid.uuid4()
        now_u = clock.now_utc()
        exp_u = clock.offer_expires_at()
        with pytest.raises(pg_errors.ForeignKeyViolation):
            async with conn.transaction():
                async with conn.cursor() as cur:
                    await cur.execute(sql.SQL("SET LOCAL search_path TO {}, public").format(sql.Identifier(schema)))
                    await cur.execute(
                        """
                        UPDATE waiting_list
                        SET status = 'accepted_promoted',
                            offered_technician_id = %s,
                            offered_slot_range = %s,
                            offered_from_visit_id = %s,
                            offer_token = %s,
                            expires_at = %s,
                            accepted_offer_token = %s,
                            mock_customer_accepted = TRUE,
                            mock_accepted_at = %s,
                            promoted_visit_id = %s,
                            promotion_idempotency_key = %s
                        WHERE waitlist_id = %s
                        """,
                        (T2_ID, r15, V2_ID, tok, exp_u, tok, now_u, V1_ID, f"badpromo:{tok}", W1_ID),
                    )

        with pytest.raises(pg_errors.CheckViolation):
            async with conn.transaction():
                async with conn.cursor() as cur:
                    await cur.execute(sql.SQL("SET LOCAL search_path TO {}, public").format(sql.Identifier(schema)))
                    await cur.execute(
                        """
                        UPDATE waiting_list
                        SET status = 'offered',
                            offered_technician_id = %s,
                            offered_slot_range = %s,
                            offered_from_visit_id = %s,
                            offer_token = %s,
                            expires_at = %s,
                            accepted_offer_token = %s,
                            mock_customer_accepted = TRUE,
                            mock_accepted_at = %s
                        WHERE waitlist_id = %s
                        """,
                        (T2_ID, r15, V2_ID, tok, exp_u, tok, now_u, W1_ID),
                    )

        with pytest.raises(pg_errors.UniqueViolation):
            async with conn.transaction():
                async with conn.cursor() as cur:
                    await cur.execute(sql.SQL("SET LOCAL search_path TO {}, public").format(sql.Identifier(schema)))
                    tok1, tok2 = uuid.uuid4(), uuid.uuid4()
                    await cur.execute(
                        """
                        UPDATE waiting_list
                        SET status = 'offered', offered_technician_id = %s, offered_slot_range = %s,
                            offered_from_visit_id = %s, offer_token = %s, expires_at = %s
                        WHERE waitlist_id = %s
                        """,
                        (T2_ID, r15, V2_ID, tok1, exp_u, W1_ID),
                    )
                    await cur.execute(
                        """
                        UPDATE waiting_list
                        SET status = 'offered', offered_technician_id = %s, offered_slot_range = %s,
                            offered_from_visit_id = %s, offer_token = %s, expires_at = %s
                        WHERE waitlist_id = %s
                        """,
                        (T2_ID, r15, V2_ID, tok2, exp_u, W2_ID),
                    )


async def test_tx_confirm_stale_version_illegal_transition_and_replay(
    isolated_pg: tuple[Settings, str, FixedClock],
) -> None:
    """Verify Snapshot start/load, lookup, paired update, durable replay, payload mismatch, stale version, and terminal cancel (H02, H04)."""
    settings, _schema, clock = isolated_pg
    repo = VisitRepository.from_settings(settings, clock=clock)

    start1 = await repo.start(Attempt(visit_id=V1_ID, expected_version=1, request_key="start:v1:1"))
    start2 = await repo.start(Attempt(visit_id=V1_ID, expected_version=1, request_key="start:v1:1"))
    assert start1.identity.call_id == start2.identity.call_id
    assert start1.identity.visit_id == V1_ID
    assert start1.appliance_type == "washer"

    loaded = await repo.load(start1.identity.call_id)
    assert loaded.identity == start1.identity
    assert loaded.version == 1

    with pytest.raises(UnknownTargetError):
        await repo.load(uuid.uuid4())

    with pytest.raises(IdempotencyConflictError):
        await repo.start(Attempt(visit_id=V2_ID, expected_version=1, request_key="start:v1:1"))

    cmd = _make_cmd(
        operation_type="confirm_visit",
        action=Action.CONFIRM_VISIT,
        identity=start1.identity,
        expected_version=1,
        idempotency_key="confirm:v1:1",
        reason="Customer confirmed slot and provided complete details.",
        appliance_problem="Washer leaks near door",
        address_landmark="Near Lake Gate",
    )
    assert await repo.lookup(cmd.operation_type, cmd.idempotency_key, cmd.request_fingerprint) is None

    res1 = await repo.apply(cmd)
    assert res1.replayed is False
    assert res1.decision.version == 2
    assert res1.decision.booking_status == BookingStatus.CONFIRMED_DISPATCHABLE
    assert res1.decision.dispatchable is True

    # Public lookup returns stored result and rejects mismatched fingerprint
    looked = await repo.lookup(cmd.operation_type, cmd.idempotency_key, cmd.request_fingerprint)
    assert looked is not None and looked.replayed is True and looked.decision.version == 2
    with pytest.raises(IdempotencyConflictError):
        await repo.lookup(cmd.operation_type, cmd.idempotency_key, "0" * 64)

    res2 = await repo.apply(cmd)
    assert res2.replayed is True
    assert res2.decision.version == 2

    # Reusing key with modified payload raises IdempotencyConflictError
    modified = _make_cmd(
        operation_type="confirm_visit",
        action=Action.CONFIRM_VISIT,
        identity=start1.identity,
        expected_version=1,
        idempotency_key="confirm:v1:1",
        reason="Customer confirmed slot and provided complete details.",
        appliance_problem="Different problem",
    )
    with pytest.raises(IdempotencyConflictError):
        await repo.apply(modified)

    # Stale expected_version with fresh key raises StaleVersionError
    with pytest.raises(StaleVersionError):
        await repo.apply(cmd.model_copy(update={"idempotency_key": "confirm:v1:stale"}))

    # apply() must forbid ESCALATE_HUMAN and human-sourced proposals
    with pytest.raises(InvalidTransitionError):
        await repo.apply(
            _make_cmd(
                operation_type="bad_escalate",
                action=Action.ESCALATE_HUMAN,
                identity=start1.identity,
                expected_version=2,
                idempotency_key="bad:esc",
                reason="Must use prepare_escalation.",
            )
        )
    with pytest.raises(InvalidTransitionError):
        await repo.apply(
            _make_cmd(
                operation_type="bad_human",
                action=Action.CONFIRM_VISIT,
                identity=start1.identity,
                expected_version=2,
                idempotency_key="bad:human",
                source=ProposalSource.HUMAN,
                reason="Must use consume.",
            )
        )

    # Cancel visit atomically releases slot and becomes terminal
    cancel_cmd = _make_cmd(
        operation_type="cancel_visit",
        action=Action.CANCEL_VISIT,
        identity=start1.identity,
        expected_version=2,
        idempotency_key="cancel:v1:1",
        source=ProposalSource.KEYPAD,
        reason="Customer explicitly cancelled visit via key 2.",
    )
    cancelled = await repo.apply(cancel_cmd)
    assert cancelled.decision.booking_status == BookingStatus.CANCELLED
    assert cancelled.decision.dispatchable is False
    assert cancelled.freed_slot is not None
    assert cancelled.freed_slot.technician_id == T1_ID

    with pytest.raises(InvalidTransitionError):
        await repo.apply(
            _make_cmd(
                operation_type="confirm_visit",
                action=Action.CONFIRM_VISIT,
                identity=start1.identity,
                expected_version=3,
                idempotency_key="confirm:v1:after-cancel",
                reason="Attempt to reopen cancelled booking.",
            )
        )


async def test_tx_two_session_concurrent_slot_race_one_winner(
    isolated_pg: tuple[Settings, str, FixedClock],
) -> None:
    """Two independent connections race for T2 16:00-17:00; exactly one wins and loser keeps original (REQ-15, REL-06)."""
    settings, _schema, clock = isolated_pg
    day = clock.tomorrow_date()
    s16, e16 = parse_ist_slot(day, "16:00", "17:00")
    target_slot = Slot(technician_id=T2_ID, start=s16, end=e16)

    repo_a = VisitRepository.from_settings(settings, clock=clock)
    repo_b = VisitRepository.from_settings(settings, clock=clock)

    cmd_a = _make_cmd(
        operation_type="reschedule_visit",
        action=Action.RESCHEDULE_VISIT,
        identity=_make_identity(V1_ID, C01_ID),
        expected_version=1,
        idempotency_key="race:v1:1600",
        slot=target_slot,
        reason="V1 requested T2 at 16:00-17:00 IST.",
    )
    cmd_b = _make_cmd(
        operation_type="reschedule_visit",
        action=Action.RESCHEDULE_VISIT,
        identity=_make_identity(V5_ID, C05_ID),
        expected_version=1,
        idempotency_key="race:v5:1600",
        slot=target_slot,
        reason="V5 requested T2 at 16:00-17:00 IST.",
    )

    outcomes = await asyncio.gather(
        repo_a.apply(cmd_a),
        repo_b.apply(cmd_b),
        return_exceptions=True,
    )
    winners = [o for o in outcomes if not isinstance(o, Exception)]
    conflicts = [o for o in outcomes if isinstance(o, SlotConflictError)]
    assert len(winners) == 1, f"Expected exactly 1 winner, got outcomes={outcomes!r}"
    assert len(conflicts) == 1, f"Expected exactly 1 SlotConflictError, got outcomes={outcomes!r}"

    winner = winners[0]
    assert winner.decision.booking_status == BookingStatus.RESCHEDULED_DISPATCHABLE
    assert winner.freed_slot is not None

    loser_visit_id = V5_ID if winner.decision.visit_id == V1_ID else V1_ID
    rows = await repo_a.schedule(day)
    by_visit = {r.visit_id: r for r in rows}
    assert by_visit[loser_visit_id].booking_status == BookingStatus.PENDING_CONFIRMATION
    assert by_visit[loser_visit_id].version == 1
    assert by_visit[loser_visit_id].slot_start_ist.endswith("09:00")


async def test_tx_reschedule_full_slot_and_partial_overlap_rules(
    isolated_pg: tuple[Settings, str, FixedClock],
) -> None:
    """Failed move preserves original; available() returns Slot objects; partial overlap yields freed_slot=None (H05, TC05)."""
    settings, _schema, clock = isolated_pg
    day = clock.tomorrow_date()
    repo = VisitRepository.from_settings(settings, clock=clock)

    s10, e10 = parse_ist_slot(day, "10:00", "11:00")
    assert await repo.available(day, s10, e10) == []

    s16, e16 = parse_ist_slot(day, "16:00", "17:00")
    avail_16 = await repo.available(day, s16, e16)
    assert len(avail_16) == 3 and all(isinstance(s, Slot) for s in avail_16)

    v5_ident = _make_identity(V5_ID, C05_ID)
    with pytest.raises(SlotConflictError):
        await repo.apply(
            _make_cmd(
                operation_type="reschedule_visit",
                action=Action.RESCHEDULE_VISIT,
                identity=v5_ident,
                expected_version=1,
                idempotency_key="move:v5:full1000",
                slot=Slot(technician_id=T2_ID, start=s10, end=e10),
                reason="Attempt move into full 10:00 slot.",
            )
        )
    by_visit = {r.visit_id: r for r in await repo.schedule(day)}
    assert by_visit[V5_ID].version == 1
    assert by_visit[V5_ID].booking_status == BookingStatus.PENDING_CONFIRMATION
    assert by_visit[V5_ID].slot_start_ist.endswith("09:00")

    moved = await repo.apply(
        _make_cmd(
            operation_type="reschedule_visit",
            action=Action.RESCHEDULE_VISIT,
            identity=v5_ident,
            expected_version=1,
            idempotency_key="move:v5:1600",
            slot=Slot(technician_id=T2_ID, start=s16, end=e16),
            reason="Moved V5 to open 16:00-17:00 slot.",
        )
    )
    assert moved.freed_slot is not None
    assert moved.freed_slot.start.hour == 9

    # Offering freed slot from disjoint reschedule uses real source status/version and honors caller offer_token
    caller_tok = uuid.uuid4()
    offer_after_move = await repo.apply(
        _make_cmd(
            operation_type="offer_waitlist",
            action=Action.OFFER_WAITLIST,
            identity=v5_ident,
            expected_version=2,
            idempotency_key="offer:w4:from-move",
            source=ProposalSource.QUEUE,
            slot=moved.freed_slot,
            waitlist_id=W4_ID,
            offer_token=caller_tok,
            reason="Offered slot freed by V5 disjoint reschedule.",
        )
    )
    assert offer_after_move.offer_token == caller_tok
    assert offer_after_move.decision.version == 2
    assert offer_after_move.decision.booking_status == BookingStatus.RESCHEDULED_DISPATCHABLE

    loaded_offer = await repo.load_offer(W4_ID)
    assert loaded_offer.status == "offered" and loaded_offer.offer_token == caller_tok
    assert loaded_offer.source_visit_id == V5_ID

    # Partial overlap move V5 from T2 16:00-17:00 -> T2 16:30-17:30 succeeds with freed_slot=None
    s1630, e1730 = parse_ist_slot(day, "16:30", "17:30")
    partial = await repo.apply(
        _make_cmd(
            operation_type="reschedule_visit",
            action=Action.RESCHEDULE_VISIT,
            identity=v5_ident,
            expected_version=2,
            idempotency_key="move:v5:1630",
            slot=Slot(technician_id=T2_ID, start=s1630, end=e1730),
            reason="Shifted V5 by 30 minutes on same technician.",
        )
    )
    assert partial.freed_slot is None


async def test_tx_waitlist_offer_preference_expiry_decline_promotion_and_race(
    isolated_pg: tuple[Settings, str, FixedClock],
) -> None:
    """Verify preference enforcement, token binding, 15-min expiry, same-key offer retry, decline, promotion, and race (H03, H05, ADR-009)."""
    settings, schema, clock = isolated_pg
    day = clock.tomorrow_date()
    repo = VisitRepository.from_settings(settings, clock=clock)
    v2_ident = _make_identity(V2_ID, C02_ID)

    # Probe 4 regression: offering out-of-preference slot 18:00-19:00 to W1 (pref 09:00-17:00) MUST fail
    s18, e18 = parse_ist_slot(day, "18:00", "19:00")
    with pytest.raises(OfferExpiredError, match="preferred_slot_range"):
        await repo.apply(
            _make_cmd(
                operation_type="offer_waitlist",
                action=Action.OFFER_WAITLIST,
                identity=v2_ident,
                expected_version=1,
                idempotency_key="offer:w1:out-of-pref",
                source=ProposalSource.QUEUE,
                slot=Slot(technician_id=T1_ID, start=s18, end=e18),
                waitlist_id=W1_ID,
                reason="Invalid out-of-preference offer.",
            )
        )

    cancelled = await repo.apply(
        _make_cmd(
            operation_type="cancel_visit",
            action=Action.CANCEL_VISIT,
            identity=v2_ident,
            expected_version=1,
            idempotency_key="cancel:v2:wl",
            source=ProposalSource.KEYPAD,
            reason="V2 cancelled by customer.",
        )
    )
    freed = cancelled.freed_slot
    assert freed is not None

    candidates = await repo.queue(day, freed)
    assert [c.waitlist_id for c in candidates][:2] == [W1_ID, W2_ID]
    assert candidates[0].priority_rank == 1

    # Concurrent identical same-key OFFER_WAITLIST retry MUST replay cleanly (no SKIP LOCKED failure)
    repo_offer2 = VisitRepository.from_settings(settings, clock=clock)
    tok1 = uuid.uuid4()
    offer1_cmd = _make_cmd(
        operation_type="offer_waitlist",
        action=Action.OFFER_WAITLIST,
        identity=v2_ident,
        expected_version=2,
        idempotency_key="offer:w1:1",
        source=ProposalSource.QUEUE,
        slot=freed,
        waitlist_id=W1_ID,
        offer_token=tok1,
        reason="Offered freed T1 10:00 slot to priority 1 customer W1.",
    )
    o_a, o_b = await asyncio.gather(repo.apply(offer1_cmd), repo_offer2.apply(offer1_cmd))
    assert o_a.offer_token == tok1 and o_b.offer_token == tok1
    assert {o_a.replayed, o_b.replayed} == {False, True}

    # Wrong token rejected with OfferExpiredError
    with pytest.raises(OfferExpiredError):
        await repo.apply(
            _make_cmd(
                operation_type="promote_waitlist",
                action=Action.PROMOTE_WAITLIST,
                identity=v2_ident,
                expected_version=2,
                idempotency_key="promo:w1:wrongtok",
                source=ProposalSource.QUEUE,
                waitlist_id=W1_ID,
                offer_token=uuid.uuid4(),
                accepted=True,
                reason="Wrong token attempt.",
            )
        )

    # Advance clock past 15-minute expiry -> rejected AND status persisted as 'expired'
    clock.advance(timedelta(minutes=16))
    with pytest.raises(OfferExpiredError, match="expired"):
        await repo.apply(
            _make_cmd(
                operation_type="promote_waitlist",
                action=Action.PROMOTE_WAITLIST,
                identity=v2_ident,
                expected_version=2,
                idempotency_key="promo:w1:expired",
                source=ProposalSource.QUEUE,
                waitlist_id=W1_ID,
                offer_token=tok1,
                accepted=True,
                reason="Late acceptance attempt.",
            )
        )

    assert (await repo.load_offer(W1_ID)).status == "expired"

    # Offer to W2 -> W2 declines cleanly
    offer2 = await repo.apply(
        _make_cmd(
            operation_type="offer_waitlist",
            action=Action.OFFER_WAITLIST,
            identity=v2_ident,
            expected_version=2,
            idempotency_key="offer:w2:1",
            source=ProposalSource.QUEUE,
            slot=freed,
            waitlist_id=W2_ID,
            reason="Offered freed T1 10:00 slot to W2 after W1 expiry.",
        )
    )
    declined = await repo.apply(
        _make_cmd(
            operation_type="promote_waitlist",
            action=Action.PROMOTE_WAITLIST,
            identity=v2_ident,
            expected_version=2,
            idempotency_key="decline:w2:1",
            source=ProposalSource.QUEUE,
            waitlist_id=W2_ID,
            offer_token=offer2.offer_token,
            accepted=False,
            reason="W2 declined the proposed 10:00 slot.",
        )
    )
    assert declined.outcome_status == "offer_declined"
    assert declined.freed_slot == freed
    assert declined.decision.version == 2

    # Offer to W3 -> W3 accepts and gets promoted with new paired visit + schedule
    offer3 = await repo.apply(
        _make_cmd(
            operation_type="offer_waitlist",
            action=Action.OFFER_WAITLIST,
            identity=v2_ident,
            expected_version=2,
            idempotency_key="offer:w3:1",
            source=ProposalSource.QUEUE,
            slot=freed,
            waitlist_id=W3_ID,
            reason="Offered freed T1 10:00 slot to W3 after W2 decline.",
        )
    )
    promoted = await repo.apply(
        _make_cmd(
            operation_type="promote_waitlist",
            action=Action.PROMOTE_WAITLIST,
            identity=v2_ident,
            expected_version=2,
            idempotency_key="promo:w3:1",
            source=ProposalSource.QUEUE,
            waitlist_id=W3_ID,
            offer_token=offer3.offer_token,
            accepted=True,
            reason="W3 accepted the 10:00 slot and was promoted.",
        )
    )
    assert promoted.decision.booking_status == BookingStatus.WAITLIST_PROMOTED_DISPATCHABLE
    assert promoted.decision.dispatchable is True
    assert promoted.decision.visit_id != V2_ID

    # Race: cancel V5 (T2 09:00-10:00), offer to W4, then race W4 promotion vs V1 reschedule into T2 09:00-10:00
    v5_ident = _make_identity(V5_ID, C05_ID)
    c_v5 = await repo.apply(
        _make_cmd(
            operation_type="cancel_visit",
            action=Action.CANCEL_VISIT,
            identity=v5_ident,
            expected_version=1,
            idempotency_key="cancel:v5:race",
            source=ProposalSource.KEYPAD,
            reason="V5 cancelled.",
        )
    )
    assert c_v5.freed_slot is not None
    offer4 = await repo.apply(
        _make_cmd(
            operation_type="offer_waitlist",
            action=Action.OFFER_WAITLIST,
            identity=v5_ident,
            expected_version=2,
            idempotency_key="offer:w4:race",
            source=ProposalSource.QUEUE,
            slot=c_v5.freed_slot,
            waitlist_id=W4_ID,
            reason="Offered T2 09:00 to W4.",
        )
    )
    repo2 = VisitRepository.from_settings(settings, clock=clock)
    race_results = await asyncio.gather(
        repo.apply(
            _make_cmd(
                operation_type="promote_waitlist",
                action=Action.PROMOTE_WAITLIST,
                identity=v5_ident,
                expected_version=2,
                idempotency_key="promo:w4:race",
                source=ProposalSource.QUEUE,
                waitlist_id=W4_ID,
                offer_token=offer4.offer_token,
                accepted=True,
                reason="W4 accepted T2 09:00.",
            )
        ),
        repo2.apply(
            _make_cmd(
                operation_type="reschedule_visit",
                action=Action.RESCHEDULE_VISIT,
                identity=_make_identity(V1_ID, C01_ID),
                expected_version=1,
                idempotency_key="move:v1:race-t2-0900",
                slot=Slot(
                    technician_id=T2_ID,
                    start=c_v5.freed_slot.start,
                    end=c_v5.freed_slot.end,
                ),
                reason="V1 moved to T2 09:00.",
            )
        ),
        return_exceptions=True,
    )
    wins = [r for r in race_results if not isinstance(r, Exception)]
    errs = [r for r in race_results if isinstance(r, SlotConflictError)]
    assert len(wins) == 1 and len(errs) == 1


async def test_tx_dnc_combined_hazard_single_consumption_and_audit_snapshot_flow(
    isolated_pg: tuple[Settings, str, FixedClock],
    isolated_mongo: tuple[Settings, str, pathlib.Path],
) -> None:
    """Verify record_response, combined hazard+DNC, duplicate open ticket handling, single-consumption ResolutionConsumedError, and audit_snapshot -> AuditStore (H04, H06, H07, M02)."""
    pg_settings, schema, clock = isolated_pg
    mg_settings, _db, _spool = isolated_mongo
    repo = VisitRepository.from_settings(pg_settings, clock=clock)

    v6_start = await repo.start(Attempt(visit_id=V6_ID, expected_version=1, request_key="start:v6:1"))
    # M02: record_response rejects mismatched customer_id and text turns
    bad_ident = v6_start.identity.model_copy(update={"customer_id": C01_ID})
    with pytest.raises(InvalidTransitionError):
        await repo.record_response(
            bad_ident,
            Turn(call_id=v6_start.identity.call_id, turn_id=uuid.uuid4(), kind=TurnKind.KEYPAD, value="1"),
            CallOutcome.CONFIRMED_KEY_1,
            "Noted.",
            "resp:v6:badcust",
        )
    with pytest.raises(InvalidTransitionError):
        await repo.record_response(
            v6_start.identity,
            Turn(call_id=v6_start.identity.call_id, turn_id=uuid.uuid4(), kind=TurnKind.TEXT, value="hello"),
            CallOutcome.CONFIRMED_KEY_1,
            "Noted.",
            "resp:v6:textrejected",
        )

    turn1 = Turn(call_id=v6_start.identity.call_id, turn_id=uuid.uuid4(), kind=TurnKind.KEYPAD, value="1")
    await repo.record_response(v6_start.identity, turn1, CallOutcome.CONFIRMED_KEY_1, "Noted.", "resp:v6:1")
    # Exact replay of record_response is idempotent
    await repo.record_response(v6_start.identity, turn1, CallOutcome.CONFIRMED_KEY_1, "Noted.", "resp:v6:1")

    # prepare_escalation() must reject non-ESCALATE_HUMAN proposals
    with pytest.raises(InvalidTransitionError, match="ESCALATE_HUMAN"):
        await repo.prepare_escalation(
            _make_cmd(
                operation_type="prepare_escalation",
                action=Action.CONFIRM_VISIT,
                identity=v6_start.identity,
                expected_version=1,
                idempotency_key="esc:v6:wrong-action",
                reason="Invalid action passed to prepare_escalation.",
            ),
            EscalationReasonCode.URGENT_SAFETY_HAZARD,
            Priority.CRITICAL,
        )

    # H06: Combined urgent hazard + DNC commits critical ticket, escalated_human hold, and customers.do_not_call=TRUE
    prep_cmd = _make_cmd(
        operation_type="prepare_escalation",
        action=Action.ESCALATE_HUMAN,
        identity=v6_start.identity,
        expected_version=1,
        idempotency_key="esc:v6:hazard-dnc",
        reason="Urgent burning smell reported and customer opted out of future calls.",
        hazard=True,
        opt_out=True,
        do_not_call_reason="Customer said do not call again during hazard report",
    )
    esc = await repo.prepare_escalation(
        prep_cmd,
        EscalationReasonCode.URGENT_SAFETY_HAZARD,
        Priority.CRITICAL,
    )
    assert esc.decision.booking_status == BookingStatus.ESCALATED_HUMAN
    assert esc.decision.dispatchable is False
    assert esc.ticket_id is not None
    assert esc.escalation_status == EscalationStatus.OPEN

    # 02-POSTGRESQL.md §11: consume() must reject cross-thread mutation while keeping ticket open
    wrong_thread_ident = v6_start.identity.model_copy(
        update={"thread_id": f"visit:{V6_ID}:call:{uuid.uuid4()}"}
    )
    with pytest.raises(InvalidTransitionError, match="thread_id"):
        await repo.consume(
            esc.ticket_id,
            _make_cmd(
                operation_type="resolve_escalation",
                action=Action.RETAIN_UNCONFIRMED,
                identity=wrong_thread_ident,
                expected_version=2,
                idempotency_key="res:v6:cross-thread-blocked",
                source=ProposalSource.HUMAN,
                reason="Cross-thread resolution attempt must be rejected.",
                resolution_notes="Wrong thread.",
            ),
        )
    assert (await repo.load_ticket(esc.ticket_id)).status == EscalationStatus.OPEN

    # Probe 5 regression: duplicate live escalation under a different key raises InvalidTransitionError (NOT raw UniqueViolation)
    with pytest.raises(InvalidTransitionError, match="active open escalation"):
        await repo.prepare_escalation(
            _make_cmd(
                operation_type="prepare_escalation",
                action=Action.ESCALATE_HUMAN,
                identity=v6_start.identity,
                expected_version=2,
                idempotency_key="esc:v6:second-live-key",
                reason="Duplicate live ticket attempt.",
            ),
            EscalationReasonCode.AMBIGUOUS_TIME,
            Priority.NORMAL,
        )

    # load_ticket() returns typed Ticket and audit_snapshot() feeds directly into AuditStore.write()
    loaded_ticket = await repo.load_ticket(esc.ticket_id)
    assert loaded_ticket.escalation_id == esc.ticket_id
    assert loaded_ticket.priority == Priority.CRITICAL
    assert loaded_ticket.status == EscalationStatus.OPEN
    assert loaded_ticket.version == 2

    audit_snap = await repo.audit_snapshot(v6_start.identity.call_id)
    assert audit_snap.agent_decision_log.sent_to_human is True
    assert audit_snap.human_escalation_context is not None
    assert audit_snap.human_escalation_context.escalation_id == esc.ticket_id

    audit_store = AuditStore.from_settings(mg_settings)
    try:
        await audit_store.ensure_indexes()
        assert await audit_store.write(audit_snap) == AuditStatus.ACKNOWLEDGED
        cases = await audit_store.human_cases()
        assert len(cases) == 1 and cases[0].escalation_id == esc.ticket_id
    finally:
        await audit_store.close()

    # Confirming dispatch on DNC customer via human resolution is blocked
    with pytest.raises(InvalidTransitionError, match="DNC"):
        await repo.consume(
            esc.ticket_id,
            _make_cmd(
                operation_type="resolve_escalation",
                action=Action.CONFIRM_VISIT,
                identity=v6_start.identity,
                expected_version=2,
                idempotency_key="res:v6:confirm-dnc-blocked",
                source=ProposalSource.HUMAN,
                reason="Attempt dispatch despite DNC.",
                resolution_notes="Blocked by DNC.",
            ),
        )

    # H04 single-consumption concurrent resolution race on V3 (non-DNC)
    v3_start = await repo.start(Attempt(visit_id=V3_ID, expected_version=1, request_key="start:v3:1"))
    v3_prep_cmd = _make_cmd(
        operation_type="prepare_escalation",
        action=Action.ESCALATE_HUMAN,
        identity=v3_start.identity,
        expected_version=1,
        idempotency_key="esc:v3:contradiction",
        reason="Customer pressed 1 then stated they will not be home.",
    )
    v3_esc = await repo.prepare_escalation(
        v3_prep_cmd,
        EscalationReasonCode.CONTRADICTORY_CONFIRMATION,
        Priority.HIGH,
    )
    assert v3_esc.decision.booking_status == BookingStatus.CONTRADICTION_HOLD
    ticket_id = v3_esc.ticket_id
    assert ticket_id is not None

    repo_b = VisitRepository.from_settings(pg_settings, clock=clock)
    res_cmd_1 = _make_cmd(
        operation_type="resolve_escalation",
        action=Action.CONFIRM_VISIT,
        identity=v3_start.identity,
        expected_version=2,
        idempotency_key="res:v3:key-alpha",
        source=ProposalSource.HUMAN,
        reason="Human verified customer will be home.",
        resolution_notes="Verified availability.",
    )
    res_cmd_2 = _make_cmd(
        operation_type="resolve_escalation",
        action=Action.CANCEL_VISIT,
        identity=v3_start.identity,
        expected_version=2,
        idempotency_key="res:v3:key-beta",
        source=ProposalSource.HUMAN,
        reason="Competing human cancel resolution.",
        resolution_notes="Competing action.",
    )
    race = await asyncio.gather(
        repo.consume(ticket_id, res_cmd_1),
        repo_b.consume(ticket_id, res_cmd_2),
        return_exceptions=True,
    )
    race_wins = [r for r in race if not isinstance(r, Exception)]
    race_errs = [r for r in race if isinstance(r, ResolutionConsumedError)]
    assert len(race_wins) == 1 and len(race_errs) == 1
    winner_cmd = res_cmd_1 if race_wins[0].idempotency_key == res_cmd_1.idempotency_key else res_cmd_2

    replay_win = await repo.consume(ticket_id, winner_cmd)
    assert replay_win.replayed is True
    assert replay_win.decision.version == 3

    # Replaying prepare_escalation AFTER resolution sees RESOLVED and does NOT reinstate hold!
    replay_prep = await repo.prepare_escalation(
        v3_prep_cmd,
        EscalationReasonCode.CONTRADICTORY_CONFIRMATION,
        Priority.HIGH,
    )
    assert replay_prep.replayed is True
    assert replay_prep.escalation_status == EscalationStatus.RESOLVED

    async with await psycopg.AsyncConnection.connect(pg_settings.pg_dsn(), row_factory=dict_row) as conn:
        async with conn.cursor() as cur:
            await cur.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(schema)))
            await cur.execute("SELECT version, booking_status FROM visits WHERE visit_id = %s", (V3_ID,))
            vrow = await cur.fetchone()
            assert vrow is not None and vrow["version"] == 3
            assert vrow["booking_status"] == race_wins[0].decision.booking_status.value


async def test_tx_edge_cases_dnc_offer_expiry_failed_resolution_and_same_key_race(
    isolated_pg: tuple[Settings, str, FixedClock],
) -> None:
    """Test DNC invalidating pending waitlist offers, failed human reschedule retaining open ticket, and same-key races."""
    settings, schema, clock = isolated_pg
    day = clock.tomorrow_date()
    repo = VisitRepository.from_settings(settings, clock=clock)

    with pytest.raises(ValidationError):
        DetailExtraction(
            appliance_type="washer",
            appliance_problem="leaks",
            address_landmark="Lake Gate",
            preferred_slot_raw="after lunch maybe",
            preferred_slot_iso="2026-12-30T14:00:00+05:30",
            intent_signal=Intent.RESCHEDULE_REQUEST,
            is_ambiguous_time=True,
            is_urgent_safety_hazard=False,
            opt_out_detected=False,
            hazard_type=None,
            customer_question=None,
            detected_language=Language.EN,
        )

    # 1. DNC invalidates open waitlist entry for same customer (H06)
    pref_s, pref_e = parse_ist_slot(day, "14:00", "18:00", require_one_hour=False)
    wl_c08 = uuid.uuid4()
    async with await psycopg.AsyncConnection.connect(settings.pg_dsn()) as conn:
        async with conn.transaction():
            async with conn.cursor() as cur:
                await cur.execute(sql.SQL("SET LOCAL search_path TO {}, public").format(sql.Identifier(schema)))
                await cur.execute(
                    """
                    INSERT INTO waiting_list (
                        waitlist_id, customer_id, service_date, preferred_slot_range,
                        appliance_type, priority_rank, status
                    )
                    VALUES (%s, %s, %s, %s, 'microwave', 9, 'waiting')
                    """,
                    (wl_c08, C08_ID, day, Range(pref_s, pref_e, "[)")),
                )

    v8_ident = _make_identity(V8_ID, C08_ID)
    dnc_res = await repo.apply(
        _make_cmd(
            operation_type="mark_dnc",
            action=Action.MARK_DO_NOT_CALL,
            identity=v8_ident,
            expected_version=1,
            idempotency_key="dnc:v8:1",
            reason="Customer requested Do-Not-Call; booking held non-dispatchable.",
            opt_out=True,
            do_not_call_reason="Said do not call me again",
        )
    )
    assert dnc_res.decision.booking_status == BookingStatus.DNC_HOLD
    assert dnc_res.decision.dispatchable is False

    async with await psycopg.AsyncConnection.connect(settings.pg_dsn(), row_factory=dict_row) as conn:
        async with conn.cursor() as cur:
            await cur.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(schema)))
            await cur.execute("SELECT do_not_call, do_not_call_at FROM customers WHERE customer_id = %s", (C08_ID,))
            crow = await cur.fetchone()
            assert crow is not None and crow["do_not_call"] is True and crow["do_not_call_at"] is not None
            await cur.execute("SELECT status FROM waiting_list WHERE waitlist_id = %s", (wl_c08,))
            wrow = await cur.fetchone()
            assert wrow is not None and wrow["status"] == "expired"

    # 2. Failed human reschedule due to occupied slot rolls back ticket consumption (ticket stays open!)
    v5_ident = _make_identity(V5_ID, C05_ID)
    esc_v5 = await repo.prepare_escalation(
        _make_cmd(
            operation_type="prepare_escalation",
            action=Action.ESCALATE_HUMAN,
            identity=v5_ident,
            expected_version=1,
            idempotency_key="esc:v5:fullslot",
            reason="Requested 10:00 slot is full; escalated for human review.",
        ),
        EscalationReasonCode.SLOT_FULL_NO_ALTERNATIVE,
        Priority.NORMAL,
    )
    assert esc_v5.ticket_id is not None
    s10, e10 = parse_ist_slot(day, "10:00", "11:00")
    with pytest.raises(SlotConflictError):
        await repo.consume(
            esc_v5.ticket_id,
            _make_cmd(
                operation_type="resolve_escalation",
                action=Action.RESCHEDULE_VISIT,
                identity=v5_ident,
                expected_version=2,
                idempotency_key="res:v5:badslot",
                source=ProposalSource.HUMAN,
                slot=Slot(technician_id=T2_ID, start=s10, end=e10),
                reason="Human tried occupied 10:00 slot.",
                resolution_notes="Occupied slot.",
            ),
        )
    assert (await repo.load_ticket(esc_v5.ticket_id)).status == EscalationStatus.OPEN

    # 3. Same-key concurrent identical confirmation race returns valid result with exactly 1 version increment
    repo2 = VisitRepository.from_settings(settings, clock=clock)
    same_cmd = _make_cmd(
        operation_type="confirm_visit",
        action=Action.CONFIRM_VISIT,
        identity=_make_identity(V1_ID, C01_ID),
        expected_version=1,
        idempotency_key="confirm:v1:same-key-race",
        reason="Concurrent identical confirm retry.",
    )
    r_a, r_b = await asyncio.gather(repo.apply(same_cmd), repo2.apply(same_cmd))
    assert r_a.decision.version == 2 and r_b.decision.version == 2
    assert {r_a.replayed, r_b.replayed} == {False, True}

    # 4. Concurrent same-key start() on DIFFERENT visits raises IdempotencyConflictError (never raw UniqueViolation)
    res_start_race = await asyncio.gather(
        repo.start(Attempt(visit_id=V1_ID, expected_version=2, request_key="shared-conflict-start")),
        repo2.start(Attempt(visit_id=V2_ID, expected_version=1, request_key="shared-conflict-start")),
        return_exceptions=True,
    )
    start_wins = [r for r in res_start_race if not isinstance(r, Exception)]
    start_conflicts = [r for r in res_start_race if isinstance(r, IdempotencyConflictError)]
    assert len(start_wins) == 1 and len(start_conflicts) == 1


async def test_tx_security_boundaries_call_isolation_and_technician_guards(
    isolated_pg: tuple[Settings, str, FixedClock],
) -> None:
    """Regression suite for cross-call audit isolation, RETAIN_UNCONFIRMED bounds, tech/day guards, and key/token checks."""
    settings, schema, clock = isolated_pg
    day = clock.tomorrow_date()
    repo = VisitRepository.from_settings(settings, clock=clock)

    # 1. RETAIN_UNCONFIRMED / REQUEST_CLARIFICATION must never commit dispatchable or released statuses
    v1_start = await repo.start(Attempt(visit_id=V1_ID, expected_version=1, request_key="sec:start:v1"))
    for forbidden_status in (BookingStatus.CONFIRMED_DISPATCHABLE, BookingStatus.CANCELLED):
        with pytest.raises(InvalidTransitionError):
            await repo.apply(
                _make_cmd(
                    operation_type="retain_bad",
                    action=Action.RETAIN_UNCONFIRMED,
                    identity=v1_start.identity,
                    expected_version=1,
                    idempotency_key=f"sec:retain:{forbidden_status.value}",
                    reason="Forbidden status override.",
                    target_status=forbidden_status,
                )
            )

    # 2. Cross-call audit_snapshot isolation: Call 2 (DNC suppressed) on V8 must NOT inherit Call 1 escalation/history
    c1 = await repo.start(Attempt(visit_id=V8_ID, expected_version=1, request_key="sec:v8:call1"))
    await repo.prepare_escalation(
        _make_cmd(
            operation_type="prepare_escalation",
            action=Action.ESCALATE_HUMAN,
            identity=c1.identity,
            expected_version=1,
            idempotency_key="sec:v8:esc1",
            reason="Call 1 urgent hazard with DNC.",
            hazard=True,
            opt_out=True,
        ),
        EscalationReasonCode.URGENT_SAFETY_HAZARD,
        Priority.CRITICAL,
    )
    c2 = await repo.start(Attempt(visit_id=V8_ID, expected_version=2, request_key="sec:v8:call2"))
    await repo.record_response(
        c2.identity,
        Turn(call_id=c2.identity.call_id, turn_id=uuid.uuid4(), kind=TurnKind.SILENCE, value=None),
        CallOutcome.SUPPRESSED_DNC,
        "Suppressed due to DNC.",
        "sec:v8:call2:suppressed",
    )
    snap_call1 = await repo.audit_snapshot(c1.identity.call_id)
    snap_call2 = await repo.audit_snapshot(c2.identity.call_id)
    assert snap_call1.agent_decision_log.sent_to_human is True
    assert snap_call1.human_escalation_context is not None
    assert len(snap_call1.decision_history) == 1
    assert snap_call2.agent_decision_log.sent_to_human is False
    assert snap_call2.human_escalation_context is None
    assert len(snap_call2.decision_history) == 0

    # 3. prepare_escalation cross-operation / cross-visit key reuse must raise IdempotencyConflictError
    v2_start = await repo.start(Attempt(visit_id=V2_ID, expected_version=1, request_key="sec:start:v2"))
    with pytest.raises(IdempotencyConflictError):
        await repo.prepare_escalation(
            _make_cmd(
                operation_type="escalate_alt_op",
                action=Action.ESCALATE_HUMAN,
                identity=v2_start.identity,
                expected_version=1,
                idempotency_key="sec:v8:esc1",
                reason="Reusing V8 escalation key on V2.",
            ),
            EscalationReasonCode.AMBIGUOUS_TIME,
            Priority.NORMAL,
        )

    # 4. Nonexistent technician, inactive technician, and cross-day reschedule rejected cleanly
    v5_start = await repo.start(Attempt(visit_id=V5_ID, expected_version=1, request_key="sec:start:v5"))
    s16, e16 = parse_ist_slot(day, "16:00", "17:00")
    with pytest.raises(UnknownTargetError):
        await repo.apply(
            _make_cmd(
                operation_type="reschedule",
                action=Action.RESCHEDULE_VISIT,
                identity=v5_start.identity,
                expected_version=1,
                idempotency_key="sec:v5:missing-tech",
                slot=Slot(technician_id=uuid.uuid4(), start=s16, end=e16),
                reason="Nonexistent technician.",
            )
        )

    next_day = day + timedelta(days=1)
    s_next, e_next = parse_ist_slot(next_day, "16:00", "17:00")
    with pytest.raises(InvalidTransitionError):
        await repo.apply(
            _make_cmd(
                operation_type="reschedule",
                action=Action.RESCHEDULE_VISIT,
                identity=v5_start.identity,
                expected_version=1,
                idempotency_key="sec:v5:cross-day",
                slot=Slot(technician_id=T1_ID, start=s_next, end=e_next),
                reason="Cross-day reschedule forbidden.",
            )
        )

    async with await psycopg.AsyncConnection.connect(settings.pg_dsn(), autocommit=True) as conn:
        async with conn.cursor() as cur:
            await cur.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(schema)))
            await cur.execute("UPDATE technicians SET active = FALSE WHERE technician_id = %s", (T3_ID,))

    with pytest.raises(InvalidTransitionError):
        await repo.apply(
            _make_cmd(
                operation_type="reschedule",
                action=Action.RESCHEDULE_VISIT,
                identity=v5_start.identity,
                expected_version=1,
                idempotency_key="sec:v5:inactive-tech",
                slot=Slot(technician_id=T3_ID, start=s16, end=e16),
                reason="Inactive technician forbidden.",
            )
        )

    # 5. Reused offer_token on OFFER_WAITLIST raises InvalidTransitionError (not SlotConflictError)
    c_v1 = await repo.apply(
        _make_cmd(
            operation_type="cancel",
            action=Action.CANCEL_VISIT,
            identity=v1_start.identity,
            expected_version=1,
            idempotency_key="sec:can:v1",
            reason="Cancel V1 for token test.",
        )
    )
    c_v2 = await repo.apply(
        _make_cmd(
            operation_type="cancel",
            action=Action.CANCEL_VISIT,
            identity=v2_start.identity,
            expected_version=1,
            idempotency_key="sec:can:v2",
            reason="Cancel V2 for token test.",
        )
    )
    shared_token = uuid.uuid4()
    await repo.apply(
        _make_cmd(
            operation_type="offer_waitlist",
            action=Action.OFFER_WAITLIST,
            identity=v1_start.identity,
            expected_version=2,
            idempotency_key="sec:off:w1",
            source=ProposalSource.QUEUE,
            slot=c_v1.freed_slot,
            waitlist_id=W1_ID,
            offer_token=shared_token,
            reason="Offer V1 slot to W1.",
        )
    )
    with pytest.raises(InvalidTransitionError, match="Offer token"):
        await repo.apply(
            _make_cmd(
                operation_type="offer_waitlist",
                action=Action.OFFER_WAITLIST,
                identity=v2_start.identity,
                expected_version=2,
                idempotency_key="sec:off:w2",
                source=ProposalSource.QUEUE,
                slot=c_v2.freed_slot,
                waitlist_id=W2_ID,
                offer_token=shared_token,
                reason="Offer V2 slot with reused token.",
            )
        )

    # 6. Cross-visit call_id in record_response and mismatched command.ticket_id in consume rejected
    cross_ident = v2_start.identity.model_copy(
        update={
            "call_id": v1_start.identity.call_id,
            "thread_id": f"visit:{V2_ID}:call:{v1_start.identity.call_id}",
        }
    )
    with pytest.raises(InvalidTransitionError, match="bound to a different visit"):
        await repo.record_response(
            cross_ident,
            Turn(call_id=v1_start.identity.call_id, turn_id=uuid.uuid4(), kind=TurnKind.KEYPAD, value="7"),
            CallOutcome.INVALID_KEYPAD,
            "Invalid key.",
            "sec:cross-call-resp",
        )

    esc_v5 = await repo.prepare_escalation(
        _make_cmd(
            operation_type="prepare_escalation",
            action=Action.ESCALATE_HUMAN,
            identity=v5_start.identity,
            expected_version=1,
            idempotency_key="sec:esc:v5",
            reason="Escalate V5 for ticket mismatch test.",
        ),
        EscalationReasonCode.AMBIGUOUS_TIME,
        Priority.NORMAL,
    )
    assert esc_v5.ticket_id is not None
    with pytest.raises(InvalidTransitionError, match="ticket_id"):
        await repo.consume(
            esc_v5.ticket_id,
            _make_cmd(
                operation_type="resolve_escalation",
                action=Action.RETAIN_UNCONFIRMED,
                identity=v5_start.identity,
                expected_version=2,
                idempotency_key="sec:res:v5:wrong-ticket",
                source=ProposalSource.HUMAN,
                ticket_id=uuid.uuid4(),
                reason="Mismatched ticket_id.",
            ),
        )


async def test_v24_f5_expired_unanswered_offer_transactional_continuation_and_concurrency(
    isolated_pg: tuple[Settings, str, FixedClock],
) -> None:
    """V24-F5: Unanswered expired offers must expire transactionally on continuation, exclude DNC, and stay concurrency-safe."""
    settings, schema, clock = isolated_pg
    day = clock.tomorrow_date()
    repo_a = VisitRepository.from_settings(settings, clock=clock)
    repo_b = VisitRepository.from_settings(settings, clock=clock)

    v2_start = await repo_a.start(Attempt(visit_id=V2_ID, expected_version=1, request_key="f5:start:v2"))
    cancelled = await repo_a.apply(
        _make_cmd(
            operation_type="cancel_visit",
            action=Action.CANCEL_VISIT,
            identity=v2_start.identity,
            expected_version=1,
            idempotency_key="f5:cancel:v2",
            source=ProposalSource.KEYPAD,
            reason="V2 cancelled to free T1 10:00-11:00.",
        )
    )
    freed = cancelled.freed_slot
    assert freed is not None

    # 1. Offer freed slot to W1 (15-min lifetime via controllable FixedClock)
    offer_w1 = await repo_a.apply(
        _make_cmd(
            operation_type="offer_waitlist",
            action=Action.OFFER_WAITLIST,
            identity=v2_start.identity,
            expected_version=2,
            idempotency_key="f5:offer:w1",
            source=ProposalSource.QUEUE,
            slot=freed,
            waitlist_id=W1_ID,
            reason="Initial offer to W1.",
        )
    )
    assert offer_w1.offer_token is not None

    # 2. Before expiry (14m59s), W1 still holds active offer -> offering to W2 MUST fail with SlotConflictError
    clock.advance(timedelta(minutes=14, seconds=59))
    with pytest.raises(SlotConflictError):
        await repo_a.apply(
            _make_cmd(
                operation_type="offer_waitlist",
                action=Action.OFFER_WAITLIST,
                identity=v2_start.identity,
                expected_version=2,
                idempotency_key="f5:offer:w2:before-expiry",
                source=ProposalSource.QUEUE,
                slot=freed,
                waitlist_id=W2_ID,
                reason="Too early replacement offer.",
            )
        )
    assert (await repo_a.load_offer(W1_ID)).status == "offered"

    # 3. Advance clock past 15-min expiry WITHOUT W1 replying
    clock.advance(timedelta(seconds=2))

    # Mark W2's customer (C12) as DNC -> excluded from queue() AND rejected by OFFER_WAITLIST
    async with await psycopg.AsyncConnection.connect(settings.pg_dsn(), autocommit=True) as conn:
        async with conn.cursor() as cur:
            await cur.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(schema)))
            await cur.execute(
                "UPDATE customers SET do_not_call = TRUE, do_not_call_at = %s WHERE customer_id = %s",
                (clock.now_utc(), C12_ID),
            )
    eligible_ids = [entry.waitlist_id for entry in await repo_a.queue(day, freed)]
    assert W2_ID not in eligible_ids
    assert [W3_ID, W4_ID] == eligible_ids[:2]

    with pytest.raises(OfferExpiredError, match="Do-Not-Call"):
        await repo_a.apply(
            _make_cmd(
                operation_type="offer_waitlist",
                action=Action.OFFER_WAITLIST,
                identity=v2_start.identity,
                expected_version=2,
                idempotency_key="f5:offer:w2:dnc",
                source=ProposalSource.QUEUE,
                slot=freed,
                waitlist_id=W2_ID,
                reason="DNC customer must be excluded.",
            )
        )

    # 4. Concurrent replacement race (W3 vs W4) after W1 expired -> exactly 1 winner, 1 SlotConflictError, W1 expired
    barrier = asyncio.Barrier(2)

    async def _raced_offer(repo: VisitRepository, wl_id: uuid.UUID, key: str) -> object:
        await barrier.wait()
        return await repo.apply(
            _make_cmd(
                operation_type="offer_waitlist",
                action=Action.OFFER_WAITLIST,
                identity=v2_start.identity,
                expected_version=2,
                idempotency_key=key,
                source=ProposalSource.QUEUE,
                slot=freed,
                waitlist_id=wl_id,
                reason=f"Concurrent continuation offer to {wl_id}.",
            )
        )

    outcomes = await asyncio.gather(
        _raced_offer(repo_a, W3_ID, "f5:offer:w3:race"),
        _raced_offer(repo_b, W4_ID, "f5:offer:w4:race"),
        return_exceptions=True,
    )
    winners = [o for o in outcomes if not isinstance(o, Exception)]
    conflicts = [o for o in outcomes if isinstance(o, SlotConflictError)]
    assert len(winners) == 1 and len(conflicts) == 1

    winner_res = winners[0]
    winner_wl = winner_res.waitlist_id
    loser_wl = W4_ID if winner_wl == W3_ID else W3_ID
    assert (await repo_a.load_offer(W1_ID)).status == "expired"
    assert (await repo_a.load_offer(winner_wl)).status == "offered"
    assert (await repo_a.load_offer(loser_wl)).status == "waiting"

    # 5. Expired W1 token CANNOT be accepted
    with pytest.raises(OfferExpiredError):
        await repo_a.apply(
            _make_cmd(
                operation_type="promote_waitlist",
                action=Action.PROMOTE_WAITLIST,
                identity=v2_start.identity,
                expected_version=2,
                idempotency_key="f5:promo:w1:expired-token",
                source=ProposalSource.QUEUE,
                waitlist_id=W1_ID,
                offer_token=offer_w1.offer_token,
                accepted=True,
                reason="Expired token must be rejected.",
            )
        )

    # 6. Winner accepts -> promoted cleanly; loser cannot also receive the occupied slot
    promoted = await repo_a.apply(
        _make_cmd(
            operation_type="promote_waitlist",
            action=Action.PROMOTE_WAITLIST,
            identity=v2_start.identity,
            expected_version=2,
            idempotency_key="f5:promo:winner",
            source=ProposalSource.QUEUE,
            waitlist_id=winner_wl,
            offer_token=winner_res.offer_token,
            accepted=True,
            reason="Replacement candidate accepted freed slot.",
        )
    )
    assert promoted.decision.booking_status == BookingStatus.WAITLIST_PROMOTED_DISPATCHABLE
    assert promoted.decision.dispatchable is True

    with pytest.raises(SlotConflictError):
        await repo_a.apply(
            _make_cmd(
                operation_type="offer_waitlist",
                action=Action.OFFER_WAITLIST,
                identity=v2_start.identity,
                expected_version=2,
                idempotency_key="f5:offer:loser:already-filled",
                source=ProposalSource.QUEUE,
                slot=freed,
                waitlist_id=loser_wl,
                reason="Slot already allocated to winner.",
            )
        )

    # 7. Concurrent race between expired PROMOTE_WAITLIST and replacement OFFER_WAITLIST on V5
    v5_start = await repo_a.start(Attempt(visit_id=V5_ID, expected_version=1, request_key="f5:start:v5"))
    c_v5 = await repo_a.apply(
        _make_cmd(
            operation_type="cancel_visit",
            action=Action.CANCEL_VISIT,
            identity=v5_start.identity,
            expected_version=1,
            idempotency_key="f5:cancel:v5",
            source=ProposalSource.KEYPAD,
            reason="V5 cancelled.",
        )
    )
    assert c_v5.freed_slot is not None
    # Create two fresh waiting entries for C01/C03? No, use loser_wl + a fresh waiting row for C14/C13's non-used customer
    extra_wl = uuid.uuid4()
    pref_s, pref_e = parse_ist_slot(day, "08:00", "18:00", require_one_hour=False)
    async with await psycopg.AsyncConnection.connect(settings.pg_dsn(), autocommit=True) as conn:
        async with conn.cursor() as cur:
            await cur.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(schema)))
            await cur.execute(
                """
                INSERT INTO waiting_list (
                    waitlist_id, customer_id, service_date, preferred_slot_range,
                    appliance_type, priority_rank, status
                )
                VALUES (%s, %s, %s, %s, 'ac', 10, 'waiting')
                """,
                (extra_wl, C03_ID, day, Range(pref_s, pref_e, "[)")),
            )
    off_loser = await repo_a.apply(
        _make_cmd(
            operation_type="offer_waitlist",
            action=Action.OFFER_WAITLIST,
            identity=v5_start.identity,
            expected_version=2,
            idempotency_key="f5:offer:v5:first",
            source=ProposalSource.QUEUE,
            slot=c_v5.freed_slot,
            waitlist_id=loser_wl,
            reason="Offer V5 freed slot.",
        )
    )
    clock.advance(timedelta(minutes=16))
    barrier2 = asyncio.Barrier(2)

    async def _late_accept() -> object:
        await barrier2.wait()
        return await repo_a.apply(
            _make_cmd(
                operation_type="promote_waitlist",
                action=Action.PROMOTE_WAITLIST,
                identity=v5_start.identity,
                expected_version=2,
                idempotency_key="f5:promo:v5:late",
                source=ProposalSource.QUEUE,
                waitlist_id=loser_wl,
                offer_token=off_loser.offer_token,
                accepted=True,
                reason="Late acceptance after expiry.",
            )
        )

    async def _replacement_offer() -> object:
        await barrier2.wait()
        return await repo_b.apply(
            _make_cmd(
                operation_type="offer_waitlist",
                action=Action.OFFER_WAITLIST,
                identity=v5_start.identity,
                expected_version=2,
                idempotency_key="f5:offer:v5:replacement",
                source=ProposalSource.QUEUE,
                slot=c_v5.freed_slot,
                waitlist_id=extra_wl,
                reason="Replacement offer after expiry.",
            )
        )

    r_late, r_repl = await asyncio.gather(_late_accept(), _replacement_offer(), return_exceptions=True)
    assert isinstance(r_late, OfferExpiredError)
    assert not isinstance(r_repl, Exception) and r_repl.waitlist_id == extra_wl
    assert (await repo_a.load_offer(loser_wl)).status == "expired"
    assert (await repo_a.load_offer(extra_wl)).status == "offered"


async def test_v24_f2_cross_operation_promotion_idempotency_conflict_normalized(
    isolated_pg: tuple[Settings, str, FixedClock],
) -> None:
    """V24-F2: Cross-operation reuse of promotion_idempotency_key raises IdempotencyConflictError with atomic rollback."""
    settings, schema, clock = isolated_pg
    repo = VisitRepository.from_settings(settings, clock=clock)

    v1_start = await repo.start(Attempt(visit_id=V1_ID, expected_version=1, request_key="f2:start:v1"))
    v2_start = await repo.start(Attempt(visit_id=V2_ID, expected_version=1, request_key="f2:start:v2"))
    c_v1 = await repo.apply(
        _make_cmd(
            operation_type="cancel_visit",
            action=Action.CANCEL_VISIT,
            identity=v1_start.identity,
            expected_version=1,
            idempotency_key="f2:cancel:v1",
            reason="Cancel V1.",
        )
    )
    c_v2 = await repo.apply(
        _make_cmd(
            operation_type="cancel_visit",
            action=Action.CANCEL_VISIT,
            identity=v2_start.identity,
            expected_version=1,
            idempotency_key="f2:cancel:v2",
            reason="Cancel V2.",
        )
    )
    off1 = await repo.apply(
        _make_cmd(
            operation_type="offer_waitlist",
            action=Action.OFFER_WAITLIST,
            identity=v1_start.identity,
            expected_version=2,
            idempotency_key="f2:offer:w1",
            source=ProposalSource.QUEUE,
            slot=c_v1.freed_slot,
            waitlist_id=W1_ID,
            reason="Offer V1 slot to W1.",
        )
    )
    off2 = await repo.apply(
        _make_cmd(
            operation_type="offer_waitlist",
            action=Action.OFFER_WAITLIST,
            identity=v2_start.identity,
            expected_version=2,
            idempotency_key="f2:offer:w2",
            source=ProposalSource.QUEUE,
            slot=c_v2.freed_slot,
            waitlist_id=W2_ID,
            reason="Offer V2 slot to W2.",
        )
    )

    promo_w1_cmd = _make_cmd(
        operation_type="promote_waitlist_a",
        action=Action.PROMOTE_WAITLIST,
        identity=v1_start.identity,
        expected_version=2,
        idempotency_key="f2:shared-promo-key",
        source=ProposalSource.QUEUE,
        waitlist_id=W1_ID,
        offer_token=off1.offer_token,
        accepted=True,
        reason="W1 accepted.",
    )
    promo_w1 = await repo.apply(promo_w1_cmd)
    assert promo_w1.replayed is False

    # Reusing the same idempotency_key under a different operation_type on W2 MUST raise IdempotencyConflictError
    with pytest.raises(IdempotencyConflictError):
        await repo.apply(
            _make_cmd(
                operation_type="promote_waitlist_b",
                action=Action.PROMOTE_WAITLIST,
                identity=v2_start.identity,
                expected_version=2,
                idempotency_key="f2:shared-promo-key",
                source=ProposalSource.QUEUE,
                waitlist_id=W2_ID,
                offer_token=off2.offer_token,
                accepted=True,
                reason="W2 conflicting promotion key.",
            )
        )

    # Reusing the same idempotency_key under a different operation_type on the SAME waitlist row MUST also raise IdempotencyConflictError
    with pytest.raises(IdempotencyConflictError):
        await repo.apply(
            _make_cmd(
                operation_type="promote_waitlist_b",
                action=Action.PROMOTE_WAITLIST,
                identity=v1_start.identity,
                expected_version=2,
                idempotency_key="f2:shared-promo-key",
                source=ProposalSource.QUEUE,
                waitlist_id=W1_ID,
                offer_token=off1.offer_token,
                accepted=True,
                reason="W1 same-row cross-operation key conflict.",
            )
        )

    # Atomic rollback verified: W2 still 'offered', no leaked visit for C12, exact replay of W1 still works
    assert (await repo.load_offer(W2_ID)).status == "offered"
    async with await psycopg.AsyncConnection.connect(settings.pg_dsn(), row_factory=dict_row) as conn:
        async with conn.cursor() as cur:
            await cur.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(schema)))
            await cur.execute("SELECT COUNT(*) AS cnt FROM visits WHERE customer_id = %s", (C12_ID,))
            assert (await cur.fetchone())["cnt"] == 0  # type: ignore[index]

    replay_w1 = await repo.apply(promo_w1_cmd)
    assert replay_w1.replayed is True and replay_w1.decision.visit_id == promo_w1.decision.visit_id

    # W2 promotes cleanly with a fresh idempotency_key
    promo_w2 = await repo.apply(
        _make_cmd(
            operation_type="promote_waitlist_b",
            action=Action.PROMOTE_WAITLIST,
            identity=v2_start.identity,
            expected_version=2,
            idempotency_key="f2:fresh-promo-key-w2",
            source=ProposalSource.QUEUE,
            waitlist_id=W2_ID,
            offer_token=off2.offer_token,
            accepted=True,
            reason="W2 promoted cleanly with distinct key.",
        )
    )
    assert promo_w2.decision.dispatchable is True


async def test_v24_f3_cross_operation_resolution_idempotency_conflict_normalized(
    isolated_pg: tuple[Settings, str, FixedClock],
) -> None:
    """V24-F3: Cross-operation reuse of resolution_idempotency_key raises IdempotencyConflictError with atomic rollback."""
    settings, _schema, clock = isolated_pg
    repo = VisitRepository.from_settings(settings, clock=clock)

    v3_start = await repo.start(Attempt(visit_id=V3_ID, expected_version=1, request_key="f3:start:v3"))
    v6_start = await repo.start(Attempt(visit_id=V6_ID, expected_version=1, request_key="f3:start:v6"))
    esc_v3 = await repo.prepare_escalation(
        _make_cmd(
            operation_type="prepare_escalation",
            action=Action.ESCALATE_HUMAN,
            identity=v3_start.identity,
            expected_version=1,
            idempotency_key="f3:esc:v3",
            reason="Escalate V3.",
        ),
        EscalationReasonCode.CONTRADICTORY_CONFIRMATION,
        Priority.HIGH,
    )
    esc_v6 = await repo.prepare_escalation(
        _make_cmd(
            operation_type="prepare_escalation",
            action=Action.ESCALATE_HUMAN,
            identity=v6_start.identity,
            expected_version=1,
            idempotency_key="f3:esc:v6",
            reason="Escalate V6.",
        ),
        EscalationReasonCode.URGENT_SAFETY_HAZARD,
        Priority.CRITICAL,
    )
    assert esc_v3.ticket_id is not None and esc_v6.ticket_id is not None

    resolve_v3_cmd = _make_cmd(
        operation_type="human_resolve_a",
        action=Action.CONFIRM_VISIT,
        identity=v3_start.identity,
        expected_version=2,
        idempotency_key="f3:shared-res-key",
        source=ProposalSource.HUMAN,
        reason="Human confirmed V3.",
        resolution_notes="Confirmed V3.",
    )
    res_v3 = await repo.consume(esc_v3.ticket_id, resolve_v3_cmd)
    assert res_v3.replayed is False

    # Reusing the same idempotency_key under a different operation_type on ticket V6 MUST raise IdempotencyConflictError
    with pytest.raises(IdempotencyConflictError):
        await repo.consume(
            esc_v6.ticket_id,
            _make_cmd(
                operation_type="human_resolve_b",
                action=Action.RETAIN_UNCONFIRMED,
                identity=v6_start.identity,
                expected_version=2,
                idempotency_key="f3:shared-res-key",
                source=ProposalSource.HUMAN,
                reason="Conflicting resolution key on V6.",
                resolution_notes="Should fail cleanly.",
            ),
        )

    # Reusing the same idempotency_key under a different operation_type on the SAME ticket MUST also raise IdempotencyConflictError
    with pytest.raises(IdempotencyConflictError):
        await repo.consume(
            esc_v3.ticket_id,
            _make_cmd(
                operation_type="human_resolve_b",
                action=Action.CONFIRM_VISIT,
                identity=v3_start.identity,
                expected_version=2,
                idempotency_key="f3:shared-res-key",
                source=ProposalSource.HUMAN,
                reason="Same-ticket cross-operation key conflict.",
                resolution_notes="Should fail cleanly.",
            ),
        )

    # Atomic rollback verified: V6 ticket stays OPEN, V6 stays version=2, exact replay of V3 works
    t6 = await repo.load_ticket(esc_v6.ticket_id)
    assert t6.status == EscalationStatus.OPEN and t6.version == 2
    replay_v3 = await repo.consume(esc_v3.ticket_id, resolve_v3_cmd)
    assert replay_v3.replayed is True and replay_v3.decision.version == 3

    # V6 ticket resolves cleanly with a fresh key
    res_v6 = await repo.consume(
        esc_v6.ticket_id,
        _make_cmd(
            operation_type="human_resolve_b",
            action=Action.RETAIN_UNCONFIRMED,
            identity=v6_start.identity,
            expected_version=2,
            idempotency_key="f3:fresh-res-key-v6",
            source=ProposalSource.HUMAN,
            reason="Human retained V6 with distinct key.",
            resolution_notes="Retained cleanly.",
        ),
    )
    assert res_v6.escalation_status == EscalationStatus.RESOLVED


async def test_v24_f7_inactive_technician_promotion_rejected_without_state_corruption(
    isolated_pg: tuple[Settings, str, FixedClock],
) -> None:
    """V24-F7: Deactivating a technician after OFFER_WAITLIST rejects PROMOTE_WAITLIST(accepted=True) without corrupting state."""
    settings, schema, clock = isolated_pg
    repo = VisitRepository.from_settings(settings, clock=clock)

    v1_start = await repo.start(Attempt(visit_id=V1_ID, expected_version=1, request_key="f7:start:v1"))
    v2_start = await repo.start(Attempt(visit_id=V2_ID, expected_version=1, request_key="f7:start:v2"))
    c_v1 = await repo.apply(
        _make_cmd(
            operation_type="cancel_visit",
            action=Action.CANCEL_VISIT,
            identity=v1_start.identity,
            expected_version=1,
            idempotency_key="f7:cancel:v1",
            reason="Cancel V1 on T1.",
        )
    )
    c_v2 = await repo.apply(
        _make_cmd(
            operation_type="cancel_visit",
            action=Action.CANCEL_VISIT,
            identity=v2_start.identity,
            expected_version=1,
            idempotency_key="f7:cancel:v2",
            reason="Cancel V2 on T1.",
        )
    )
    off1 = await repo.apply(
        _make_cmd(
            operation_type="offer_waitlist",
            action=Action.OFFER_WAITLIST,
            identity=v1_start.identity,
            expected_version=2,
            idempotency_key="f7:offer:w1",
            source=ProposalSource.QUEUE,
            slot=c_v1.freed_slot,
            waitlist_id=W1_ID,
            reason="Offer T1 09:00 to W1.",
        )
    )
    off2 = await repo.apply(
        _make_cmd(
            operation_type="offer_waitlist",
            action=Action.OFFER_WAITLIST,
            identity=v2_start.identity,
            expected_version=2,
            idempotency_key="f7:offer:w2",
            source=ProposalSource.QUEUE,
            slot=c_v2.freed_slot,
            waitlist_id=W2_ID,
            reason="Offer T1 10:00 to W2.",
        )
    )

    # Deactivate T1 after offers were issued
    async with await psycopg.AsyncConnection.connect(settings.pg_dsn(), autocommit=True) as conn:
        async with conn.cursor() as cur:
            await cur.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(schema)))
            await cur.execute("UPDATE technicians SET active = FALSE WHERE technician_id = %s", (T1_ID,))

    with pytest.raises(InvalidTransitionError, match="inactive"):
        await repo.apply(
            _make_cmd(
                operation_type="promote_waitlist",
                action=Action.PROMOTE_WAITLIST,
                identity=v1_start.identity,
                expected_version=2,
                idempotency_key="f7:promo:w1:inactive-tech",
                source=ProposalSource.QUEUE,
                waitlist_id=W1_ID,
                offer_token=off1.offer_token,
                accepted=True,
                reason="Promotion onto inactive technician must fail.",
            )
        )

    # Offer, visit, and schedule state must remain completely uncorrupted
    wl1_after = await repo.load_offer(W1_ID)
    assert wl1_after.status == "offered"
    assert wl1_after.offer_token == off1.offer_token
    async with await psycopg.AsyncConnection.connect(settings.pg_dsn(), row_factory=dict_row) as conn:
        async with conn.cursor() as cur:
            await cur.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(schema)))
            await cur.execute("SELECT COUNT(*) AS cnt FROM visits WHERE customer_id = %s", (C11_ID,))
            assert (await cur.fetchone())["cnt"] == 0  # type: ignore[index]
            await cur.execute("SELECT COUNT(*) AS cnt FROM final_schedule WHERE customer_id = %s", (C11_ID,))
            assert (await cur.fetchone())["cnt"] == 0  # type: ignore[index]

    # Declining while technician is inactive still succeeds cleanly
    declined_w2 = await repo.apply(
        _make_cmd(
            operation_type="promote_waitlist",
            action=Action.PROMOTE_WAITLIST,
            identity=v2_start.identity,
            expected_version=2,
            idempotency_key="f7:decline:w2",
            source=ProposalSource.QUEUE,
            waitlist_id=W2_ID,
            offer_token=off2.offer_token,
            accepted=False,
            reason="W2 declined.",
        )
    )
    assert declined_w2.outcome_status == "offer_declined"

    # Reactivating T1 allows W1's uncorrupted offer to promote cleanly
    async with await psycopg.AsyncConnection.connect(settings.pg_dsn(), autocommit=True) as conn:
        async with conn.cursor() as cur:
            await cur.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(schema)))
            await cur.execute("UPDATE technicians SET active = TRUE WHERE technician_id = %s", (T1_ID,))

    promoted_w1 = await repo.apply(
        _make_cmd(
            operation_type="promote_waitlist",
            action=Action.PROMOTE_WAITLIST,
            identity=v1_start.identity,
            expected_version=2,
            idempotency_key="f7:promo:w1:reactivated",
            source=ProposalSource.QUEUE,
            waitlist_id=W1_ID,
            offer_token=off1.offer_token,
            accepted=True,
            reason="W1 promoted after T1 reactivated.",
        )
    )
    assert promoted_w1.decision.booking_status == BookingStatus.WAITLIST_PROMOTED_DISPATCHABLE


async def test_v24_f6_dnc_decision_attribution_sequential_and_overlapping(
    isolated_pg: tuple[Settings, str, FixedClock],
) -> None:
    """V24-F6: A SUPPRESSED_DNC call must reflect its own outcome and never inherit an earlier call's decision reason."""
    settings, _schema, clock = isolated_pg
    repo = VisitRepository.from_settings(settings, clock=clock)

    # 1. Sequential TC08 Call 1 (hazard+DNC) -> Call 2 (SUPPRESSED_DNC)
    c1 = await repo.start(Attempt(visit_id=V6_ID, expected_version=1, request_key="f6:v6:call1"))
    await repo.prepare_escalation(
        _make_cmd(
            operation_type="prepare_escalation",
            action=Action.ESCALATE_HUMAN,
            identity=c1.identity,
            expected_version=1,
            idempotency_key="f6:v6:esc1",
            reason="CALL1_HAZARD_AND_DNC_REASON",
            hazard=True,
            opt_out=True,
        ),
        EscalationReasonCode.URGENT_SAFETY_HAZARD,
        Priority.CRITICAL,
    )
    clock.advance(timedelta(seconds=5))
    c2 = await repo.start(Attempt(visit_id=V6_ID, expected_version=2, request_key="f6:v6:call2"))

    # Even BEFORE record_response, Call 2 must NOT inherit Call 1's schedule decision_reason
    snap_c2_pre = await repo.audit_snapshot(c2.identity.call_id)
    assert snap_c2_pre.agent_decision_log.one_line_reason != "CALL1_HAZARD_AND_DNC_REASON"
    assert snap_c2_pre.agent_decision_log.action == "SUPPRESSED_DNC"

    await repo.record_response(
        c2.identity,
        Turn(call_id=c2.identity.call_id, turn_id=uuid.uuid4(), kind=TurnKind.SILENCE, value=None),
        CallOutcome.SUPPRESSED_DNC,
        "Suppressed due to persistent Do-Not-Call preference.",
        "f6:v6:call2:suppressed",
    )
    snap_c1 = await repo.audit_snapshot(c1.identity.call_id)
    snap_c2 = await repo.audit_snapshot(c2.identity.call_id)
    assert snap_c1.agent_decision_log.sent_to_human is True
    assert snap_c1.agent_decision_log.one_line_reason == "CALL1_HAZARD_AND_DNC_REASON"
    assert snap_c2.agent_decision_log.sent_to_human is False
    assert snap_c2.human_escalation_context is None
    assert snap_c2.decision_history == []
    assert snap_c2.agent_decision_log.action == "SUPPRESSED_DNC"
    assert snap_c2.agent_decision_log.one_line_reason == "Suppressed due to persistent Do-Not-Call preference."

    # 2. Overlapping DNC + escalation + human resolution on V8
    v8_c1 = await repo.start(Attempt(visit_id=V8_ID, expected_version=1, request_key="f6:v8:c1"))
    v8_c2 = await repo.start(Attempt(visit_id=V8_ID, expected_version=1, request_key="f6:v8:c2"))
    esc_v8 = await repo.prepare_escalation(
        _make_cmd(
            operation_type="prepare_escalation",
            action=Action.ESCALATE_HUMAN,
            identity=v8_c1.identity,
            expected_version=1,
            idempotency_key="f6:v8:c1:esc",
            reason="V8_C1_HAZARD_DNC",
            hazard=True,
            opt_out=True,
        ),
        EscalationReasonCode.URGENT_SAFETY_HAZARD,
        Priority.CRITICAL,
    )
    assert esc_v8.ticket_id is not None
    await repo.record_response(
        v8_c2.identity,
        Turn(call_id=v8_c2.identity.call_id, turn_id=uuid.uuid4(), kind=TurnKind.SILENCE, value=None),
        CallOutcome.SUPPRESSED_DNC,
        "V8_C2_SUPPRESSED_LINE1\nV8_C2_SUPPRESSED_LINE2",
        "f6:v8:c2:dnc",
    )
    await repo.consume(
        esc_v8.ticket_id,
        _make_cmd(
            operation_type="resolve_escalation",
            action=Action.RETAIN_UNCONFIRMED,
            identity=v8_c1.identity,
            expected_version=2,
            idempotency_key="f6:v8:c1:resolve",
            source=ProposalSource.HUMAN,
            reason="V8_C1_HUMAN_RETAINED",
            resolution_notes="Reviewed.",
        ),
    )

    snap_v8_c1 = await repo.audit_snapshot(v8_c1.identity.call_id)
    snap_v8_c2 = await repo.audit_snapshot(v8_c2.identity.call_id)
    assert snap_v8_c1.agent_decision_log.sent_to_human is True
    assert len(snap_v8_c1.decision_history) == 2
    assert snap_v8_c1.agent_decision_log.one_line_reason == "V8_C1_HUMAN_RETAINED"
    assert snap_v8_c2.agent_decision_log.sent_to_human is False
    assert snap_v8_c2.human_escalation_context is None
    assert snap_v8_c2.decision_history == []
    assert snap_v8_c2.agent_decision_log.action == "SUPPRESSED_DNC"
    assert snap_v8_c2.agent_decision_log.one_line_reason == "V8_C2_SUPPRESSED_LINE1 V8_C2_SUPPRESSED_LINE2"

    # 3. Non-DNC Call 1 on V3 must NOT be retroactively poisoned as SUPPRESSED_DNC when overlapping Call 2 marks DNC
    v3_c1 = await repo.start(Attempt(visit_id=V3_ID, expected_version=1, request_key="f6:v3:c1"))
    v3_c2 = await repo.start(Attempt(visit_id=V3_ID, expected_version=1, request_key="f6:v3:c2"))
    await repo.apply(
        _make_cmd(
            operation_type="mark_dnc",
            action=Action.MARK_DO_NOT_CALL,
            identity=v3_c2.identity,
            expected_version=1,
            idempotency_key="f6:v3:c2:dnc",
            opt_out=True,
            reason="V3_C2_OPT_OUT",
        )
    )
    snap_v3_c1 = await repo.audit_snapshot(v3_c1.identity.call_id)
    snap_v3_c2 = await repo.audit_snapshot(v3_c2.identity.call_id)
    assert snap_v3_c1.agent_decision_log.action != "SUPPRESSED_DNC"
    assert snap_v3_c1.trustguard_checks["do_not_call"] is False
    assert snap_v3_c2.trustguard_checks["do_not_call"] is True
    assert snap_v3_c2.agent_decision_log.one_line_reason == "V3_C2_OPT_OUT"


async def test_v24_f4_overlapping_call_audit_isolation_explicit_ownership(
    isolated_pg: tuple[Settings, str, FixedClock],
) -> None:
    """V24-F4: Overlapping calls on the same visit own only their own mutations and reasons via explicit correlation."""
    settings, _schema, clock = isolated_pg
    repo = VisitRepository.from_settings(settings, clock=clock)

    ov1 = await repo.start(Attempt(visit_id=V3_ID, expected_version=1, request_key="f4:v3:ov1"))
    ov2 = await repo.start(Attempt(visit_id=V3_ID, expected_version=1, request_key="f4:v3:ov2"))

    # ov1 mutates AFTER ov2 already started (previously misattributed to ov2 by created_at time-windowing)
    await repo.apply(
        _make_cmd(
            operation_type="retain_unconfirmed",
            action=Action.RETAIN_UNCONFIRMED,
            identity=ov1.identity,
            expected_version=1,
            idempotency_key="f4:v3:ov1:retain",
            reason="OV1_LATE_RETAIN_REASON",
        )
    )
    snap_ov1_mid = await repo.audit_snapshot(ov1.identity.call_id)
    snap_ov2_mid = await repo.audit_snapshot(ov2.identity.call_id)
    assert [d.action for d in snap_ov1_mid.decision_history] == [Action.RETAIN_UNCONFIRMED.value]
    assert snap_ov1_mid.agent_decision_log.one_line_reason == "OV1_LATE_RETAIN_REASON"
    assert snap_ov2_mid.decision_history == []
    assert snap_ov2_mid.agent_decision_log.one_line_reason != "OV1_LATE_RETAIN_REASON"

    # Advance clock ahead of host wall clock to prove ov1's snapshot stays bit-for-bit stable after ov2 commits
    clock.advance(timedelta(days=2))
    snap_ov1_before_ov2 = await repo.audit_snapshot(ov1.identity.call_id)

    # Now ov2 commits its own distinct mutation
    await repo.apply(
        _make_cmd(
            operation_type="confirm_visit",
            action=Action.CONFIRM_VISIT,
            identity=ov2.identity,
            expected_version=2,
            idempotency_key="f4:v3:ov2:confirm",
            reason="OV2_CONFIRM_REASON",
        )
    )
    snap_ov1 = await repo.audit_snapshot(ov1.identity.call_id)
    snap_ov2 = await repo.audit_snapshot(ov2.identity.call_id)
    assert snap_ov1 == snap_ov1_before_ov2
    assert [d.action for d in snap_ov1.decision_history] == [Action.RETAIN_UNCONFIRMED.value]
    assert snap_ov1.agent_decision_log.one_line_reason == "OV1_LATE_RETAIN_REASON"
    assert [d.action for d in snap_ov2.decision_history] == [Action.CONFIRM_VISIT.value]
    assert snap_ov2.agent_decision_log.one_line_reason == "OV2_CONFIRM_REASON"


async def test_v24_f8_waitlist_source_visit_integrity_and_target_binding(
    isolated_pg: tuple[Settings, str, FixedClock],
) -> None:
    """V24-F8: Validate source visit identity, version, freed-slot eligibility, and PROMOTE_WAITLIST target binding."""
    settings, _schema, clock = isolated_pg
    day = clock.tomorrow_date()
    repo = VisitRepository.from_settings(settings, clock=clock)

    s16, e16 = parse_ist_slot(day, "16:00", "17:00")
    unrelated_free_slot = Slot(technician_id=T2_ID, start=s16, end=e16)

    # 1. pending_confirmation source visit V5 with stale version 99 MUST be rejected for unrelated free slot
    v5_start = await repo.start(Attempt(visit_id=V5_ID, expected_version=1, request_key="f8:start:v5"))
    with pytest.raises(InvalidTransitionError, match="cannot authorize a waiting-list offer"):
        await repo.apply(
            _make_cmd(
                operation_type="offer_waitlist",
                action=Action.OFFER_WAITLIST,
                identity=v5_start.identity,
                expected_version=99,
                idempotency_key="f8:offer:pending-source",
                source=ProposalSource.QUEUE,
                slot=unrelated_free_slot,
                waitlist_id=W1_ID,
                reason="Pending visit cannot authorize offer.",
            )
        )

    # 2. Partial-overlap reschedule on V5 (freed_slot=None) MUST NOT authorize OFFER_WAITLIST
    # Move V5 to T2 16:00-17:00 (v2) then partial-shift to 16:30-17:30 (v3, freed_slot=None)
    await repo.apply(
        _make_cmd(
            operation_type="reschedule_visit",
            action=Action.RESCHEDULE_VISIT,
            identity=v5_start.identity,
            expected_version=1,
            idempotency_key="f8:v5:move-1600",
            slot=unrelated_free_slot,
            reason="Move V5 to 16:00.",
        )
    )
    s1630, e1730 = parse_ist_slot(day, "16:30", "17:30")
    v5_partial = await repo.apply(
        _make_cmd(
            operation_type="reschedule_visit",
            action=Action.RESCHEDULE_VISIT,
            identity=v5_start.identity,
            expected_version=2,
            idempotency_key="f8:v5:partial-1630",
            slot=Slot(technician_id=T2_ID, start=s1630, end=e1730),
            reason="Partial shift with no freed slot.",
        )
    )
    assert v5_partial.freed_slot is None
    s09, e10 = parse_ist_slot(day, "09:00", "10:00")
    with pytest.raises(InvalidTransitionError, match="disjoint freed slot"):
        await repo.apply(
            _make_cmd(
                operation_type="offer_waitlist",
                action=Action.OFFER_WAITLIST,
                identity=v5_start.identity,
                expected_version=3,
                idempotency_key="f8:offer:v5-partial-no-freed",
                source=ProposalSource.QUEUE,
                slot=Slot(technician_id=T2_ID, start=s09, end=e10),
                waitlist_id=W1_ID,
                reason="Partial overlap does not authorize offer.",
            )
        )

    # 3. Cancelled V2 (freed T1 10:00-11:00, version=2): stale version, wrong customer, and wrong slot all rejected
    v2_start = await repo.start(Attempt(visit_id=V2_ID, expected_version=1, request_key="f8:start:v2"))
    c_v2 = await repo.apply(
        _make_cmd(
            operation_type="cancel_visit",
            action=Action.CANCEL_VISIT,
            identity=v2_start.identity,
            expected_version=1,
            idempotency_key="f8:cancel:v2",
            reason="Cancel V2.",
        )
    )
    assert c_v2.freed_slot is not None

    with pytest.raises(StaleVersionError):
        await repo.apply(
            _make_cmd(
                operation_type="offer_waitlist",
                action=Action.OFFER_WAITLIST,
                identity=v2_start.identity,
                expected_version=1,
                idempotency_key="f8:offer:stale-ver",
                source=ProposalSource.QUEUE,
                slot=c_v2.freed_slot,
                waitlist_id=W1_ID,
                reason="Stale source version.",
            )
        )

    wrong_cust_ident = v2_start.identity.model_copy(update={"customer_id": C01_ID})
    with pytest.raises(InvalidTransitionError, match="customer_id"):
        await repo.apply(
            _make_cmd(
                operation_type="offer_waitlist",
                action=Action.OFFER_WAITLIST,
                identity=wrong_cust_ident,
                expected_version=2,
                idempotency_key="f8:offer:wrong-cust",
                source=ProposalSource.QUEUE,
                slot=c_v2.freed_slot,
                waitlist_id=W1_ID,
                reason="Mismatched source customer.",
            )
        )

    s15, e16_t3 = parse_ist_slot(day, "15:00", "16:00")
    with pytest.raises(InvalidTransitionError, match="does not match the slot freed"):
        await repo.apply(
            _make_cmd(
                operation_type="offer_waitlist",
                action=Action.OFFER_WAITLIST,
                identity=v2_start.identity,
                expected_version=2,
                idempotency_key="f8:offer:unrelated-slot",
                source=ProposalSource.QUEUE,
                slot=Slot(technician_id=T3_ID, start=s15, end=e16_t3),
                waitlist_id=W1_ID,
                reason="Unrelated slot not freed by V2.",
            )
        )

    # 4. Valid offer on cancelled V2 succeeds; PROMOTE_WAITLIST rejects mismatched target_visit_id and stale version
    valid_offer = await repo.apply(
        _make_cmd(
            operation_type="offer_waitlist",
            action=Action.OFFER_WAITLIST,
            identity=v2_start.identity,
            expected_version=2,
            idempotency_key="f8:offer:w1:valid",
            source=ProposalSource.QUEUE,
            slot=c_v2.freed_slot,
            waitlist_id=W1_ID,
            reason="Valid V2 freed-slot offer.",
        )
    )

    # Mismatched target_visit_id (V1_ID instead of V2_ID) rejected without corrupting offer
    mismatched_target_cmd = _make_cmd(
        operation_type="promote_waitlist",
        action=Action.PROMOTE_WAITLIST,
        identity=v2_start.identity,
        expected_version=2,
        idempotency_key="f8:promo:mismatched-target",
        source=ProposalSource.QUEUE,
        waitlist_id=W1_ID,
        offer_token=valid_offer.offer_token,
        accepted=True,
        reason="Mismatched target_visit_id.",
    ).model_copy(update={"target_visit_id": V1_ID})
    with pytest.raises(InvalidTransitionError, match="offered_from_visit_id"):
        await repo.apply(mismatched_target_cmd)
    assert (await repo.load_offer(W1_ID)).status == "offered"

    # Stale expected_version on PROMOTE_WAITLIST rejected without corrupting offer
    with pytest.raises(StaleVersionError):
        await repo.apply(
            _make_cmd(
                operation_type="promote_waitlist",
                action=Action.PROMOTE_WAITLIST,
                identity=v2_start.identity,
                expected_version=99,
                idempotency_key="f8:promo:stale-ver",
                source=ProposalSource.QUEUE,
                waitlist_id=W1_ID,
                offer_token=valid_offer.offer_token,
                accepted=True,
                reason="Stale source version on promote.",
            )
        )
    assert (await repo.load_offer(W1_ID)).status == "offered"

    # Unrelated proposal.identity.customer_id and mismatched proposal.slot on PROMOTE_WAITLIST rejected
    with pytest.raises(InvalidTransitionError, match="customer_id"):
        await repo.apply(
            _make_cmd(
                operation_type="promote_waitlist",
                action=Action.PROMOTE_WAITLIST,
                identity=v2_start.identity.model_copy(update={"customer_id": C01_ID}),
                expected_version=2,
                idempotency_key="f8:promo:wrong-cust",
                source=ProposalSource.QUEUE,
                waitlist_id=W1_ID,
                offer_token=valid_offer.offer_token,
                accepted=True,
                reason="Wrong source customer on promote.",
            )
        )
    with pytest.raises(InvalidTransitionError, match="offered waiting-list slot"):
        await repo.apply(
            _make_cmd(
                operation_type="promote_waitlist",
                action=Action.PROMOTE_WAITLIST,
                identity=v2_start.identity,
                expected_version=2,
                idempotency_key="f8:promo:wrong-slot",
                source=ProposalSource.QUEUE,
                slot=Slot(technician_id=T3_ID, start=s15, end=e16_t3),
                waitlist_id=W1_ID,
                offer_token=valid_offer.offer_token,
                accepted=True,
                reason="Mismatched slot on promote.",
            )
        )
    assert (await repo.load_offer(W1_ID)).status == "offered"

    # Valid promotion with matching target_visit_id and version succeeds cleanly
    promoted = await repo.apply(
        _make_cmd(
            operation_type="promote_waitlist",
            action=Action.PROMOTE_WAITLIST,
            identity=v2_start.identity,
            expected_version=2,
            idempotency_key="f8:promo:w1:valid",
            source=ProposalSource.QUEUE,
            waitlist_id=W1_ID,
            offer_token=valid_offer.offer_token,
            accepted=True,
            reason="Valid source-bound promotion.",
        )
    )
    assert promoted.decision.booking_status == BookingStatus.WAITLIST_PROMOTED_DISPATCHABLE
    assert promoted.decision.dispatchable is True

    # Source call audit_snapshot preserves full cancel -> offer -> promote history
    src_audit = await repo.audit_snapshot(v2_start.identity.call_id)
    assert [d.action for d in src_audit.decision_history] == [
        Action.CANCEL_VISIT.value,
        Action.OFFER_WAITLIST.value,
        Action.PROMOTE_WAITLIST.value,
    ]

    # Spent source visit V2 (already promoted to W1) MUST NOT authorize another offer even if promoted visit is later cancelled
    promoted_start = await repo.start(
        Attempt(visit_id=promoted.decision.visit_id, expected_version=1, request_key="f8:start:promoted")
    )
    await repo.apply(
        _make_cmd(
            operation_type="cancel_visit",
            action=Action.CANCEL_VISIT,
            identity=promoted_start.identity,
            expected_version=1,
            idempotency_key="f8:cancel:promoted",
            reason="Cancel promoted visit to free slot again.",
        )
    )
    with pytest.raises(InvalidTransitionError, match="already been promoted"):
        await repo.apply(
            _make_cmd(
                operation_type="offer_waitlist",
                action=Action.OFFER_WAITLIST,
                identity=v2_start.identity,
                expected_version=2,
                idempotency_key="f8:offer:spent-v2",
                source=ProposalSource.QUEUE,
                slot=c_v2.freed_slot,
                waitlist_id=W2_ID,
                reason="Spent V2 must not authorize second promotion.",
            )
        )


async def test_v24_r2_obs5_refreed_slot_recovery_provenance_concurrency_and_stale_tokens(
    isolated_pg: tuple[Settings, str, FixedClock],
) -> None:
    """V24-R2 / OBS-5 (+ OBS-1): Legitimately re-freed slot at a new release version recovers cleanly while spent/stale events fail."""
    settings, schema, clock = isolated_pg
    day = clock.tomorrow_date()
    repo_a = VisitRepository.from_settings(settings, clock=clock)
    repo_b = VisitRepository.from_settings(settings, clock=clock)

    s09, e10 = parse_ist_slot(day, "09:00", "10:00")
    s16, e17 = parse_ist_slot(day, "16:00", "17:00")
    slot_t2_09 = Slot(technician_id=T2_ID, start=s09, end=e10)
    slot_t2_16 = Slot(technician_id=T2_ID, start=s16, end=e17)

    # 1. V5 moves T2 09:00-10:00 -> 16:00-17:00 (move-A, v2); W1 offered and promoted (promote-A)
    v5_call_a = await repo_a.start(Attempt(visit_id=V5_ID, expected_version=1, request_key="r2:v5:call-a"))
    await repo_a.record_response(
        v5_call_a.identity,
        Turn(call_id=v5_call_a.identity.call_id, turn_id=uuid.uuid4(), kind=TurnKind.KEYPAD, value="3"),
        CallOutcome.RESCHEDULE_KEY_3,
        "Reschedule requested.",
        "r2:v5:key-a",
    )
    move_a_cmd = _make_cmd(
        operation_type="reschedule_visit",
        action=Action.RESCHEDULE_VISIT,
        identity=v5_call_a.identity,
        expected_version=1,
        idempotency_key="r2:v5:move-a",
        slot=slot_t2_16,
        reason="V5 moved to T2 16:00 (release v2).",
    )
    move_a = await repo_a.apply(move_a_cmd)
    assert move_a.freed_slot == slot_t2_09
    assert move_a.decision.version == 2

    offer_a_cmd = _make_cmd(
        operation_type="offer_waitlist",
        action=Action.OFFER_WAITLIST,
        identity=v5_call_a.identity,
        expected_version=2,
        idempotency_key="r2:v5:offer-a",
        source=ProposalSource.QUEUE,
        slot=move_a.freed_slot,
        waitlist_id=W1_ID,
        reason="Offer V5 v2 freed slot to W1.",
    )
    offer_a = await repo_a.apply(offer_a_cmd)
    assert offer_a.offer_token is not None

    promote_a_cmd = _make_cmd(
        operation_type="promote_waitlist",
        action=Action.PROMOTE_WAITLIST,
        identity=v5_call_a.identity,
        expected_version=2,
        idempotency_key="r2:v5:promote-a",
        source=ProposalSource.QUEUE,
        waitlist_id=W1_ID,
        offer_token=offer_a.offer_token,
        accepted=True,
        reason="W1 accepted V5 v2 freed slot.",
    )
    promote_a = await repo_a.apply(promote_a_cmd)
    promoted_w1_visit_id = promote_a.decision.visit_id

    # 2. Cancel W1's promoted visit; offering again against SPENT V5 v2 release MUST fail
    w1_cancel_call = await repo_a.start(
        Attempt(visit_id=promoted_w1_visit_id, expected_version=1, request_key="r2:w1:cancel-call")
    )
    await repo_a.record_response(
        w1_cancel_call.identity,
        Turn(call_id=w1_cancel_call.identity.call_id, turn_id=uuid.uuid4(), kind=TurnKind.KEYPAD, value="2"),
        CallOutcome.CANCELLED_KEY_2,
        "Cancelled.",
        "r2:w1:cancel-key",
    )
    await repo_a.apply(
        _make_cmd(
            operation_type="cancel_visit",
            action=Action.CANCEL_VISIT,
            identity=w1_cancel_call.identity,
            expected_version=1,
            idempotency_key="r2:w1:cancel-visit",
            source=ProposalSource.KEYPAD,
            reason="W1 cancelled promoted visit.",
        )
    )
    with pytest.raises(InvalidTransitionError, match="already been promoted"):
        await repo_a.apply(
            _make_cmd(
                operation_type="offer_waitlist",
                action=Action.OFFER_WAITLIST,
                identity=v5_call_a.identity,
                expected_version=2,
                idempotency_key="r2:v5:spent-v2",
                source=ProposalSource.QUEUE,
                slot=slot_t2_09,
                waitlist_id=W2_ID,
                reason="Spent v2 release must stay rejected.",
            )
        )

    # 3. WITHOUT advancing clock (timestamps tied!), V5 moves back at v3 then moves out at v4
    v5_call_b = await repo_a.start(Attempt(visit_id=V5_ID, expected_version=2, request_key="r2:v5:call-b"))
    await repo_a.record_response(
        v5_call_b.identity,
        Turn(call_id=v5_call_b.identity.call_id, turn_id=uuid.uuid4(), kind=TurnKind.KEYPAD, value="3"),
        CallOutcome.RESCHEDULE_KEY_3,
        "Move back requested.",
        "r2:v5:key-b",
    )
    move_b = await repo_a.apply(
        _make_cmd(
            operation_type="reschedule_visit",
            action=Action.RESCHEDULE_VISIT,
            identity=v5_call_b.identity,
            expected_version=2,
            idempotency_key="r2:v5:move-b",
            slot=slot_t2_09,
            reason="V5 moved back to T2 09:00 (v3).",
        )
    )
    assert move_b.decision.version == 3

    v5_call_c = await repo_a.start(Attempt(visit_id=V5_ID, expected_version=3, request_key="r2:v5:call-c"))
    await repo_a.record_response(
        v5_call_c.identity,
        Turn(call_id=v5_call_c.identity.call_id, turn_id=uuid.uuid4(), kind=TurnKind.KEYPAD, value="3"),
        CallOutcome.RESCHEDULE_KEY_3,
        "Move out again requested.",
        "r2:v5:key-c",
    )
    move_c = await repo_a.apply(
        _make_cmd(
            operation_type="reschedule_visit",
            action=Action.RESCHEDULE_VISIT,
            identity=v5_call_c.identity,
            expected_version=3,
            idempotency_key="r2:v5:move-c",
            slot=slot_t2_16,
            reason="V5 moved out to T2 16:00 again (release v4).",
        )
    )
    assert move_c.decision.version == 4
    assert move_c.freed_slot == slot_t2_09

    # T2 09:00 is available and W2 heads eligible queue
    avail = await repo_a.available(day, s09, e10, exclude_visit=V5_ID)
    assert any(s.technician_id == T2_ID for s in avail)
    queue_entries = await repo_a.queue(day, slot_t2_09)
    assert queue_entries and queue_entries[0].waitlist_id == W2_ID

    # 4. Simultaneous competing offers against V5 v4 (W2 vs W3): exactly 1 winner, 1 SlotConflictError
    barrier = asyncio.Barrier(2)

    async def _race_v4_offer(repo: VisitRepository, wl_id: uuid.UUID, key: str) -> object:
        await barrier.wait()
        return await repo.apply(
            _make_cmd(
                operation_type="offer_waitlist",
                action=Action.OFFER_WAITLIST,
                identity=v5_call_c.identity,
                expected_version=4,
                idempotency_key=key,
                source=ProposalSource.QUEUE,
                slot=move_c.freed_slot,
                waitlist_id=wl_id,
                reason=f"Offer V5 v4 re-freed slot to {wl_id}.",
            )
        )

    race_res = await asyncio.gather(
        _race_v4_offer(repo_a, W2_ID, "r2:v5:v4-offer-w2"),
        _race_v4_offer(repo_b, W3_ID, "r2:v5:v4-offer-w3"),
        return_exceptions=True,
    )
    winners = [r for r in race_res if not isinstance(r, Exception)]
    conflicts = [r for r in race_res if isinstance(r, SlotConflictError)]
    assert len(winners) == 1 and len(conflicts) == 1
    win_offer = winners[0]
    assert win_offer.offer_token is not None

    # Stale tokens rejected without corrupting live v4 offer
    with pytest.raises(OfferExpiredError):
        await repo_a.apply(
            _make_cmd(
                operation_type="promote_waitlist",
                action=Action.PROMOTE_WAITLIST,
                identity=v5_call_c.identity,
                expected_version=4,
                idempotency_key="r2:v5:stale-tok1",
                source=ProposalSource.QUEUE,
                waitlist_id=W1_ID,
                offer_token=offer_a.offer_token,
                accepted=True,
                reason="Stale v2 token on v4.",
            )
        )
    with pytest.raises(StaleVersionError):
        await repo_a.apply(
            _make_cmd(
                operation_type="promote_waitlist",
                action=Action.PROMOTE_WAITLIST,
                identity=v5_call_c.identity,
                expected_version=2,
                idempotency_key="r2:v5:stale-ver-on-v4",
                source=ProposalSource.QUEUE,
                waitlist_id=win_offer.waitlist_id,
                offer_token=win_offer.offer_token,
                accepted=True,
                reason="Stale expected_version=2 on v4 offer.",
            )
        )
    assert (await repo_a.load_offer(win_offer.waitlist_id)).status == "offered"

    # Ensure W2 specifically achieves one successful promotion on v4 (if W3 won the race, W3 declines -> W2 offered)
    if win_offer.waitlist_id == W3_ID:
        await repo_a.apply(
            _make_cmd(
                operation_type="promote_waitlist",
                action=Action.PROMOTE_WAITLIST,
                identity=v5_call_c.identity,
                expected_version=4,
                idempotency_key="r2:v5:v4-decline-w3",
                source=ProposalSource.QUEUE,
                waitlist_id=W3_ID,
                offer_token=win_offer.offer_token,
                accepted=False,
                reason="W3 declined; continue to W2.",
            )
        )
        w2_offer = await repo_a.apply(
            _make_cmd(
                operation_type="offer_waitlist",
                action=Action.OFFER_WAITLIST,
                identity=v5_call_c.identity,
                expected_version=4,
                idempotency_key="r2:v5:v4-offer-w2-after-decline",
                source=ProposalSource.QUEUE,
                slot=move_c.freed_slot,
                waitlist_id=W2_ID,
                reason="Offer V5 v4 re-freed slot to W2.",
            )
        )
    else:
        w2_offer = win_offer

    promote_w2_cmd = _make_cmd(
        operation_type="promote_waitlist",
        action=Action.PROMOTE_WAITLIST,
        identity=v5_call_c.identity,
        expected_version=4,
        idempotency_key="r2:v5:v4-promote-w2",
        source=ProposalSource.QUEUE,
        waitlist_id=W2_ID,
        offer_token=w2_offer.offer_token,
        accepted=True,
        reason="W2 accepted V5 v4 re-freed slot.",
    )
    promoted_w2 = await repo_a.apply(promote_w2_cmd)
    assert promoted_w2.decision.booking_status == BookingStatus.WAITLIST_PROMOTED_DISPATCHABLE
    assert promoted_w2.decision.dispatchable is True
    assert (await repo_a.load_offer(W2_ID)).status == "accepted_promoted"

    # Exact retries of earlier operations stay completely stable after later activity
    assert (await repo_a.apply(move_a_cmd)).replayed is True
    assert (await repo_a.apply(offer_a_cmd)).replayed is True
    assert (await repo_a.apply(promote_a_cmd)).replayed is True
    replay_w2 = await repo_a.apply(promote_w2_cmd)
    assert replay_w2.replayed is True and replay_w2.decision == promoted_w2.decision

    # Cancelling W2's promoted visit spends v4 -> another offer on V5 v4 MUST fail
    w2_cancel_call = await repo_a.start(
        Attempt(visit_id=promoted_w2.decision.visit_id, expected_version=1, request_key="r2:w2:cancel-call")
    )
    await repo_a.apply(
        _make_cmd(
            operation_type="cancel_visit",
            action=Action.CANCEL_VISIT,
            identity=w2_cancel_call.identity,
            expected_version=1,
            idempotency_key="r2:w2:cancel-visit",
            source=ProposalSource.KEYPAD,
            reason="Cancel W2 promoted visit.",
        )
    )
    with pytest.raises(InvalidTransitionError, match="already been promoted"):
        await repo_a.apply(
            _make_cmd(
                operation_type="offer_waitlist",
                action=Action.OFFER_WAITLIST,
                identity=v5_call_c.identity,
                expected_version=4,
                idempotency_key="r2:v5:spent-v4",
                source=ProposalSource.QUEUE,
                slot=slot_t2_09,
                waitlist_id=W4_ID,
                reason="Spent v4 release must fail.",
            )
        )

    # 5. Partial-overlap protection still holds after v4 (v5 shift to 16:30 produces no freed slot)
    s1630, e1730 = parse_ist_slot(day, "16:30", "17:30")
    partial = await repo_a.apply(
        _make_cmd(
            operation_type="reschedule_visit",
            action=Action.RESCHEDULE_VISIT,
            identity=v5_call_c.identity,
            expected_version=4,
            idempotency_key="r2:v5:partial-v5",
            slot=Slot(technician_id=T2_ID, start=s1630, end=e1730),
            reason="Partial shift to 16:30 (v5).",
        )
    )
    assert partial.freed_slot is None
    with pytest.raises(InvalidTransitionError, match="disjoint freed slot"):
        await repo_a.apply(
            _make_cmd(
                operation_type="offer_waitlist",
                action=Action.OFFER_WAITLIST,
                identity=v5_call_c.identity,
                expected_version=5,
                idempotency_key="r2:v5:partial-offer-bad",
                source=ProposalSource.QUEUE,
                slot=slot_t2_16,
                waitlist_id=W4_ID,
                reason="Partial shift must not authorize offer.",
            )
        )

    # 6. Superseded unaccepted offer token from v2 cannot be accepted after source moves to v4 (even with expected_version=4)
    s14, e15 = parse_ist_slot(day, "14:00", "15:00")
    s15, e16 = parse_ist_slot(day, "15:00", "16:00")
    slot_t1_09 = Slot(technician_id=T1_ID, start=s09, end=e10)
    slot_t1_15 = Slot(technician_id=T1_ID, start=s15, end=e16)
    v1_call = await repo_a.start(Attempt(visit_id=V1_ID, expected_version=1, request_key="r2:v1:call"))
    v1_m1 = await repo_a.apply(
        _make_cmd(
            operation_type="reschedule_visit",
            action=Action.RESCHEDULE_VISIT,
            identity=v1_call.identity,
            expected_version=1,
            idempotency_key="r2:v1:m1",
            slot=slot_t1_15,
            reason="Move V1 to T1 15:00 (v2).",
        )
    )
    superseded_offer = await repo_a.apply(
        _make_cmd(
            operation_type="offer_waitlist",
            action=Action.OFFER_WAITLIST,
            identity=v1_call.identity,
            expected_version=2,
            idempotency_key="r2:v1:offer-w4-v2",
            source=ProposalSource.QUEUE,
            slot=v1_m1.freed_slot,
            waitlist_id=W4_ID,
            reason="Offer V1 v2 to W4.",
        )
    )
    # V1 moves back to 09:00 (v3) then out to 15:00 (v4) BEFORE W4 responds or expires
    await repo_a.apply(
        _make_cmd(
            operation_type="reschedule_visit",
            action=Action.RESCHEDULE_VISIT,
            identity=v1_call.identity,
            expected_version=2,
            idempotency_key="r2:v1:m2-back",
            slot=slot_t1_09,
            reason="Move V1 back to 09:00 (v3).",
        )
    )
    await repo_a.apply(
        _make_cmd(
            operation_type="reschedule_visit",
            action=Action.RESCHEDULE_VISIT,
            identity=v1_call.identity,
            expected_version=3,
            idempotency_key="r2:v1:m3-out",
            slot=slot_t1_15,
            reason="Move V1 out to 15:00 again (v4).",
        )
    )
    with pytest.raises(OfferExpiredError, match="superseded"):
        await repo_a.apply(
            _make_cmd(
                operation_type="promote_waitlist",
                action=Action.PROMOTE_WAITLIST,
                identity=v1_call.identity,
                expected_version=4,
                idempotency_key="r2:v1:promote-superseded-tok",
                source=ProposalSource.QUEUE,
                waitlist_id=W4_ID,
                offer_token=superseded_offer.offer_token,
                accepted=True,
                reason="Stale v2 token must fail against v4.",
            )
        )
    assert (await repo_a.load_offer(W4_ID)).status == "expired"

    # 7. OBS-1: Reusing move key for OFFER_WAITLIST does not break continuation after decline
    # Create a fresh waiting row for C08 so we can test decline + next offer cleanly
    extra_wl_a, extra_wl_b = uuid.uuid4(), uuid.uuid4()
    pref_s, pref_e = parse_ist_slot(day, "08:00", "18:00", require_one_hour=False)
    async with await psycopg.AsyncConnection.connect(settings.pg_dsn(), autocommit=True) as conn:
        async with conn.cursor() as cur:
            await cur.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(schema)))
            await cur.execute(
                """
                INSERT INTO waiting_list (
                    waitlist_id, customer_id, service_date, preferred_slot_range,
                    appliance_type, priority_rank, status
                )
                VALUES (%s, %s, %s, %s, 'ac', 11, 'waiting'),
                       (%s, %s, %s, %s, 'ac', 12, 'waiting')
                """,
                (extra_wl_a, C03_ID, day, Range(pref_s, pref_e, "[)"), extra_wl_b, C06_ID, day, Range(pref_s, pref_e, "[)")),
            )
    v8_call = await repo_a.start(Attempt(visit_id=V8_ID, expected_version=1, request_key="r2:v8:obs1"))
    v8_move = await repo_a.apply(
        _make_cmd(
            operation_type="reschedule_visit",
            action=Action.RESCHEDULE_VISIT,
            identity=v8_call.identity,
            expected_version=1,
            idempotency_key="r2:obs1-shared-key",
            slot=Slot(technician_id=T3_ID, start=s14, end=e15),
            reason="Move V8 to T3 14:00.",
        )
    )
    assert v8_move.freed_slot is not None
    obs1_first = await repo_a.apply(
        _make_cmd(
            operation_type="offer_waitlist",
            action=Action.OFFER_WAITLIST,
            identity=v8_call.identity,
            expected_version=2,
            idempotency_key="r2:obs1-shared-key",
            source=ProposalSource.QUEUE,
            slot=v8_move.freed_slot,
            waitlist_id=extra_wl_a,
            reason="Offer with reused move key.",
        )
    )
    await repo_a.apply(
        _make_cmd(
            operation_type="promote_waitlist",
            action=Action.PROMOTE_WAITLIST,
            identity=v8_call.identity,
            expected_version=2,
            idempotency_key="r2:obs1-decline",
            source=ProposalSource.QUEUE,
            waitlist_id=extra_wl_a,
            offer_token=obs1_first.offer_token,
            accepted=False,
            reason="Decline first offer.",
        )
    )
    obs1_next = await repo_a.apply(
        _make_cmd(
            operation_type="offer_waitlist",
            action=Action.OFFER_WAITLIST,
            identity=v8_call.identity,
            expected_version=2,
            idempotency_key="r2:obs1-next-offer",
            source=ProposalSource.QUEUE,
            slot=v8_move.freed_slot,
            waitlist_id=extra_wl_b,
            reason="Continuation offer after decline succeeds.",
        )
    )
    assert obs1_next.offer_token is not None


async def test_v24_r2_audit_revision_consistency_across_lifecycle_and_replays(
    isolated_pg: tuple[Settings, str, FixedClock],
    isolated_mongo: tuple[Settings, str, pathlib.Path],
) -> None:
    """V24-R2 / D22: StoredResult.audit_revision must agree with committed audit_snapshot & MongoDB and remain immutable on replay."""
    pg_settings, _schema, clock = isolated_pg
    mg_settings, _db, _spool = isolated_mongo
    repo = VisitRepository.from_settings(pg_settings, clock=clock)
    store = AuditStore.from_settings(mg_settings)

    try:
        await store.ensure_indexes()

        # 1. Exact Codex revisions lifecycle on V2: start -> key 2 -> cancel -> offer W1 -> promote W1
        v2_call = await repo.start(Attempt(visit_id=V2_ID, expected_version=1, request_key="rev:v2:start"))
        await repo.record_response(
            v2_call.identity,
            Turn(call_id=v2_call.identity.call_id, turn_id=uuid.uuid4(), kind=TurnKind.KEYPAD, value="2"),
            CallOutcome.CANCELLED_KEY_2,
            "Cancellation recorded.",
            "rev:v2:key2",
        )
        cancel_cmd = _make_cmd(
            operation_type="cancel_visit",
            action=Action.CANCEL_VISIT,
            identity=v2_call.identity,
            expected_version=1,
            idempotency_key="rev:v2:cancel",
            source=ProposalSource.KEYPAD,
            reason="Customer cancelled via key 2.",
        )
        cancel_res = await repo.apply(cancel_cmd)
        snap_cancel = await repo.audit_snapshot(v2_call.identity.call_id)
        assert await store.write(snap_cancel) == AuditStatus.ACKNOWLEDGED
        mongo_cancel = await store.collection.find_one({"correlation_id": str(v2_call.identity.correlation_id)})
        assert (cancel_res.audit_revision, snap_cancel.audit_revision, mongo_cancel["audit_revision"]) == (3, 3, 3)

        offer_cmd = _make_cmd(
            operation_type="offer_waitlist",
            action=Action.OFFER_WAITLIST,
            identity=v2_call.identity,
            expected_version=2,
            idempotency_key="rev:v2:offer-w1",
            source=ProposalSource.QUEUE,
            slot=cancel_res.freed_slot,
            waitlist_id=W1_ID,
            reason="Offered freed V2 slot to W1.",
        )
        offer_res = await repo.apply(offer_cmd)
        snap_offer = await repo.audit_snapshot(v2_call.identity.call_id)
        assert await store.write(snap_offer) == AuditStatus.ACKNOWLEDGED
        mongo_offer = await store.collection.find_one({"correlation_id": str(v2_call.identity.correlation_id)})
        assert (offer_res.audit_revision, snap_offer.audit_revision, mongo_offer["audit_revision"]) == (4, 4, 4)

        promote_cmd = _make_cmd(
            operation_type="promote_waitlist",
            action=Action.PROMOTE_WAITLIST,
            identity=v2_call.identity,
            expected_version=2,
            idempotency_key="rev:v2:promote-w1",
            source=ProposalSource.QUEUE,
            waitlist_id=W1_ID,
            offer_token=offer_res.offer_token,
            accepted=True,
            reason="W1 accepted freed V2 slot.",
        )
        promote_res = await repo.apply(promote_cmd)
        snap_promote = await repo.audit_snapshot(v2_call.identity.call_id)
        assert await store.write(snap_promote) == AuditStatus.ACKNOWLEDGED
        mongo_promote = await store.collection.find_one({"correlation_id": str(v2_call.identity.correlation_id)})
        assert (promote_res.audit_revision, snap_promote.audit_revision, mongo_promote["audit_revision"]) == (5, 5, 5)

        # Exact replays AFTER subsequent activity must preserve original audit_revisions (3, 4, 5)
        cancel_replay = await repo.apply(cancel_cmd)
        offer_replay = await repo.apply(offer_cmd)
        promote_replay = await repo.apply(promote_cmd)
        assert cancel_replay.replayed is True and cancel_replay.audit_revision == 3
        assert offer_replay.replayed is True and offer_replay.audit_revision == 4
        assert promote_replay.replayed is True and promote_replay.audit_revision == 5

        # 2. Escalation + human resolution lifecycle on V3 + replay preservation
        v3_call = await repo.start(Attempt(visit_id=V3_ID, expected_version=1, request_key="rev:v3:start"))
        await repo.record_response(
            v3_call.identity,
            Turn(call_id=v3_call.identity.call_id, turn_id=uuid.uuid4(), kind=TurnKind.KEYPAD, value="1"),
            CallOutcome.CONFIRMED_KEY_1,
            "Key 1 recorded.",
            "rev:v3:key1",
        )
        esc_cmd = _make_cmd(
            operation_type="prepare_escalation",
            action=Action.ESCALATE_HUMAN,
            identity=v3_call.identity,
            expected_version=1,
            idempotency_key="rev:v3:esc",
            reason="Contradictory confirmation escalated.",
        )
        esc_res = await repo.prepare_escalation(
            esc_cmd,
            EscalationReasonCode.CONTRADICTORY_CONFIRMATION,
            Priority.HIGH,
        )
        assert esc_res.ticket_id is not None
        snap_esc = await repo.audit_snapshot(v3_call.identity.call_id)
        assert await store.write(snap_esc) == AuditStatus.ACKNOWLEDGED
        mongo_esc = await store.collection.find_one({"correlation_id": str(v3_call.identity.correlation_id)})
        assert (esc_res.audit_revision, snap_esc.audit_revision, mongo_esc["audit_revision"]) == (3, 3, 3)

        consume_cmd = _make_cmd(
            operation_type="resolve_escalation",
            action=Action.CONFIRM_VISIT,
            identity=v3_call.identity,
            expected_version=2,
            idempotency_key="rev:v3:resolve",
            source=ProposalSource.HUMAN,
            ticket_id=esc_res.ticket_id,
            reason="Human confirmed V3 visit.",
            resolution_notes="Confirmed directly.",
        )
        consume_res = await repo.consume(esc_res.ticket_id, consume_cmd)
        snap_res = await repo.audit_snapshot(v3_call.identity.call_id)
        assert await store.write(snap_res) == AuditStatus.ACKNOWLEDGED
        mongo_res = await store.collection.find_one({"correlation_id": str(v3_call.identity.correlation_id)})
        assert (consume_res.audit_revision, snap_res.audit_revision, mongo_res["audit_revision"]) == (5, 5, 5)

        # Replay of prepare_escalation & consume preserves original revisions (3 and 5)
        esc_replay = await repo.prepare_escalation(
            esc_cmd,
            EscalationReasonCode.CONTRADICTORY_CONFIRMATION,
            Priority.HIGH,
        )
        consume_replay = await repo.consume(esc_res.ticket_id, consume_cmd)
        assert esc_replay.replayed is True and esc_replay.audit_revision == 3
        assert esc_replay.escalation_status == EscalationStatus.RESOLVED
        assert consume_replay.replayed is True and consume_replay.audit_revision == 5

        # 3. Overlapping calls on V1 keep independent per-call audit revisions matching their snapshots
        ov1 = await repo.start(Attempt(visit_id=V1_ID, expected_version=1, request_key="rev:v1:ov1"))
        ov2 = await repo.start(Attempt(visit_id=V1_ID, expected_version=1, request_key="rev:v1:ov2"))
        r_ov1 = await repo.apply(
            _make_cmd(
                operation_type="retain_unconfirmed",
                action=Action.RETAIN_UNCONFIRMED,
                identity=ov1.identity,
                expected_version=1,
                idempotency_key="rev:v1:ov1:retain",
                reason="OV1 retained.",
            )
        )
        assert r_ov1.audit_revision == (await repo.audit_snapshot(ov1.identity.call_id)).audit_revision == 2

        r_ov2 = await repo.apply(
            _make_cmd(
                operation_type="confirm_visit",
                action=Action.CONFIRM_VISIT,
                identity=ov2.identity,
                expected_version=2,
                idempotency_key="rev:v1:ov2:confirm",
                reason="OV2 confirmed.",
            )
        )
        assert r_ov2.audit_revision == (await repo.audit_snapshot(ov2.identity.call_id)).audit_revision == 2
        # Call 1's snapshot revision remains unaffected by Call 2
        assert (await repo.audit_snapshot(ov1.identity.call_id)).audit_revision == 2

        # 4. Call-identity binding guards reject mismatched thread_id, cross-visit call_id, and correlation_id drift
        v6_call = await repo.start(Attempt(visit_id=V6_ID, expected_version=1, request_key="rev:v6:start"))
        with pytest.raises(InvalidTransitionError, match="thread_id"):
            await repo.apply(
                _make_cmd(
                    operation_type="retain_unconfirmed",
                    action=Action.RETAIN_UNCONFIRMED,
                    identity=v6_call.identity.model_copy(update={"thread_id": "visit:forged:call:forged"}),
                    expected_version=1,
                    idempotency_key="rev:v6:bad-thread",
                    reason="Mismatched thread_id must fail.",
                )
            )
        with pytest.raises(InvalidTransitionError, match="bound to a different visit"):
            await repo.apply(
                _make_cmd(
                    operation_type="retain_unconfirmed",
                    action=Action.RETAIN_UNCONFIRMED,
                    identity=v6_call.identity.model_copy(
                        update={
                            "call_id": ov1.identity.call_id,
                            "thread_id": f"visit:{V6_ID}:call:{ov1.identity.call_id}",
                        }
                    ),
                    expected_version=1,
                    idempotency_key="rev:v6:cross-visit-call",
                    reason="Cross-visit call_id must fail.",
                )
            )
        with pytest.raises(InvalidTransitionError, match="correlation_id"):
            await repo.prepare_escalation(
                _make_cmd(
                    operation_type="prepare_escalation",
                    action=Action.ESCALATE_HUMAN,
                    identity=v6_call.identity.model_copy(update={"correlation_id": uuid.uuid4()}),
                    expected_version=1,
                    idempotency_key="rev:v6:bad-corr",
                    reason="Mismatched correlation_id must fail.",
                ),
                EscalationReasonCode.AMBIGUOUS_TIME,
                Priority.NORMAL,
            )
        assert (await repo.audit_snapshot(v6_call.identity.call_id)).audit_revision == 1
        assert (await repo.audit_snapshot(ov1.identity.call_id)).audit_revision == 2
    finally:
        await store.close()

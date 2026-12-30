"""Independent V24 evidence. Run from the repository root with the locked environment.
Only fresh, randomly named test namespaces and temporary recovery files are written.
"""

import asyncio
import json
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID, uuid4

import psycopg
import pymongo
from psycopg import sql
from psycopg.rows import dict_row

from voxrelay import contracts as c
from voxrelay.audit import AuditStore
from voxrelay.clock import FixedClock
from voxrelay.config import load_settings
from voxrelay.db import VisitRepository
from voxrelay.setup import run_init, run_replay

seed = json.loads(Path("03-implementation/fixtures/scenario.json").read_text())
ids = {
    r["alias"]: UUID(r[field])
    for group, field in (
        ("technicians", "technician_id"),
        ("customers", "customer_id"),
        ("visits", "visit_id"),
        ("waiting_list", "waitlist_id"),
    )
    for r in seed[group]
}
clock = FixedClock(datetime.fromisoformat("2026-12-29T10:00:00+05:30"))
date = clock.tomorrow_date()
passed, blocked = [], []


def check(label, ok, detail=""):
    (passed if ok else blocked).append(label)
    print("PASS" if ok else "BLOCKED", label, detail, flush=True)


def slot(tech, start, offset=0):
    begin = datetime.fromisoformat(f"{date}T{start}:00+05:30") + timedelta(days=offset)
    return c.Slot(technician_id=ids[tech], start=begin, end=begin + timedelta(hours=1))


async def start(repo, alias, version=1, suffix=""):
    return await repo.start(
        c.Attempt(
            visit_id=ids[alias], expected_version=version, request_key=f"start-{alias}{suffix}"
        )
    )


def cmd(
    snapshot,
    action,
    key,
    *,
    operation=None,
    version=None,
    source=c.ProposalSource.CUSTOMER,
    target=None,
    hazard=False,
    opt_out=False,
    slot=None,
    **kwargs,
):
    identity = snapshot.identity
    proposal = c.Proposal(
        action=action,
        identity=identity,
        expected_version=version or snapshot.version,
        source=source,
        reason=f"Mock decision {key}.",
        slot=slot,
        evidence=["mock instruction"],
        flags=c.Flags(hazard=hazard, opt_out=opt_out, source="review"),
    )
    op = operation or action.value.lower()
    target = target or identity.visit_id
    body = {"proposal": proposal.model_dump(mode="json"), **kwargs}
    return c.CommandData(
        operation_type=op,
        idempotency_key=key,
        request_fingerprint=c.compute_request_fingerprint(op, target, body),
        target_visit_id=target,
        proposal=proposal,
        **kwargs,
    )


async def record(repo, snap, key, raw, outcome, reply="Recorded mock response."):
    turn = c.Turn(
        call_id=snap.identity.call_id,
        turn_id=uuid4(),
        kind=c.TurnKind.KEYPAD if raw else c.TurnKind.SILENCE,
        value=raw,
    )
    await repo.record_response(snap.identity, turn, outcome, reply, key)


async def sql_rows(settings, query, params=()):
    async with await psycopg.AsyncConnection.connect(
        settings.pg_dsn(), row_factory=dict_row
    ) as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                sql.SQL("SET LOCAL search_path TO {}, public").format(
                    sql.Identifier(settings.pg_schema)
                )
            )
            await cur.execute(query, params)
            return await cur.fetchall() if cur.description else []


async def pair(settings, alias):
    return (
        await sql_rows(
            settings,
            """
        SELECT v.version,v.service_date,v.technician_id,v.slot_range,v.booking_status,
               f.slot_state,f.is_dispatchable,f.decision_reason
        FROM visits v JOIN final_schedule f USING (visit_id,customer_id,technician_id,service_date,slot_range,booking_status)
        WHERE v.visit_id = %s
    """,
            (ids[alias],),
        )
    )[0]


async def rejected(label, awaitable, errors):
    try:
        await awaitable
    except errors as exc:
        check(label, True, type(exc).__name__)
    except (c.VoxRelayError, psycopg.Error) as exc:
        check(
            label,
            False,
            type(exc).__name__
            + " "
            + str(getattr(getattr(exc, "diag", None), "constraint_name", "")),
        )
    else:
        check(label, False, "accepted")


async def cancel(repo, alias):
    s = await start(repo, alias)
    await record(repo, s, "key-" + alias, "2", c.CallOutcome.CANCELLED_KEY_2)
    result = await repo.apply(
        cmd(s, c.Action.CANCEL_VISIT, "cancel-" + alias, source=c.ProposalSource.KEYPAD)
    )
    return await repo.load(s.identity.call_id), result


def offer(s, freed, alias, key, **kw):
    return cmd(
        s,
        c.Action.OFFER_WAITLIST,
        key,
        source=c.ProposalSource.QUEUE,
        slot=freed,
        waitlist_id=ids[alias],
        offer_token=uuid4(),
        **kw,
    )


def accept(s, issue, key, **kw):
    return cmd(
        s,
        c.Action.PROMOTE_WAITLIST,
        key,
        source=c.ProposalSource.QUEUE,
        waitlist_id=issue.waitlist_id,
        offer_token=issue.offer_token,
        accepted=True,
        **kw,
    )


async def prepare(repo, alias, *, hazard=False, opt_out=False):
    s = await start(repo, alias)
    code = (
        c.EscalationReasonCode.URGENT_SAFETY_HAZARD
        if hazard
        else c.EscalationReasonCode.CONTRADICTORY_CONFIRMATION
    )
    severity = c.Priority.CRITICAL if hazard else c.Priority.HIGH
    command = cmd(s, c.Action.ESCALATE_HUMAN, "review-" + alias, hazard=hazard, opt_out=opt_out)
    answer = await repo.prepare_escalation(command, code, severity)
    return await repo.load(s.identity.call_id), answer


def resolve(s, key, **kw):
    return cmd(
        s,
        c.Action.RETAIN_UNCONFIRMED,
        key,
        source=c.ProposalSource.HUMAN,
        ticket_id=s.active_ticket,
        resolution_notes="Retain the original booking for review.",
        **kw,
    )


async def constraints(settings, repo, store):
    rows = await repo.schedule(date)
    check(
        "Ten dated reserved pairs",
        len(rows) == 10
        and all(
            r.start_ist.date() == date
            and r.slot_state == c.SlotState.RESERVED
            and not r.is_dispatchable
            for r in rows
        ),
    )
    for label, query, params, error in [
        (
            "Orphan schedule",
            "DELETE FROM final_schedule WHERE visit_id=%s",
            (ids["V1"],),
            psycopg.errors.ForeignKeyViolation,
        ),
        (
            "Different customer",
            "UPDATE final_schedule SET customer_id=%s WHERE visit_id=%s",
            (ids["C11"], ids["V1"]),
            psycopg.errors.ForeignKeyViolation,
        ),
        (
            "Divergent visit",
            "UPDATE visits SET technician_id=%s WHERE visit_id=%s",
            (ids["T3"], ids["V1"]),
            psycopg.errors.ForeignKeyViolation,
        ),
        (
            "Infinite interval",
            "UPDATE visits SET slot_range=tstzrange('2026-12-30 09:00+05:30','infinity','[)') WHERE visit_id=%s",
            (ids["V1"],),
            psycopg.errors.CheckViolation,
        ),
        (
            "Cross-day interval",
            "UPDATE visits SET slot_range=tstzrange('2026-12-30 23:30+05:30','2026-12-31 00:30+05:30','[)') WHERE visit_id=%s",
            (ids["V1"],),
            psycopg.errors.CheckViolation,
        ),
        (
            "Duplicate waiting customer",
            "INSERT INTO waiting_list(customer_id,service_date,preferred_slot_range,appliance_type,priority_rank) SELECT customer_id,service_date,preferred_slot_range,appliance_type,priority_rank FROM waiting_list WHERE waitlist_id=%s",
            (ids["W1"],),
            psycopg.errors.UniqueViolation,
        ),
    ]:
        await rejected(label, sql_rows(settings, query, params), error)
    # V4 is the only visit at noon. T2 is free and C04 already has a visit on T1.
    for title, customer, tech in [
        ("Customer exclusion", "C04", "T2"),
        ("Technician exclusion", "C11", "T1"),
    ]:
        try:
            async with await psycopg.AsyncConnection.connect(settings.pg_dsn()) as conn:
                await conn.execute(
                    sql.SQL("SET LOCAL search_path TO {}, public").format(
                        sql.Identifier(settings.pg_schema)
                    )
                )
                new = uuid4()
                await conn.execute(
                    """
                    INSERT INTO visits(visit_id,customer_id,technician_id,service_date,slot_range,booking_status,appliance_type,correlation_id)
                    SELECT %s,%s,%s,service_date,slot_range,booking_status,appliance_type,%s FROM visits WHERE visit_id=%s
                """,
                    (new, ids[customer], ids[tech], uuid4(), ids["V4"]),
                )
                await conn.execute(
                    """
                    INSERT INTO final_schedule(visit_id,customer_id,technician_id,service_date,slot_range,booking_status,
                        slot_state,is_dispatchable,decision_reason,correlation_id,last_idempotency_key)
                    SELECT visit_id,customer_id,technician_id,service_date,slot_range,booking_status,
                        'reserved',false,'Overlap probe.',correlation_id,'overlap-probe' FROM visits WHERE visit_id=%s
                """,
                    (new,),
                )
        except psycopg.errors.ExclusionViolation as exc:
            expected = (
                "excl_no_customer_double_booking"
                if customer == "C04"
                else "excl_no_technician_double_booking"
            )
            check(
                title,
                exc.diag.constraint_name == expected,
                exc.diag.constraint_name + " " + exc.sqlstate,
            )
        else:
            check(title, False)
    s = await start(repo, "V5")
    before = await pair(settings, "V5")
    await rejected(
        "Off-day move",
        repo.apply(cmd(s, c.Action.RESCHEDULE_VISIT, "wrong-day", slot=slot("T2", "16:00", 1))),
        c.InvalidTransitionError,
    )
    await rejected(
        "Full slot",
        repo.apply(cmd(s, c.Action.RESCHEDULE_VISIT, "full", slot=slot("T2", "10:00"))),
        c.SlotConflictError,
    )
    await sql_rows(
        settings,
        "ALTER TABLE final_schedule ADD CONSTRAINT v24_reject CHECK (last_idempotency_key <> 'forced')",
    )
    await rejected(
        "Forced cancellation failure",
        repo.apply(cmd(s, c.Action.CANCEL_VISIT, "forced")),
        psycopg.errors.CheckViolation,
    )
    check(
        "Failed transactions roll back",
        before == await pair(settings, "V5")
        and not await sql_rows(
            settings,
            "SELECT 1 FROM mutation_idempotency_records WHERE idempotency_key IN ('full','forced','wrong-day')",
        ),
    )
    await sql_rows(settings, "ALTER TABLE final_schedule DROP CONSTRAINT v24_reject")
    other = VisitRepository.from_settings(settings, clock=clock)
    requests = [
        cmd(
            await start(repo, alias),
            c.Action.RESCHEDULE_VISIT,
            "race-" + alias,
            slot=slot("T1", "16:00"),
        )
        for alias in ("V1", "V2")
    ]
    results = await asyncio.gather(
        repo.apply(requests[0]), other.apply(requests[1]), return_exceptions=True
    )
    check(
        "Two-session race",
        sum(isinstance(r, c.StoredResult) for r in results) == 1
        and sum(isinstance(r, c.SlotConflictError) for r in results) == 1,
        str([type(r).__name__ for r in results]),
    )
    if any(isinstance(r, c.StoredResult) for r in results):
        winner = next(i for i, r in enumerate(results) if isinstance(r, c.StoredResult))
        loser = await pair(settings, ("V2", "V1")[winner])
        check(
            "Losing reservation intact",
            loser["version"] == 1
            and loser["slot_range"].lower == slot("T1", ("10:00", "09:00")[winner]).start,
        )
        ret = await other.apply(requests[winner])
        check("Exact replay", ret.replayed and ret.decision == results[winner].decision)
        changed = requests[winner].model_copy(update={"request_fingerprint": "different"})
        await rejected("Changed fingerprint", repo.apply(changed), c.IdempotencyConflictError)


async def waitlist(settings, repo, store):
    s, release = await cancel(repo, "V5")
    candidate = offer(s, release.freed_slot, "W1", "offer-A")
    first = await repo.apply(candidate)
    check(
        "Cancellation, release and provisional offer",
        (await pair(settings, "V5"))["slot_state"] == "released"
        and first.offer_token == candidate.offer_token
        and (await repo.load_offer(ids["W1"])).expires_at == clock.offer_expires_at()
        and not await sql_rows(
            settings, "SELECT 1 FROM visits WHERE customer_id=%s", (ids["C11"],)
        ),
    )
    clock.advance(timedelta(seconds=899))
    await rejected(
        "V24-F5 pre-expiry",
        repo.apply(offer(s, release.freed_slot, "W2", "early")),
        c.SlotConflictError,
    )
    clock.advance(timedelta(seconds=1))
    other = VisitRepository.from_settings(settings, clock=clock)
    variants = [offer(s, release.freed_slot, w, "renew-" + w) for w in ("W2", "W3")]
    results = await asyncio.gather(
        repo.apply(variants[0]), other.apply(variants[1]), return_exceptions=True
    )
    winners = [v for v in results if isinstance(v, c.StoredResult)]
    check(
        "V24-F5 expiry at exactly 900s",
        len(winners) == 1
        and sum(isinstance(v, c.SlotConflictError) for v in results) == 1
        and (await repo.load_offer(ids["W1"])).status == "expired",
        str([type(v).__name__ for v in results]),
    )
    await rejected(
        "V24-F5 expired token", repo.apply(accept(s, first, "late")), c.OfferExpiredError
    )
    if len(winners) != 1:
        return
    live = winners[0]
    await rejected(
        "V24-F8 mismatched target",
        repo.apply(accept(s, live, "bad-target", target=ids["V8"])),
        c.InvalidTransitionError,
    )
    await rejected(
        "V24-F8 stale source",
        repo.apply(accept(s, live, "bad-version", version=1)),
        c.StaleVersionError,
    )
    await rejected(
        "Wrong token",
        repo.apply(accept(s, live.model_copy(update={"offer_token": uuid4()}), "bad-token")),
        c.OfferExpiredError,
    )
    await sql_rows(
        settings, "UPDATE technicians SET active=false WHERE technician_id=%s", (ids["T2"],)
    )
    await rejected(
        "V24-F7 inactive technician",
        repo.apply(accept(s, live, "inactive")),
        c.InvalidTransitionError,
    )
    check(
        "V24-F7 no mutation",
        (await repo.load_offer(live.waitlist_id)).status == "offered"
        and not await sql_rows(
            settings,
            "SELECT 1 FROM visits WHERE customer_id=(SELECT customer_id FROM waiting_list WHERE waitlist_id=%s)",
            (live.waitlist_id,),
        ),
    )
    await sql_rows(
        settings, "UPDATE technicians SET active=true WHERE technician_id=%s", (ids["T2"],)
    )
    promotes = [accept(s, live, k, operation="promote_first") for k in ("promote-a", "promote-b")]
    values = await asyncio.gather(
        repo.apply(promotes[0]), other.apply(promotes[1]), return_exceptions=True
    )
    check(
        "One accepted promotion",
        sum(isinstance(r, c.StoredResult) for r in values) == 1
        and sum(isinstance(r, c.OfferExpiredError) for r in values) == 1,
        str([type(r).__name__ for r in values]),
    )
    if not any(isinstance(r, c.StoredResult) for r in values):
        return
    i = next(i for i, r in enumerate(values) if isinstance(r, c.StoredResult))
    winner = values[i]
    result = await other.apply(promotes[i])
    check("Promotion replay", result.replayed and result.decision == winner.decision)
    rows = await sql_rows(
        settings,
        """
        SELECT v.visit_id, f.is_dispatchable, w.mock_customer_accepted, w.accepted_offer_token
        FROM waiting_list w JOIN visits v ON (w.promoted_visit_id,w.customer_id)=(v.visit_id,v.customer_id)
        JOIN final_schedule f ON (v.visit_id,v.customer_id,v.technician_id,v.service_date,v.slot_range,v.booking_status)
          = (f.visit_id,f.customer_id,f.technician_id,f.service_date,f.slot_range,f.booking_status)
        WHERE w.waitlist_id=%s AND w.offered_slot_range=v.slot_range AND w.offered_technician_id=v.technician_id
    """,
        (live.waitlist_id,),
    )
    check(
        "One linked dispatchable visit",
        len(rows) == 1
        and rows[0]["is_dispatchable"]
        and rows[0]["mock_customer_accepted"]
        and rows[0]["accepted_offer_token"] == live.offer_token
        and rows[0]["visit_id"] == winner.decision.visit_id,
    )
    a = await repo.audit_snapshot(s.identity.call_id)
    check(
        "Source call history",
        [d.action for d in a.decision_history]
        == ["CANCEL_VISIT", "OFFER_WAITLIST", "OFFER_WAITLIST", "PROMOTE_WAITLIST"],
    )
    await store.write(a)
    b = await store.collection.find_one({"correlation_id": str(s.identity.correlation_id)})
    check(
        "Source call persisted unchanged",
        b["audit_revision"] == a.audit_revision and len(b["decision_history"]) == 4,
    )
    s2, release2 = await cancel(repo, "V8")
    issue = await repo.apply(offer(s2, release2.freed_slot, "W4", "offer-second"))
    await rejected(
        "V24-F2 cross-operation key",
        repo.apply(accept(s2, issue, winner.idempotency_key, operation="promote_second")),
        c.IdempotencyConflictError,
    )
    await rejected(
        "V24-F2 same row changed operation",
        repo.apply(accept(s, live, winner.idempotency_key, operation="promote_second")),
        c.IdempotencyConflictError,
    )
    check(
        "V24-F2 rollback",
        (await repo.load_offer(ids["W4"])).status == "offered"
        and not await sql_rows(
            settings, "SELECT 1 FROM visits WHERE customer_id=%s", (ids["C14"],)
        ),
    )
    await sql_rows(
        settings,
        "UPDATE customers SET do_not_call=true,do_not_call_at=%s WHERE customer_id=%s",
        (clock.now_utc(), ids["C14"]),
    )
    await rejected(
        "Offer invalid after opt-out", repo.apply(accept(s2, issue, "dnc")), c.OfferExpiredError
    )
    check(
        "No allocation to opted-out customer",
        (await repo.load_offer(ids["W4"])).status == "expired"
        and not await sql_rows(
            settings, "SELECT 1 FROM visits WHERE customer_id=%s", (ids["C14"],)
        ),
    )


async def escalation(settings, repo, store):
    first = await start(repo, "V1")
    second = await start(repo, "V1", suffix="-other")
    await repo.apply(cmd(first, c.Action.RETAIN_UNCONFIRMED, "late-1"))
    old = await repo.audit_snapshot(first.identity.call_id)
    peer = await repo.audit_snapshot(second.identity.call_id)
    check(
        "V24-F4 overlapping calls",
        len(old.decision_history) == 1
        and not peer.decision_history
        and old.agent_decision_log.one_line_reason == "Mock decision late-1."
        and "late-1" not in peer.agent_decision_log.one_line_reason,
    )
    await store.write(old)
    await repo.apply(cmd(second, c.Action.CONFIRM_VISIT, "late-2", version=2))
    check(
        "V24-F4 stable first snapshot",
        old == await repo.audit_snapshot(first.identity.call_id)
        and len((await repo.audit_snapshot(second.identity.call_id)).decision_history) == 1,
    )
    v3, t3 = await prepare(repo, "V3")
    v6, t6 = await prepare(repo, "V6", hazard=True, opt_out=True)
    state = await pair(settings, "V6")
    consent = await sql_rows(
        settings,
        "SELECT do_not_call,do_not_call_at FROM customers WHERE customer_id=%s",
        (ids["C06"],),
    )
    check(
        "Critical hold and DNC commit",
        v6.do_not_call
        and consent[0]["do_not_call"]
        and consent[0]["do_not_call_at"]
        and state["booking_status"] == "escalated_human"
        and not state["is_dispatchable"]
        and (await repo.load_ticket(t6.ticket_id)).priority == c.Priority.CRITICAL,
    )
    await rejected(
        "DNC blocks human dispatch",
        repo.consume(
            t6.ticket_id,
            cmd(
                v6,
                c.Action.CONFIRM_VISIT,
                "dnc-confirm",
                source=c.ProposalSource.HUMAN,
                ticket_id=t6.ticket_id,
            ),
        ),
        c.InvalidTransitionError,
    )
    new = await start(repo, "V6", 2, "-suppressed")
    before = await repo.audit_snapshot(new.identity.call_id)
    await record(
        repo, new, "suppress", None, c.CallOutcome.SUPPRESSED_DNC, "No further calls requested."
    )
    after = await repo.audit_snapshot(new.identity.call_id)
    check(
        "V24-F6 DNC isolation",
        new.do_not_call
        and before.agent_decision_log.action == "SUPPRESSED_DNC"
        and after.agent_decision_log.one_line_reason == "No further calls requested."
        and not after.agent_decision_log.sent_to_human
        and not after.decision_history
        and after.human_escalation_context is None
        and after.correlation_id != v6.identity.correlation_id,
    )
    await store.write(after)
    paused = await repo.audit_snapshot(v3.identity.call_id)
    await store.write(paused)
    cases = await store.human_cases()
    check(
        "Open human case query",
        len(cases) == 1 and cases[0].escalation_id == t3.ticket_id and cases[0].status == "open",
    )
    plan = (
        await store.collection.find({"agent_decision_log.sent_to_human": True})
        .sort("created_at", -1)
        .explain()
    )
    winning = str(plan["queryPlanner"]["winningPlan"])
    check(
        "Indexed human query",
        "IXSCAN" in winning
        and "ix_human_cases_created" in winning
        and "'stage': 'SORT'" not in winning,
    )
    await rejected(
        "Bad resolution rolls back",
        repo.consume(
            t3.ticket_id,
            cmd(
                v3,
                c.Action.RESCHEDULE_VISIT,
                "blocked-move",
                ticket_id=t3.ticket_id,
                source=c.ProposalSource.HUMAN,
                slot=slot("T3", "09:00"),
            ),
        ),
        c.SlotConflictError,
    )
    check(
        "Ticket remains open",
        (await repo.load_ticket(t3.ticket_id)).status == c.EscalationStatus.OPEN,
    )
    other = VisitRepository.from_settings(settings, clock=clock)
    commands = [resolve(v3, key, operation="resolve_a") for key in ("resolution-X", "resolution-Y")]
    outcomes = await asyncio.gather(
        repo.consume(t3.ticket_id, commands[0]),
        other.consume(t3.ticket_id, commands[1]),
        return_exceptions=True,
    )
    check(
        "Single consumed ticket",
        sum(isinstance(r, c.StoredResult) for r in outcomes) == 1
        and sum(isinstance(r, c.ResolutionConsumedError) for r in outcomes) == 1,
        str([type(r).__name__ for r in outcomes]),
    )
    if not any(isinstance(r, c.StoredResult) for r in outcomes):
        return
    i = next(i for i, r in enumerate(outcomes) if isinstance(r, c.StoredResult))
    action = commands[i]
    check("Exact human replay", (await repo.consume(t3.ticket_id, action)).replayed)
    await rejected(
        "V24-F3 other ticket same key",
        repo.consume(t6.ticket_id, resolve(v6, action.idempotency_key, operation="resolve_b")),
        c.IdempotencyConflictError,
    )
    await rejected(
        "V24-F3 same ticket new operation",
        repo.consume(t3.ticket_id, resolve(v3, action.idempotency_key, operation="resolve_b")),
        c.IdempotencyConflictError,
    )
    check(
        "V24-F3 rollback",
        (await repo.load_ticket(t6.ticket_id)).status == c.EscalationStatus.OPEN
        and (await pair(settings, "V6"))["version"] == 2
        and (await pair(settings, "V3"))["version"] == 3,
    )
    resolved = await repo.audit_snapshot(v3.identity.call_id)
    await store.write(resolved)
    await store.write(paused)
    doc = await store.collection.find_one({"correlation_id": str(v3.identity.correlation_id)})
    check(
        "Resolved snapshot survives stale replay",
        doc["audit_revision"] == resolved.audit_revision
        and doc["human_escalation_context"]["status"] == "resolved"
        and doc["agent_decision_log"]["sent_to_human"]
        and len(doc["decision_history"]) == 2,
    )
    await rejected(
        "Conflicting equal revision",
        store.write(resolved.model_copy(update={"llm_invoked": True})),
        c.AuditRevisionConflictError,
    )


async def recovery(settings, repo, store):
    s, release = await cancel(repo, "V2")
    before = await pair(settings, "V2")
    audit = await repo.audit_snapshot(s.identity.call_id)
    spool = settings.recovery_file_path
    offline = AuditStore(
        "mongodb://127.0.0.1:27999",
        db_name=settings.mongo_db_name,
        recovery_file_path=spool,
        timeout_ms=600,
        stage_timeout_ms=350,
        python_timeout_seconds=1.0,
    )
    try:
        status = await offline.write(audit)
    finally:
        await offline.close()
    check(
        "Outage preserves PostgreSQL commit",
        status == c.AuditStatus.DEGRADED_LOCAL_RECOVERY
        and spool.stat().st_mode & 0o777 == 0o600
        and before == await pair(settings, "V2"),
    )
    clean = spool.read_bytes()
    raw = json.loads(clean)
    stamp = clock.now_utc().isoformat()
    bad = {
        "audit_revision": 1,
        "document": {
            "_id": "corr-" + str(uuid4()),
            "audit_revision": 1,
            "agent_decision_log": {"sent_to_human": True},
            "created_at": stamp,
            "updated_at": stamp,
        },
    }
    mismatch = json.loads(clean)
    mismatch["document"]["_id"] = "corr-" + str(uuid4())
    misdated = json.loads(clean)
    misdated["document"]["created_at"] = "2026-12-29T12:00:00"
    malformed = [json.dumps(x).encode() for x in (bad, mismatch, misdated)] + [
        b'\xff{"password":"MOCK_V24_MARKER"}'
    ]
    spool.write_bytes(b"\n".join(malformed) + b"\n" + clean)
    first = await store.replay()
    second = await store.replay()
    check(
        "V24-F1 mixed spool recovery",
        first.acknowledged == 1
        and first.retained == first.failed == 4
        and second.acknowledged == 0
        and second.failed == second.retained == 4
        and b"MOCK_V24_MARKER" not in spool.read_bytes()
        and not await store.human_cases(),
        f"first={first.model_dump()} second={second.model_dump()}",
    )
    doc = await store.collection.find_one({"correlation_id": str(s.identity.correlation_id)})
    check(
        "Recovered cross-store identity",
        doc is not None
        and doc["call_id"] == str(s.identity.call_id)
        and doc["visit_id"] == str(s.identity.visit_id)
        and doc["customer_id"] == str(s.identity.customer_id)
        and doc["agent_decision_log"]["one_line_reason"] == before["decision_reason"]
        and doc["audit_revision"] == audit.audit_revision
        and await store.collection.count_documents({}) == 1
        and before == await pair(settings, "V2"),
    )
    # Evaluate deliberately malformed inputs separately from valid service-generated envelopes.
    raw["audit_revision"] = float(raw["audit_revision"])
    spool.write_text(json.dumps(raw) + "\n")
    result = await store.replay()
    doc = await store.collection.find_one({"correlation_id": str(s.identity.correlation_id)})
    print(
        "OBS-2 float envelope",
        result.model_dump(),
        "stored type",
        type(doc["audit_revision"]).__name__,
    )
    spool.write_bytes(b'{"api_key":901234, broken\napi_key=MOCK_V24_VALUE\n')
    result = await store.replay()
    leaked = [x in spool.read_bytes() for x in (b"901234", b"MOCK_V24_VALUE")]
    print("OBS-4 malformed raw line", result.model_dump(), "synthetic markers retained", leaked)
    check("OBS-4 both malformed values redacted", not any(leaked))
    second_call = await start(repo, "V4")
    current = await repo.audit_snapshot(second_call.identity.call_id)
    valid = {
        "audit_revision": current.audit_revision,
        "document": {"_id": f"corr-{current.correlation_id}", **current.model_dump(mode="json")},
    }
    spool.write_text('{"a":' * 2000 + "1" + "}" * 2000 + "\n" + json.dumps(valid) + "\n")
    try:
        result = await store.replay()
        print("OBS-3 deep line", result.model_dump())
    except RecursionError:
        print(
            "OBS-3 RecursionError; valid following record present in Mongo",
            bool(await store.collection.find_one({"correlation_id": str(current.correlation_id)})),
        )

    found = await store.collection.count_documents({"correlation_id": str(current.correlation_id)})
    check("OBS-3 recovery continues past a deep record", found == 1)


async def source_guard(settings, repo, store):
    pending = await start(repo, "V5")
    await rejected(
        "V24-F8 pending source",
        repo.apply(offer(pending, slot("T2", "16:00"), "W1", "bad-source")),
        c.InvalidTransitionError,
    )
    await record(repo, pending, "key-A", "3", c.CallOutcome.RESCHEDULE_KEY_3)
    a = await repo.apply(
        cmd(
            pending,
            c.Action.RESCHEDULE_VISIT,
            "move-A",
            slot=slot("T2", "16:00"),
            appliance_problem="Washer leaks",
            address_landmark="Lake Gate",
        )
    )
    s = await repo.load(pending.identity.call_id)
    await rejected(
        "V24-F8 wrong freed slot",
        repo.apply(offer(s, slot("T3", "15:00"), "W1", "wrong-slot")),
        c.InvalidTransitionError,
    )
    await rejected(
        "V24-F8 stale offer source",
        repo.apply(offer(s, a.freed_slot, "W1", "stale", version=1)),
        c.StaleVersionError,
    )
    made = await repo.apply(offer(s, a.freed_slot, "W1", "valid-A"))
    promoted = await repo.apply(accept(s, made, "promote-A"))
    promoted_id = promoted.decision.visit_id
    customer_call = await repo.start(
        c.Attempt(visit_id=promoted_id, expected_version=1, request_key="promoted-call")
    )
    await record(repo, customer_call, "cancel-input", "2", c.CallOutcome.CANCELLED_KEY_2)
    cancelled = await repo.apply(
        cmd(customer_call, c.Action.CANCEL_VISIT, "cancel-promoted", source=c.ProposalSource.KEYPAD)
    )
    check(
        "Promoted cancellation released original",
        cancelled.freed_slot == a.freed_slot
        and cancelled.decision.booking_status == c.BookingStatus.CANCELLED,
    )
    await rejected(
        "V24-F8 spent source",
        repo.apply(offer(s, a.freed_slot, "W2", "spent")),
        c.InvalidTransitionError,
    )
    # Same technician and interval, different release, distinct keys and fresh calls.
    clock.advance(timedelta(minutes=1))
    back = await start(repo, "V5", 2, "-back")
    await record(repo, back, "key-B", "3", c.CallOutcome.RESCHEDULE_KEY_3)
    await repo.apply(cmd(back, c.Action.RESCHEDULE_VISIT, "move-B", slot=slot("T2", "09:00")))
    again = await start(repo, "V5", 3, "-again")
    clock.advance(timedelta(minutes=1))
    await record(repo, again, "key-C", "3", c.CallOutcome.RESCHEDULE_KEY_3)
    new = await repo.apply(
        cmd(again, c.Action.RESCHEDULE_VISIT, "move-C", slot=slot("T2", "16:00"))
    )
    s = await repo.load(again.identity.call_id)
    current = await pair(settings, "V5")
    candidates = await repo.queue(date, new.freed_slot)
    free = await repo.available(
        date, new.freed_slot.start, new.freed_slot.end, exclude_visit=ids["V5"]
    )
    print(
        "OBS-5 fresh release",
        f"version={current['version']} same_interval={new.freed_slot == a.freed_slot}",
        "T2 available",
        any(r.technician_id == ids["T2"] for r in free),
        "W2 eligible",
        bool(candidates and candidates[0].waitlist_id == ids["W2"]),
    )
    check(
        "Fresh source event and eligibility",
        current["version"] == 4
        and new.freed_slot == a.freed_slot
        and any(r.technician_id == ids["T2"] for r in free)
        and candidates[0].waitlist_id == ids["W2"],
    )
    history = await sql_rows(
        settings,
        """
        SELECT idempotency_key, response_payload->'decision'->>'version' AS version,
            response_payload->'freed_slot'->>'start' AS released
        FROM mutation_idempotency_records WHERE target_visit_id=%s AND operation_type='reschedule_visit'
        ORDER BY created_at
    """,
        (ids["V5"],),
    )
    print("OBS-5 durable releases", history)
    try:
        new_offer = await repo.apply(offer(s, new.freed_slot, "W2", "new-release"))
        print("OBS-5 replacement", new_offer.outcome_status)
    except c.InvalidTransitionError as exc:
        print("OBS-5 replacement blocked", type(exc).__name__, str(exc))
        check(
            "Second valid release accepts a fresh offer",
            False,
            (await repo.load_offer(ids["W2"])).status,
        )
    else:
        check("Second valid release accepts a fresh offer", new_offer.offer_token is not None)
    # An unrelated move with a partial overlap must never offer the former hour.
    partial = await repo.apply(
        cmd(s, c.Action.RESCHEDULE_VISIT, "partial", slot=slot("T2", "16:30"))
    )
    s = await repo.load(again.identity.call_id)
    check("Partial overlap produces no recovery", partial.freed_slot is None)
    await rejected(
        "V24-F8 partial overlap",
        repo.apply(offer(s, slot("T2", "16:00"), "W3", "partial-bad")),
        c.InvalidTransitionError,
    )


async def competing_promotion(settings, repo, store):
    s, release = await cancel(repo, "V2")
    issue = await repo.apply(offer(s, release.freed_slot, "W1", "offer-race"))
    other = VisitRepository.from_settings(settings, clock=clock)
    v = await start(repo, "V10")
    race = await asyncio.gather(
        repo.apply(accept(s, issue, "promotion-race")),
        other.apply(cmd(v, c.Action.RESCHEDULE_VISIT, "move-race", slot=release.freed_slot)),
        return_exceptions=True,
    )
    count = await sql_rows(
        settings,
        """
        SELECT COUNT(*) AS n FROM final_schedule
        WHERE technician_id=%s AND lower(slot_range)=%s AND slot_state IN ('reserved','dispatchable')
    """,
        (release.freed_slot.technician_id, release.freed_slot.start),
    )
    check(
        "Promotion vs move",
        sum(isinstance(r, c.StoredResult) for r in race) == 1
        and sum(isinstance(r, c.SlotConflictError) for r in race) == 1
        and count[0]["n"] == 1,
        str([type(x).__name__ for x in race]),
    )
    v5 = await start(repo, "V5")
    move = await repo.apply(
        cmd(v5, c.Action.RESCHEDULE_VISIT, "same-key", slot=slot("T2", "15:00"))
    )
    s = await repo.load(v5.identity.call_id)
    item = await repo.apply(offer(s, move.freed_slot, "W2", "same-key"))
    decline = cmd(
        s,
        c.Action.PROMOTE_WAITLIST,
        "decline",
        source=c.ProposalSource.QUEUE,
        waitlist_id=item.waitlist_id,
        offer_token=item.offer_token,
        accepted=False,
    )
    await repo.apply(decline)
    try:
        await repo.apply(offer(s, move.freed_slot, "W3", "next-key"))
        print("OBS-1 reused stage key: continuation succeeded")
    except c.InvalidTransitionError as exc:
        print("OBS-1 reused stage key:", type(exc).__name__, str(exc))


async def run_group(case, base):
    name = "test_vr_codex_" + uuid4().hex
    assert name not in (base.pg_schema, base.mongo_db_name)
    with TemporaryDirectory(prefix="v24r-") as tmp:
        settings = base.model_copy(
            update={
                "pg_schema": name,
                "mongo_db_name": name,
                "recovery_file_path": Path(tmp) / "recovery.jsonl",
            }
        )
        store = AuditStore.from_settings(settings)
        try:
            first = await run_init(settings, clock=clock)
            again = await run_init(settings, clock=clock)
            assert (
                first.seeded_visits == 10
                and first.seeded_waitlist == 4
                and first.mongo_indexes_ensured
            )
            assert not again.migration_applied and not again.seeded_visits
            assert await run_replay(settings) == {"acknowledged": 0, "retained": 0, "failed": 0}
            await case(settings, VisitRepository.from_settings(settings, clock=clock), store)
        finally:
            await store.close()
            async with await psycopg.AsyncConnection.connect(
                base.pg_dsn(), autocommit=True
            ) as conn:
                await conn.execute(
                    sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(name))
                )
            client = pymongo.AsyncMongoClient(base.mongo_dsn(), timeoutMS=3000)
            try:
                await client.drop_database(name)
            finally:
                await client.close()
            print("Isolated namespaces removed", case.__name__)


def fixture_contracts():
    cases = json.loads(Path("04-verification/evidence/codex-core-cases.json").read_text())
    assert cases["ivr_prompt"] == c.IVR_PROMPT_EXACT and cases["service_date"] == str(date)
    for v in seed["visits"]:
        assert cases["visits"][v["alias"]] == {
            "customer": v["customer_alias"],
            "technician": v["technician_alias"],
            "start": v["start_time_ist"],
            "end": v["end_time_ist"],
        }
    assert len(cases["visits"]) == len(seed["visits"]) == 10
    for group, prefix, total in (
        ("official", "TC", 8),
        ("reliability", "REL-", 11),
        ("adversarial", "ADV-", 4),
    ):
        assert [x["id"] for x in cases[group]] == [f"{prefix}{n:02d}" for n in range(1, total + 1)]
    assert len(cases["extra_calling"]) == 7
    counts = {"turns": 0, "extraction": 0, "valid_resolution": 0}

    def validate(node):
        if isinstance(node, list):
            for item in node:
                validate(item)
        if isinstance(node, dict):
            for key, value in node.items():
                if key == "turns":
                    for turn in value:
                        c.Turn.model_validate_json(
                            json.dumps(dict(call_id=str(uuid4()), turn_id=str(uuid4()), **turn))
                        )
                        counts[key] += 1
                elif key in ("extraction", "valid_resolution"):
                    model = c.DetailExtraction if key == "extraction" else c.Resolution
                    model.model_validate_json(json.dumps(value))
                    counts[key] += 1
                validate(value)

    validate(cases)
    assert counts["extraction"] == 3 and counts["valid_resolution"] == 1
    assert len(c.DetailExtraction.model_fields) == 12
    assert len(cases["transitions"]) == 18 and len(cases["selection"]) == 9
    for step in cases["transitions"]:
        if step["source"] in ("waiting", "offered"):
            assert step["target"] in {"offered", "accepted_promoted", "declined", "expired"}
            continue
        src, dest = c.BookingStatus(step["source"]), c.BookingStatus(step["target"])
        if step.get("reject") or step.get("version_delta") == 0:
            assert src == dest
        else:
            assert dest in c.ALLOWED_VISIT_TRANSITIONS[src]
        assert c.BOOKING_STATUS_TO_SLOT_STATE[dest][1] == step["dispatchable"]
    for row in cases["selection"]:
        assert row["choose"] is None or row["choose"] in ids
        assert all(alias in ids for alias in row.get("eligible", []))
    methods = "start load record_response available queue load_offer lookup apply prepare_escalation load_ticket consume schedule audit_snapshot"
    assert all(
        asyncio.iscoroutinefunction(getattr(VisitRepository, name)) for name in methods.split()
    )
    check("Core fixture shapes, seed, transitions and repository interface", True, counts)


async def revisions(settings, repo, store):
    s, release = await cancel(repo, "V2")
    observed = []

    async def observe(result):
        a = await repo.audit_snapshot(s.identity.call_id)
        await store.write(a)
        doc = await store.collection.find_one({"correlation_id": str(s.identity.correlation_id)})
        observed.append((result.audit_revision, a.audit_revision, doc["audit_revision"]))

    await observe(release)
    first = await repo.apply(offer(s, release.freed_slot, "W1", "revision-offer"))
    await observe(first)
    result = await repo.apply(accept(s, first, "revision-accept"))
    await observe(result)
    print("Cancellation, offer and promotion revisions (result, snapshot, Mongo)", observed)
    check("Monotonic committed snapshots", [x[1:] for x in observed] == [(3, 3), (4, 4), (5, 5)])
    check(
        "StoredResult agrees with the committed call audit revision",
        all(r == a for r, a, _ in observed),
    )


async def main():
    fixture_contracts()
    base = load_settings()
    for case in (
        constraints,
        waitlist,
        escalation,
        recovery,
        source_guard,
        competing_promotion,
        revisions,
    ):
        print("Run", case.__name__)
        try:
            await run_group(case, base)
        except Exception as exc:
            check("Incomplete " + case.__name__, False, type(exc).__name__ + " " + str(exc)[:120])
    print("Independent assertions", len(passed), "passed", len(blocked), "blocked")
    return int(bool(blocked))


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))

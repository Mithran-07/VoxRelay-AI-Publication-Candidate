"""CP2 MongoDB audit, index plan, monotonic revision, outage, and locked recovery tests (D23)."""

from __future__ import annotations

import asyncio
import json
import os
import pathlib
import stat
import subprocess
import sys
import time
import uuid
from datetime import UTC, date, datetime, timedelta

import pytest
from pydantic import SecretStr

from voxrelay.audit import AuditStore, redact_payload
from voxrelay.config import Settings
from voxrelay.contracts import (
    IVR_PROMPT_EXACT,
    Action,
    AgentDecisionLog,
    Attempt,
    AuditRevisionConflictError,
    AuditSnapshot,
    AuditStatus,
    CommandData,
    DecisionHistoryEntry,
    Flags,
    HumanEscalationContext,
    Proposal,
    ProposalSource,
    TranscriptEntry,
    compute_request_fingerprint,
)
from voxrelay.db import VisitRepository

V1_ID = uuid.UUID("33333333-0000-4000-8000-000000000001")
V6_ID = uuid.UUID("33333333-0000-4000-8000-000000000006")
C01_ID = uuid.UUID("22222222-0000-4000-8000-000000000001")
C06_ID = uuid.UUID("22222222-0000-4000-8000-000000000006")


def _make_snapshot(
    *,
    correlation_id: uuid.UUID,
    visit_id: uuid.UUID = V6_ID,
    customer_id: uuid.UUID = C06_ID,
    audit_revision: int = 1,
    sent_to_human: bool = True,
    escalation_id: uuid.UUID | None = None,
    escalation_status: str = "open",
    one_line_reason: str = "Urgent hazard recorded and future calls suppressed.",
    extra_text: str = "There is a burning smell. Do not call me again.",
    created_at: datetime | None = None,
    call_id: uuid.UUID | None = None,
    rag_evidence: list[dict[str, object]] | None = None,
) -> AuditSnapshot:
    now = created_at or datetime(2026, 12, 29, 12, 40, 15, tzinfo=UTC)
    cid = call_id or uuid.uuid4()
    esc_ctx = (
        HumanEscalationContext(
            escalation_id=escalation_id,
            thread_id=f"visit:{visit_id}:call:{cid}",
            reason_code="urgent_safety_hazard",
            priority="critical",
            status=escalation_status,
            resolution_action="RETAIN_UNCONFIRMED" if escalation_status == "resolved" else None,
            resolved_at=now + timedelta(minutes=5) if escalation_status == "resolved" else None,
        )
        if escalation_id is not None
        else None
    )
    return AuditSnapshot(
        audit_revision=audit_revision,
        correlation_id=correlation_id,
        call_id=cid,
        visit_id=visit_id,
        customer_id=customer_id,
        service_date=date(2026, 12, 30),
        transcript=[
            TranscriptEntry(
                turn_id="1",
                speaker="calling_agent",
                language="en",
                text=IVR_PROMPT_EXACT,
                instant=now,
            ),
            TranscriptEntry(
                turn_id="2",
                speaker="customer",
                language="en",
                keypad="1",
                text=extra_text,
                instant=now + timedelta(seconds=5),
            ),
        ],
        extracted_json=None,
        llm_invoked=False,
        extraction_source="trustguard_deterministic_fast_path",
        rag_evidence=rag_evidence if rag_evidence is not None else [],
        rag_abstained=False,
        trustguard_checks={"hazard": True, "opt_out": True},
        agent_decision_log=AgentDecisionLog(
            action="ESCALATE_HUMAN" if escalation_status == "open" else "RETAIN_UNCONFIRMED",
            sent_to_human=sent_to_human,
            one_line_reason=one_line_reason,
        ),
        decision_history=[
            DecisionHistoryEntry(
                event_id=str(audit_revision),
                action="ESCALATE_HUMAN",
                reason=one_line_reason,
                instant=now,
            )
        ],
        human_escalation_context=esc_ctx,
        created_at=now,
        updated_at=now + timedelta(seconds=audit_revision),
    )


async def test_audit_indexes_explain_plan_and_human_cases_query(
    isolated_mongo: tuple[Settings, str, pathlib.Path],
) -> None:
    """Verify exact index keys, IXSCAN without blocking sort, and paused-before-resolution query (H07, M04)."""
    settings, _db, _spool = isolated_mongo
    store = AuditStore.from_settings(settings)
    try:
        await store.ensure_indexes()
        idx_info = await store.collection.index_information()
        assert idx_info["uq_correlation_id"]["unique"] is True
        assert idx_info["uq_correlation_id"]["key"] == [("correlation_id", 1)]
        assert idx_info["ix_visit_created"]["key"] == [("visit_id", 1), ("created_at", -1)]
        assert idx_info["ix_human_cases_created"]["key"] == [
            ("agent_decision_log.sent_to_human", 1),
            ("created_at", -1),
        ]

        corr_human = uuid.uuid4()
        esc_id = uuid.uuid4()
        snap_paused = _make_snapshot(
            correlation_id=corr_human,
            audit_revision=1,
            sent_to_human=True,
            escalation_id=esc_id,
            escalation_status="open",
            created_at=datetime(2026, 12, 29, 12, 40, 0, tzinfo=UTC),
        )
        assert await store.write(snap_paused) == AuditStatus.ACKNOWLEDGED

        corr_normal = uuid.uuid4()
        snap_normal = _make_snapshot(
            correlation_id=corr_normal,
            visit_id=V1_ID,
            customer_id=C01_ID,
            audit_revision=1,
            sent_to_human=False,
            escalation_id=None,
            one_line_reason="Confirmed normally.",
            created_at=datetime(2026, 12, 29, 12, 45, 0, tzinfo=UTC),
        )
        assert await store.write(snap_normal) == AuditStatus.ACKNOWLEDGED

        cases = await store.human_cases()
        assert len(cases) == 1
        assert cases[0].correlation_id == corr_human
        assert cases[0].escalation_id == esc_id
        assert cases[0].status == "open"
        assert cases[0].priority == "critical"
        assert cases[0].reason == "Urgent hazard recorded and future calls suppressed."

        explain = await store.collection.find(
            {"agent_decision_log.sent_to_human": True}
        ).sort("created_at", -1).explain()
        winning_plan = str(explain["queryPlanner"]["winningPlan"])
        assert "IXSCAN" in winning_plan
        assert "ix_human_cases_created" in winning_plan
        assert "'stage': 'SORT'" not in winning_plan
    finally:
        await store.close()


async def test_audit_monotonic_revisions_preserve_sent_to_human_and_reject_divergent_equal_rev(
    isolated_mongo: tuple[Settings, str, pathlib.Path],
) -> None:
    """Verify newer revision preserves sent_to_human=true, stale rev cannot overwrite, and divergent equal rev fails (H07)."""
    settings, _db, _spool = isolated_mongo
    store = AuditStore.from_settings(settings)
    try:
        await store.ensure_indexes()
        corr = uuid.uuid4()
        esc_id = uuid.uuid4()
        call_id = uuid.uuid4()

        rev1 = _make_snapshot(
            correlation_id=corr,
            call_id=call_id,
            audit_revision=1,
            sent_to_human=True,
            escalation_id=esc_id,
            escalation_status="open",
            one_line_reason="Paused for urgent human review.",
        )
        assert await store.write(rev1) == AuditStatus.ACKNOWLEDGED
        assert await store.write(rev1) == AuditStatus.ACKNOWLEDGED

        rev1_divergent = rev1.model_copy(
            update={
                "agent_decision_log": AgentDecisionLog(
                    action="ESCALATE_HUMAN",
                    sent_to_human=True,
                    one_line_reason="Tampered different reason at same revision.",
                )
            }
        )
        with pytest.raises(AuditRevisionConflictError):
            await store.write(rev1_divergent)

        # Revision 2 omits human_escalation_context and passes sent_to_human=False; both historical values MUST persist
        rev2 = _make_snapshot(
            correlation_id=corr,
            call_id=call_id,
            audit_revision=2,
            sent_to_human=False,
            escalation_id=None,
            escalation_status="resolved",
            one_line_reason="Human retained visit unconfirmed after safety review.",
        )
        assert await store.write(rev2) == AuditStatus.ACKNOWLEDGED

        # Identical replay of rev2 after historical human_escalation_context preservation MUST succeed (not false conflict)
        assert await store.write(rev2) == AuditStatus.ACKNOWLEDGED

        # Stale replay of revision 1 MUST NOT overwrite revision 2 (ADV-03, H07)
        assert await store.write(rev1) == AuditStatus.ACKNOWLEDGED

        stored = await store.collection.find_one({"_id": f"corr-{corr}"})
        assert stored is not None
        assert stored["audit_revision"] == 2
        assert stored["agent_decision_log"]["sent_to_human"] is True
        assert stored["human_escalation_context"]["escalation_id"] == str(esc_id)

        cases = await store.human_cases()
        assert len(cases) == 1
        assert cases[0].escalation_id == esc_id
    finally:
        await store.close()


async def test_audit_dollar_prefixed_text_and_operator_like_payloads_stored_verbatim(
    isolated_mongo: tuple[Settings, str, pathlib.Path],
) -> None:
    """Customer text starting with '$' or '$$' must be stored verbatim via $literal, never evaluated as Mongo expressions."""
    settings, _db, _spool = isolated_mongo
    store = AuditStore.from_settings(settings)
    try:
        await store.ensure_indexes()
        for tricky_text in ("$500 repair?", "$customer_id", "$$ROOT", "$set anything"):
            corr = uuid.uuid4()
            snap = _make_snapshot(
                correlation_id=corr,
                audit_revision=1,
                sent_to_human=True,
                escalation_id=uuid.uuid4(),
                extra_text=tricky_text,
                rag_evidence=[{"doc_id": "P01", "excerpt": "$350 or $$NOW"}],
            )
            assert await store.write(snap) == AuditStatus.ACKNOWLEDGED
            stored = await store.collection.find_one({"_id": f"corr-{corr}"})
            assert stored is not None
            assert stored["transcript"][1]["text"] == tricky_text
            assert stored["rag_evidence"][0]["excerpt"] == "$350 or $$NOW"
    finally:
        await store.close()


async def test_audit_outage_bounded_timeout_redacted_spool_replay_and_fsync_failure(
    isolated_pg: tuple[Settings, str, object],
    isolated_mongo: tuple[Settings, str, pathlib.Path],
) -> None:
    """Verify PG commit survives Mongo outage, bounded timeout, 0o600 redacted spool, replay twice, malformed retention, and fsync failure (REL-09, M04)."""
    pg_settings, _schema, clock = isolated_pg
    mg_settings, _db, spool_path = isolated_mongo

    repo = VisitRepository.from_settings(pg_settings, clock=clock)  # type: ignore[arg-type]
    snap_start = await repo.start(Attempt(visit_id=V1_ID, expected_version=1, request_key="start:v1:outage"))
    prop = Proposal(
        action=Action.CONFIRM_VISIT,
        identity=snap_start.identity,
        expected_version=1,
        source=ProposalSource.CUSTOMER,
        reason="Confirmed while MongoDB unreachable.",
        slot=snap_start.slot,
        evidence=["confirmed_key_1"],
        flags=Flags(hazard=False, opt_out=False, source="local"),
    )
    pg_res = await repo.apply(
        CommandData(
            operation_type="confirm_visit",
            idempotency_key="confirm:v1:mongo-outage",
            request_fingerprint=compute_request_fingerprint("confirm_visit", V1_ID, {"v": 1}),
            target_visit_id=V1_ID,
            proposal=prop,
        )
    )
    assert pg_res.decision.dispatchable is True

    unreachable = mg_settings.model_copy(
        update={
            "mongodb_uri": SecretStr("mongodb://user:pass@127.0.0.1:27999/voxrelay?authSource=admin"),
            "mongo_timeout_ms": 800,
            "mongo_stage_timeout_ms": 600,
            "mongo_python_timeout_seconds": 1.2,
        }
    )
    offline_store = AuditStore.from_settings(unreachable)
    snap_with_secrets = _make_snapshot(
        correlation_id=snap_start.identity.correlation_id,
        visit_id=V1_ID,
        customer_id=C01_ID,
        audit_revision=1,
        sent_to_human=True,
        escalation_id=uuid.uuid4(),
        extra_text="Call me on +919876543210 or AIzaSyFakeKey12345678901234567890",
    )
    try:
        t0 = time.monotonic()
        status = await offline_store.write(snap_with_secrets)
        elapsed = time.monotonic() - t0
        assert status == AuditStatus.DEGRADED_LOCAL_RECOVERY
        assert elapsed < 3.0, f"Mongo outage exceeded bounded deadline: {elapsed:.2f}s"
    finally:
        await offline_store.close()

    mode = stat.S_IMODE(os.stat(spool_path).st_mode)
    assert mode == 0o600
    spool_text = spool_path.read_text(encoding="utf-8")
    assert "+919876543210" not in spool_text
    assert "AIzaSyFakeKey12345678901234567890" not in spool_text
    assert "[REDACTED_PHONE]" in spool_text
    assert "[REDACTED_GOOGLE_KEY]" in spool_text

    with spool_path.open("a", encoding="utf-8") as fh:
        fh.write("{not-valid-json\n")

    online_store = AuditStore.from_settings(mg_settings)
    try:
        await online_store.ensure_indexes()
        sum1 = await online_store.replay()
        assert sum1.acknowledged == 1
        assert sum1.retained == 1
        assert sum1.failed == 1

        sum2 = await online_store.replay()
        assert sum2.acknowledged == 0
        assert sum2.retained == 1
        assert sum2.failed == 1

        stored = await online_store.collection.find_one({"_id": f"corr-{snap_start.identity.correlation_id}"})
        assert stored is not None
        assert stored["audit_revision"] == 1
        assert "+919876543210" not in str(stored)
    finally:
        await online_store.close()

    def _boom_fsync(_fd: int) -> None:
        raise OSError("Simulated disk fsync failure")

    broken_disk_store = AuditStore.from_settings(unreachable, fsync_fn=_boom_fsync)
    try:
        status_fail = await broken_disk_store.write(
            _make_snapshot(correlation_id=uuid.uuid4(), audit_revision=1, escalation_id=uuid.uuid4())
        )
        assert status_fail == AuditStatus.AUDIT_UNAVAILABLE
    finally:
        await broken_disk_store.close()


async def test_audit_stale_spool_replay_cannot_overwrite_newer_resolved_document(
    isolated_mongo: tuple[Settings, str, pathlib.Path],
) -> None:
    """Replaying a delayed spooled rev=1 paused snapshot after live rev=2 resolution preserves rev=2 (H07, ADV-03)."""
    settings, _db, _spool = isolated_mongo
    unreachable = settings.model_copy(
        update={
            "mongodb_uri": SecretStr("mongodb://user:pass@127.0.0.1:27999/voxrelay?authSource=admin"),
            "mongo_timeout_ms": 600,
            "mongo_stage_timeout_ms": 500,
            "mongo_python_timeout_seconds": 1.0,
        }
    )
    corr = uuid.uuid4()
    esc_id = uuid.uuid4()

    rev1_paused = _make_snapshot(
        correlation_id=corr,
        audit_revision=1,
        sent_to_human=True,
        escalation_id=esc_id,
        escalation_status="open",
        one_line_reason="Paused for review before outage.",
    )
    rev2_resolved = _make_snapshot(
        correlation_id=corr,
        audit_revision=2,
        sent_to_human=True,
        escalation_id=esc_id,
        escalation_status="resolved",
        one_line_reason="Resolved by human reviewer.",
    )

    offline = AuditStore.from_settings(unreachable)
    try:
        assert await offline.write(rev1_paused) == AuditStatus.DEGRADED_LOCAL_RECOVERY
    finally:
        await offline.close()

    online = AuditStore.from_settings(settings)
    try:
        await online.ensure_indexes()
        assert await online.write(rev2_resolved) == AuditStatus.ACKNOWLEDGED

        replay_summary = await online.replay()
        assert replay_summary.acknowledged == 1
        assert replay_summary.retained == 0
        assert replay_summary.failed == 0

        stored = await online.collection.find_one({"_id": f"corr-{corr}"})
        assert stored is not None
        assert stored["audit_revision"] == 2
        assert stored["human_escalation_context"]["status"] == "resolved"
        assert stored["agent_decision_log"]["sent_to_human"] is True
    finally:
        await online.close()


async def test_audit_concurrent_in_process_and_multiprocess_spool_contention(
    isolated_mongo: tuple[Settings, str, pathlib.Path],
) -> None:
    """Verify zero deadlock on concurrent in-process replay+spool AND zero lost records across 2 OS processes (M04)."""
    settings, db_name, spool_path = isolated_mongo
    unreachable = settings.model_copy(
        update={
            "mongodb_uri": SecretStr("mongodb://user:pass@127.0.0.1:27999/voxrelay?authSource=admin"),
            "mongo_timeout_ms": 400,
            "mongo_stage_timeout_ms": 300,
            "mongo_python_timeout_seconds": 0.8,
        }
    )

    # 1. In-process concurrent replay() + replay() + offline.write() must never deadlock the event loop
    corr_a, corr_b = uuid.uuid4(), uuid.uuid4()
    offline = AuditStore.from_settings(unreachable)
    online = AuditStore.from_settings(settings)
    try:
        await online.ensure_indexes()
        assert await offline.write(_make_snapshot(correlation_id=corr_a, escalation_id=uuid.uuid4())) == AuditStatus.DEGRADED_LOCAL_RECOVERY

        orig_upsert = online._upsert_monotonic_document

        async def _slow_upsert(doc: dict[str, object]) -> None:
            await asyncio.sleep(0.05)
            await orig_upsert(doc)

        online._upsert_monotonic_document = _slow_upsert  # type: ignore[method-assign]
        res_r1, res_r2, res_w = await asyncio.wait_for(
            asyncio.gather(
                online.replay(),
                online.replay(),
                offline.write(_make_snapshot(correlation_id=corr_b, escalation_id=uuid.uuid4())),
            ),
            timeout=5.0,
        )
        assert res_w == AuditStatus.DEGRADED_LOCAL_RECOVERY
        # Drain anything written after the first replay
        final_replay = await online.replay()
        assert (res_r1.acknowledged + res_r2.acknowledged + final_replay.acknowledged) == 2
        assert await online.collection.count_documents({}) == 2
    finally:
        await offline.close()
        await online.close()

    # 2. Real two-OS-process contention on the SAME recovery spool file (M04 cross-process flock)
    child_corrs = [str(uuid.uuid4()) for _ in range(3)]
    child_code = f"""
import asyncio, pathlib, uuid
from datetime import UTC, date, datetime
from pydantic import SecretStr
from voxrelay.audit import AuditStore, redact_payload
from voxrelay.config import load_settings
from voxrelay.contracts import AgentDecisionLog, AuditSnapshot

async def run():
    base = load_settings()
    unreachable = base.model_copy(update={{
        "mongo_db_name": {db_name!r},
        "recovery_file_path": pathlib.Path({str(spool_path)!r}),
        "mongodb_uri": SecretStr("mongodb://user:pass@127.0.0.1:27999/voxrelay?authSource=admin"),
        "mongo_timeout_ms": 300,
        "mongo_stage_timeout_ms": 250,
        "mongo_python_timeout_seconds": 0.6,
    }})
    store = AuditStore.from_settings(unreachable)
    now = datetime(2026, 12, 29, 12, 50, tzinfo=UTC)
    try:
        for cid in {child_corrs!r}:
            snap = AuditSnapshot(
                audit_revision=1, correlation_id=uuid.UUID(cid), call_id=uuid.uuid4(),
                visit_id=uuid.uuid4(), customer_id=uuid.uuid4(), service_date=date(2026, 12, 30),
                transcript=[],
                agent_decision_log=AgentDecisionLog(action="CONFIRM_VISIT", sent_to_human=False, one_line_reason="Child proc."),
                created_at=now, updated_at=now,
            )
            await store.write(snap)
    finally:
        await store.close()

asyncio.run(run())
"""
    proc = subprocess.Popen([sys.executable, "-c", child_code])
    parent_online = AuditStore.from_settings(settings)
    try:
        # Concurrently run replay in parent process while child process is appending to the same spool
        for _ in range(5):
            await parent_online.replay()
            await asyncio.sleep(0.05)
        rc = proc.wait(timeout=15)
        assert rc == 0
        # Final drain after child completes -> all 3 child docs + 2 earlier docs = 5 total, zero lost!
        await parent_online.replay()
        assert await parent_online.collection.count_documents({}) == 5
        for cid in child_corrs:
            assert await parent_online.collection.find_one({"_id": f"corr-{cid}"}) is not None
    finally:
        await parent_online.close()


async def test_audit_malformed_spool_resilience_rev1_divergence_and_offer_token_redaction(
    isolated_mongo: tuple[Settings, str, pathlib.Path],
) -> None:
    """Verify 3.0s default asyncio deadline, partial-malformed spool retention, rev=1 divergence rejection, and offer_token preservation."""
    settings, _db, spool_path = isolated_mongo
    assert settings.mongo_timeout_ms == 3000
    assert settings.mongo_python_timeout_seconds == 3.0

    # 1. Non-secret offer_token preserved while actual secret tokens/keys/URIs are redacted
    red = redact_payload(
        {
            "offer_token": "11111111-0000-4000-8000-000000000001",
            "accepted_offer_token": "11111111-0000-4000-8000-000000000001",
            "access_token": "super-secret-value",
            "api_key": "AIzaSyFakeKey12345678901234567890",
            "nested": {"note": "postgresql://u:p@127.0.0.1:5439/db"},
        }
    )
    assert red["offer_token"] == "11111111-0000-4000-8000-000000000001"
    assert red["accepted_offer_token"] == "11111111-0000-4000-8000-000000000001"
    assert red["access_token"] == "[REDACTED]"
    assert red["api_key"] == "[REDACTED]"
    assert "[REDACTED_DB_URI]" in red["nested"]["note"]

    store = AuditStore.from_settings(settings)
    try:
        await store.ensure_indexes()

        # 2. Divergent equal-revision write at rev=1 tampering sent_to_human/human_escalation_context MUST fail
        corr = uuid.uuid4()
        esc = uuid.uuid4()
        call = uuid.uuid4()
        rev1 = _make_snapshot(
            correlation_id=corr,
            call_id=call,
            audit_revision=1,
            sent_to_human=True,
            escalation_id=esc,
            escalation_status="open",
        )
        assert await store.write(rev1) == AuditStatus.ACKNOWLEDGED
        rev1_tampered = rev1.model_copy(
            update={
                "agent_decision_log": AgentDecisionLog(
                    action=rev1.agent_decision_log.action,
                    sent_to_human=False,
                    one_line_reason=rev1.agent_decision_log.one_line_reason,
                ),
                "human_escalation_context": None,
            }
        )
        with pytest.raises(AuditRevisionConflictError):
            await store.write(rev1_tampered)

        # 3. Partially malformed JSON spool entry (valid dates, missing _id/audit_revision) is retained without crashing valid replay
        now = datetime(2026, 12, 29, 12, 55, tzinfo=UTC)
        good_corr = uuid.uuid4()
        good_snap = _make_snapshot(
            correlation_id=good_corr,
            audit_revision=1,
            sent_to_human=False,
            escalation_id=None,
            one_line_reason="Valid spooled audit.",
            created_at=now,
        )
        spool_path.write_text(
            json.dumps({"document": {"created_at": now.isoformat(), "updated_at": now.isoformat()}})
            + "\n"
            + json.dumps(
                {
                    "audit_revision": 1,
                    "document": {**good_snap.model_dump(mode="json"), "_id": f"corr-{good_corr}"},
                }
            )
            + "\n",
            encoding="utf-8",
        )
        summary = await store.replay()
        assert summary.acknowledged == 1
        assert summary.failed == 1
        assert summary.retained == 1
        assert await store.collection.find_one({"_id": f"corr-{good_corr}"}) is not None
    finally:
        await store.close()


async def test_v24_f1_corrupted_spool_schema_rejected_retained_and_human_cases_safe(
    isolated_mongo: tuple[Settings, str, pathlib.Path],
) -> None:
    """V24-F1: Partially corrupted spool records must never enter MongoDB or crash human_cases(), while valid records replay."""
    settings, _db, spool_path = isolated_mongo
    store = AuditStore.from_settings(settings)
    now = datetime(2026, 12, 29, 13, 0, 0, tzinfo=UTC)

    valid_human_corr = uuid.uuid4()
    valid_esc_id = uuid.uuid4()
    valid_human_snap = _make_snapshot(
        correlation_id=valid_human_corr,
        audit_revision=1,
        sent_to_human=True,
        escalation_id=valid_esc_id,
        escalation_status="open",
        one_line_reason="Valid human escalation recovered cleanly.",
        created_at=now,
    )

    valid_normal_corr = uuid.uuid4()
    valid_normal_snap = _make_snapshot(
        correlation_id=valid_normal_corr,
        visit_id=V1_ID,
        customer_id=C01_ID,
        audit_revision=1,
        sent_to_human=False,
        escalation_id=None,
        one_line_reason="Valid non-human record recovered cleanly.",
        created_at=now + timedelta(seconds=1),
    )

    # 1. Exact V24-F1 counterexample: missing correlation_id, visit_id, and one_line_reason
    corrupt_missing_core = {
        "audit_revision": 1,
        "document": {
            "_id": f"corr-{uuid.uuid4()}",
            "audit_revision": 1,
            "agent_decision_log": {"sent_to_human": True},
            "created_at": now.isoformat(),
            "updated_at": now.isoformat(),
        },
    }
    # 2. Mismatched _id vs correlation_id
    corrupt_id_mismatch_doc = {
        **valid_normal_snap.model_dump(mode="json"),
        "_id": f"corr-{uuid.uuid4()}",
    }
    corrupt_id_mismatch = {"audit_revision": 1, "document": corrupt_id_mismatch_doc}
    # 3. Multiline one_line_reason + secret marker in corrupt entry
    corrupt_multiline_doc = {
        **valid_human_snap.model_dump(mode="json"),
        "_id": f"corr-{uuid.uuid4()}",
        "correlation_id": str(uuid.uuid4()),
    }
    corrupt_multiline_doc["_id"] = f"corr-{corrupt_multiline_doc['correlation_id']}"
    corrupt_multiline_doc["agent_decision_log"] = {
        "action": "ESCALATE_HUMAN",
        "sent_to_human": True,
        "one_line_reason": "Line1\nLine2 with +919876543210 and AIzaSyFakeKey12345678901234567890",
    }
    corrupt_multiline = {"audit_revision": 1, "document": corrupt_multiline_doc}
    # 4. Naive timestamp without timezone offset
    corrupt_naive_corr = uuid.uuid4()
    corrupt_naive_doc = {
        **valid_normal_snap.model_dump(mode="json"),
        "_id": f"corr-{corrupt_naive_corr}",
        "correlation_id": str(corrupt_naive_corr),
        "created_at": "2026-12-29T13:00:00",
    }
    corrupt_naive = {"audit_revision": 1, "document": corrupt_naive_doc}
    # 5. Envelope audit_revision disagrees with document audit_revision
    corrupt_env_corr = uuid.uuid4()
    corrupt_env_doc = {
        **valid_normal_snap.model_dump(mode="json"),
        "_id": f"corr-{corrupt_env_corr}",
        "correlation_id": str(corrupt_env_corr),
    }
    corrupt_env_rev = {"audit_revision": 99, "document": corrupt_env_doc}

    lines = [
        json.dumps(corrupt_missing_core),
        json.dumps(
            {
                "audit_revision": 1,
                "document": {**valid_human_snap.model_dump(mode="json"), "_id": f"corr-{valid_human_corr}"},
            }
        ),
        json.dumps(corrupt_id_mismatch),
        json.dumps(corrupt_multiline),
        json.dumps(corrupt_naive),
        json.dumps(corrupt_env_rev),
        json.dumps(
            {
                "audit_revision": 1,
                "document": {**valid_normal_snap.model_dump(mode="json"), "_id": f"corr-{valid_normal_corr}"},
            }
        ),
    ]
    spool_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    os.chmod(spool_path, 0o600)

    try:
        await store.ensure_indexes()
        sum1 = await store.replay()
        assert sum1.acknowledged == 2
        assert sum1.failed == 5
        assert sum1.retained == 5

        # Idempotent second replay keeps all 5 malformed records retained and inserts 0 more
        sum2 = await store.replay()
        assert sum2.acknowledged == 0
        assert sum2.failed == 5
        assert sum2.retained == 5

        # Exactly 2 valid documents entered MongoDB; none of the 5 corrupt records entered
        assert await store.collection.count_documents({}) == 2
        assert await store.collection.find_one({"_id": f"corr-{valid_human_corr}"}) is not None
        assert await store.collection.find_one({"_id": f"corr-{valid_normal_corr}"}) is not None

        # human_cases() MUST NOT crash and MUST return the single valid human case
        cases = await store.human_cases()
        assert len(cases) == 1
        assert cases[0].correlation_id == valid_human_corr
        assert cases[0].escalation_id == valid_esc_id
        assert cases[0].reason == "Valid human escalation recovered cleanly."

        # Retained malformed evidence is preserved in 0o600 spool with secrets redacted
        assert stat.S_IMODE(os.stat(spool_path).st_mode) == 0o600
        retained_text = spool_path.read_text(encoding="utf-8")
        assert len([ln for ln in retained_text.splitlines() if ln.strip()]) == 5
        assert "+919876543210" not in retained_text
        assert "AIzaSyFakeKey12345678901234567890" not in retained_text
        assert "[REDACTED_PHONE]" in retained_text
        assert "[REDACTED_GOOGLE_KEY]" in retained_text

        # Additional V24-F1 hardening: invalid UTF-8 bytes, sensitive JSON keys, U+2028 valid JSON,
        # and redaction on Mongo upsert conflict failure
        valid_u2028_corr = uuid.uuid4()
        valid_u2028_snap = _make_snapshot(
            correlation_id=valid_u2028_corr,
            visit_id=V1_ID,
            customer_id=C01_ID,
            audit_revision=1,
            sent_to_human=False,
            escalation_id=None,
            one_line_reason="Valid\u2028reason with U+2028 preserved.",
            created_at=now + timedelta(seconds=2),
        )
        divergent_normal_snap = _make_snapshot(
            correlation_id=valid_normal_corr,
            visit_id=V1_ID,
            customer_id=C01_ID,
            audit_revision=1,
            sent_to_human=False,
            escalation_id=None,
            one_line_reason="Divergent rev=1 with +919876543210",
            created_at=now + timedelta(seconds=3),
        )
        extra_bytes = (
            b'\xff\xfe{"api_key":"RAW_BIN_API_SECRET"}\n'
            + json.dumps(
                {
                    "audit_revision": 1,
                    "api_key": "PLAIN_API_SECRET_KEY",
                    "password": "PLAIN_DB_PASSWORD",
                    "document": {"_id": "bad"},
                }
            ).encode("utf-8")
            + b"\n"
            + json.dumps(
                {
                    "audit_revision": 1,
                    "document": {**valid_u2028_snap.model_dump(mode="json"), "_id": f"corr-{valid_u2028_corr}"},
                },
                ensure_ascii=False,
            ).encode("utf-8")
            + b"\n"
            + json.dumps(
                {
                    "audit_revision": 1,
                    "api_key": "MONGO_CONFLICT_API_SECRET",
                    "document": {**divergent_normal_snap.model_dump(mode="json"), "_id": f"corr-{valid_normal_corr}"},
                }
            ).encode("utf-8")
            + b"\n"
        )
        spool_path.write_bytes(extra_bytes)
        os.chmod(spool_path, 0o600)

        sum3 = await store.replay()
        assert sum3.acknowledged == 1
        assert sum3.failed == 3
        assert sum3.retained == 3
        assert await store.collection.find_one({"_id": f"corr-{valid_u2028_corr}"}) is not None

        retained_extra = spool_path.read_text(encoding="utf-8")
        for leaked in (
            "RAW_BIN_API_SECRET",
            "PLAIN_API_SECRET_KEY",
            "PLAIN_DB_PASSWORD",
            "MONGO_CONFLICT_API_SECRET",
            "+919876543210",
        ):
            assert leaked not in retained_extra
        assert len(await store.human_cases()) == 1
    finally:
        await store.close()


async def test_v24_r2_obs3_deep_and_oversized_malformed_spool_isolation_and_bounded_recovery(
    isolated_mongo: tuple[Settings, str, pathlib.Path],
) -> None:
    """V24-R2 / OBS-3: Deeply nested and oversized malformed spool records stay isolated, bounded, and never block later valid recovery."""
    from voxrelay.audit import _MAX_SPOOL_LINE_BYTES

    settings, _db, spool_path = isolated_mongo
    store = AuditStore.from_settings(settings)
    now = datetime(2026, 12, 30, 5, 0, 0, tzinfo=UTC)

    valid_corr = uuid.uuid4()
    valid_snap = _make_snapshot(
        correlation_id=valid_corr,
        visit_id=V1_ID,
        customer_id=C01_ID,
        audit_revision=1,
        sent_to_human=False,
        escalation_id=None,
        one_line_reason="Valid call following pathological spool records.",
        created_at=now,
    )
    valid_line = json.dumps(
        {
            "audit_revision": 1,
            "document": {**valid_snap.model_dump(mode="json"), "_id": f"corr-{valid_corr}"},
        }
    ).encode("utf-8")

    deep_object = (b'{"a":' * 2000) + b"1" + (b"}" * 2000)
    deep_array = (b"[" * 2000) + b"1" + (b"]" * 2000)
    over_depth_valid_json = (b'{"a":' * 100) + b'"DEEP_SECRET_MARKER"' + (b"}" * 100)
    oversized_line = (
        b'{"api_key":"OVERSIZED_SECRET_MARKER","pad":"'
        + (b"X" * (_MAX_SPOOL_LINE_BYTES + 4096))
        + b'"}'
    )
    huge_int_line = b'{"huge":' + (b"9" * 5000) + b"}"

    spool_path.write_bytes(
        b"\n".join(
            [
                deep_object,
                deep_array,
                over_depth_valid_json,
                oversized_line,
                huge_int_line,
                valid_line,
            ]
        )
        + b"\n"
    )
    os.chmod(spool_path, 0o600)

    try:
        await store.ensure_indexes()

        # First replay MUST isolate all 5 pathological lines and recover the following valid record
        sum1 = await store.replay()
        assert sum1.acknowledged == 1
        assert sum1.retained == 5
        assert sum1.failed == 5

        stored = await store.collection.find_one({"_id": f"corr-{valid_corr}"})
        assert stored is not None
        assert stored["audit_revision"] == 1
        assert await store.collection.count_documents({}) == 1

        # Second replay MUST be idempotent: 0 acknowledged, 5 retained, 5 failed
        sum2 = await store.replay()
        assert sum2.acknowledged == 0
        assert sum2.retained == 5
        assert sum2.failed == 5
        assert await store.collection.count_documents({}) == 1

        # Retained diagnostics are strictly bounded, valid JSON, 0o600, and leak zero markers
        assert stat.S_IMODE(os.stat(spool_path).st_mode) == 0o600
        retained_bytes = spool_path.read_bytes()
        for forbidden in (b"DEEP_SECRET_MARKER", b"OVERSIZED_SECRET_MARKER", b"XXXXX", b"9999999999"):
            assert forbidden not in retained_bytes
        retained_lines = [ln for ln in retained_bytes.decode("utf-8").splitlines() if ln.strip()]
        assert len(retained_lines) == 5
        for ln in retained_lines:
            assert len(ln) < 256
            parsed = json.loads(ln)
            assert parsed["diagnostic_type"] == "malformed_spool_record"
            assert parsed["redacted"] is True

        # Direct iterative redact_payload() on 2,000-level nesting must not raise RecursionError
        nested: dict[str, object] = {"api_key": "VERY_DEEP_SECRET"}
        for _ in range(2000):
            nested = {"layer": nested}
        redacted_deep = redact_payload(nested)
        cur_node: object = redacted_deep
        for _ in range(2000):
            assert isinstance(cur_node, dict)
            cur_node = cur_node["layer"]
        assert isinstance(cur_node, dict) and cur_node["api_key"] == "[REDACTED]"

        # Writer/replay symmetry for valid multi-turn Hindi transcript (compact UTF-8, survives transient outage, recovers cleanly)
        hindi_base = "कृपया बताएं कि उपकरण की जाँच के लिए क्या तैयारी करनी है। "
        hindi_turn = (hindi_base * 40)[:1950].strip()
        long_corr = uuid.uuid4()
        long_turns = [
            TranscriptEntry(
                turn_id=str(uuid.uuid4()),
                instant=now + timedelta(seconds=i + 1),
                speaker="customer",
                language="hi",
                text=hindi_turn,
            )
            for i in range(30)
        ]
        long_hindi_snap = _make_snapshot(
            correlation_id=long_corr,
            visit_id=V1_ID,
            customer_id=C01_ID,
            audit_revision=31,
            sent_to_human=False,
            escalation_id=None,
            one_line_reason="Long Hindi transcript recovery check.",
            created_at=now,
        ).model_copy(update={"transcript": long_turns, "updated_at": long_turns[-1].instant})
        unreachable = settings.model_copy(
            update={
                "mongodb_uri": SecretStr("mongodb://user:pass@127.0.0.1:27999/voxrelay?authSource=admin"),
                "mongo_timeout_ms": 500,
                "mongo_stage_timeout_ms": 300,
                "mongo_python_timeout_seconds": 0.9,
            }
        )
        spool_path.write_bytes(b"")
        offline = AuditStore.from_settings(unreachable)
        try:
            assert await offline.write(long_hindi_snap) == AuditStatus.DEGRADED_LOCAL_RECOVERY
            written_line = spool_path.read_bytes().strip()
            assert len(written_line) < 200_000  # Compact UTF-8 (no ASCII-escape doubling)

            # Transient outage replay must preserve compact UTF-8 size without inflating past ceiling
            off_replay = await offline.replay()
            assert off_replay.acknowledged == 0 and off_replay.retained == 1 and off_replay.failed == 1
            assert len(spool_path.read_bytes().strip()) < 200_000

            # Valid snapshot exceeding _MAX_SPOOL_LINE_BYTES must return AUDIT_UNAVAILABLE (never falsely acknowledge)
            huge_turns = [
                TranscriptEntry(
                    turn_id=str(uuid.uuid4()),
                    instant=now + timedelta(seconds=i + 1),
                    speaker="customer",
                    language="en",
                    text="A" * 1950,
                )
                for i in range(2300)
            ]
            over_ceiling_snap = _make_snapshot(
                correlation_id=uuid.uuid4(),
                visit_id=V1_ID,
                customer_id=C01_ID,
                audit_revision=1,
                sent_to_human=False,
                escalation_id=None,
                one_line_reason="Over-ceiling snapshot check.",
                created_at=now,
            ).model_copy(update={"transcript": huge_turns, "updated_at": huge_turns[-1].instant})
            assert await offline.write(over_ceiling_snap) == AuditStatus.AUDIT_UNAVAILABLE
        finally:
            await offline.close()

        # Live replay recovers the acknowledged 30-turn Hindi snapshot cleanly
        rec_hindi = await store.replay()
        assert rec_hindi.acknowledged == 1 and rec_hindi.retained == 0 and rec_hindi.failed == 0
        stored_hindi = await store.collection.find_one({"_id": f"corr-{long_corr}"})
        assert stored_hindi is not None and len(stored_hindi["transcript"]) == 30
    finally:
        await store.close()


async def test_v24_r2_obs4_malformed_privacy_numeric_assignment_invalid_bytes_and_float_envelope(
    isolated_mongo: tuple[Settings, str, pathlib.Path],
) -> None:
    """V24-R2 / OBS-4 (+ OBS-2): Malformed numeric, assignment, invalid-byte, quoted, and float-envelope records retain zero secrets across two replays while preserving valid recovery."""
    from voxrelay.audit import redact_text

    settings, _db, spool_path = isolated_mongo
    now = datetime(2026, 12, 30, 5, 5, 0, tzinfo=UTC)

    # First write one real valid record during a simulated MongoDB outage so we verify valid recoverable retention too
    valid_corr = uuid.uuid4()
    valid_snap = _make_snapshot(
        correlation_id=valid_corr,
        visit_id=V1_ID,
        customer_id=C01_ID,
        audit_revision=1,
        sent_to_human=False,
        escalation_id=None,
        one_line_reason="Valid recoverable snapshot preserved across outage.",
        created_at=now,
    )
    unreachable = settings.model_copy(
        update={
            "mongodb_uri": SecretStr("mongodb://user:pass@127.0.0.1:27999/voxrelay?authSource=admin"),
            "mongo_timeout_ms": 500,
            "mongo_stage_timeout_ms": 350,
            "mongo_python_timeout_seconds": 0.9,
        }
    )
    offline = AuditStore.from_settings(unreachable)
    try:
        assert await offline.write(valid_snap) == AuditStatus.DEGRADED_LOCAL_RECOVERY
    finally:
        await offline.close()

    valid_spooled_bytes = spool_path.read_bytes().strip()
    valid_envelope = json.loads(valid_spooled_bytes)

    # Build OBS-2 float & boolean envelope probes (different correlation_ids so they don't touch valid_corr)
    float_corr = uuid.uuid4()
    float_snap = _make_snapshot(
        correlation_id=float_corr,
        visit_id=V1_ID,
        customer_id=C01_ID,
        audit_revision=1,
        sent_to_human=False,
        escalation_id=None,
        one_line_reason="Float envelope test.",
        created_at=now + timedelta(seconds=1),
    )
    float_env = {
        "audit_revision": 1.0,
        "document": {**float_snap.model_dump(mode="json"), "_id": f"corr-{float_corr}"},
    }
    bool_env = {
        "audit_revision": True,
        "document": {**float_snap.model_dump(mode="json"), "_id": f"corr-{float_corr}"},
    }

    malformed_lines = [
        b'{"api_key":901234, broken',
        b"api_key=MOCK_V24_VALUE",
        b'\xff{"password":"MOCK_V24_MARKER"}',
        json.dumps(
            {
                "audit_revision": 1,
                "api_key": 778899,
                "secret": "QUOTED_SECRET_V24",
                "note": (
                    "password=UNQUOTED_PASS_V24 and api_key: COLON_SECRET_V24 "
                    "and access_token: SECRET_COLON_TOK_99 "
                    "and Authorization: Basic dXNlcjpwYXNz "
                    "and 'api_key': 00789 and {\"api_key\": UNQUOTED_JSON_SECRET}"
                ),
                "postgresql://admin:SUPERPASS@db:5432/app": "x",
                "document": {"_id": "bad"},
            }
        ).encode("utf-8"),
        json.dumps(
            {
                "diagnostic_type": "malformed_spool_record",
                "error_code": "SMUGGLED_SECRET_CODE",
                "line_bytes": 12345678901234567890,
                "redacted": True,
            }
        ).encode("utf-8"),
        json.dumps(float_env).encode("utf-8"),
        json.dumps(bool_env).encode("utf-8"),
    ]
    spool_path.write_bytes(b"\n".join(malformed_lines + [valid_spooled_bytes]) + b"\n")
    os.chmod(spool_path, 0o600)

    forbidden_markers = (
        b"901234",
        b"MOCK_V24_VALUE",
        b"MOCK_V24_MARKER",
        b"778899",
        b"QUOTED_SECRET_V24",
        b"UNQUOTED_PASS_V24",
        b"COLON_SECRET_V24",
        b"SECRET_COLON_TOK_99",
        b"dXNlcjpwYXNz",
        b"0789",
        b"UNQUOTED_JSON_SECRET",
        b"SUPERPASS",
        b"SMUGGLED_SECRET_CODE",
        b"12345678901234567890",
    )

    # Verify benign non-secret tokens & customer phrases stay intact in redact_text()
    benign = (
        "Basic checkup for offer_token: 11111111-0000-4000-8000-000000000001 "
        "and accepted_offer_token=11111111-0000-4000-8000-000000000001"
    )
    assert redact_text(benign) == benign

    # Replay while offline: valid recoverable payload stays preserved, malformed records are immediately redacted
    offline_replay_store = AuditStore.from_settings(unreachable)
    try:
        off_sum = await offline_replay_store.replay()
        assert off_sum.acknowledged == 0
        assert off_sum.failed == 8
        assert off_sum.retained == 8
        spool_after_offline = spool_path.read_bytes()
        for marker in forbidden_markers:
            assert marker not in spool_after_offline
    finally:
        await offline_replay_store.close()

    # Two replays against live MongoDB: valid payload recovers once, 7 malformed records stay safely retained
    online = AuditStore.from_settings(settings)
    try:
        await online.ensure_indexes()
        sum1 = await online.replay()
        assert sum1.acknowledged == 1
        assert sum1.failed == 7
        assert sum1.retained == 7

        doc = await online.collection.find_one({"_id": f"corr-{valid_corr}"})
        assert doc is not None
        assert type(doc["audit_revision"]) is int and doc["audit_revision"] == 1
        assert await online.collection.find_one({"_id": f"corr-{float_corr}"}) is None
        assert await online.collection.count_documents({}) == 1

        sum2 = await online.replay()
        assert sum2.acknowledged == 0
        assert sum2.failed == 7
        assert sum2.retained == 7

        assert stat.S_IMODE(os.stat(spool_path).st_mode) == 0o600
        final_spool = spool_path.read_bytes()
        for marker in forbidden_markers:
            assert marker not in final_spool
        assert len([ln for ln in final_spool.decode("utf-8").splitlines() if ln.strip()]) == 7
        assert await online.human_cases() == []
        assert valid_envelope["audit_revision"] == 1
    finally:
        await online.close()


async def test_v24_r2_ar1_idempotent_redaction_equal_revision_replay_and_near_4mib_stability(
    isolated_pg: tuple[Settings, str, object],
    isolated_mongo: tuple[Settings, str, pathlib.Path],
) -> None:
    """V24-R2-AR-1: Redaction is strictly idempotent across all patterns, equal-revision PG->Mongo replays never conflict, and near-4 MiB snapshots never inflate."""
    from voxrelay.audit import _MAX_SPOOL_LINE_BYTES, _SECRET_VALUE_PATTERNS, redact_text
    from voxrelay.contracts import CallOutcome, Turn, TurnKind

    pg_settings, _schema, clock = isolated_pg
    mg_settings, _db, spool_path = isolated_mongo
    now = datetime(2026, 12, 30, 7, 30, 0, tzinfo=UTC)

    # 1. Strict 3-pass idempotency across all patterns, Authorization schemes (: and =), quotes, and literal ']'
    idempotent_cases = [
        "api_key=abc123",
        "password: secret123",
        "access_token: TOK123",
        "Authorization: Bearer eyJhbGciOiJIUzI1NiJ9",
        "Authorization: Basic dXNlcjpwYXNz",
        "Authorization=Basic dXNlcjpwYXNz",
        "Authorization: Digest abc123456",
        "Authorization=Digest abc123456",
        "Authorization: Token tok_abc123",
        "Authorization=Token tok_abc123",
        "Authorization=Bearer eyJhbGciOiJIUzI1NiJ9",
        'api_key="quoted_secret"',
        "password: 'quoted_secret'",
        'api_key="quoted"extra_leaked',
        "api_key=abc]def_leaked",
        "Authorization: Bearer abc]def_leaked",
        "password: foo]bar_leaked",
        '{"api_key": abc]def_leaked}',
        '{"api_key": 123secret}',
        '{"api_key": true_secret}',
        "api_key=[REDACTED]leaked_suffix",
        "api_key=[REDACTED]]",
        "Authorization: Bearer [REDACTED_TOKEN]]",
        "a@b.co-Authorizationa@b.co",
        "मेरा api_key=गुप्त123 है और password: पासवर्ड]लीक",
        "Basic checkup for offer_token: 11111111-0000-4000-8000-000000000001 and accepted_offer_token=11111111-0000-4000-8000-000000000001",
    ]
    for sample in idempotent_cases:
        r1 = redact_text(sample)
        r2 = redact_text(r1)
        r3 = redact_text(r2)
        assert r1 == r2 == r3, f"Non-idempotent redaction on {sample!r}: {r1!r} -> {r2!r}"

    # Direct check on _SECRET_VALUE_PATTERNS[3] (LINE53_ONLY)
    auth_pat, auth_rep = _SECRET_VALUE_PATTERNS[3]
    for auth_sample in (
        "Authorization: Bearer eyJhbGciOiJIUzI1NiJ9",
        "Authorization: Basic dXNlcjpwYXNz",
        "Authorization=Basic dXNlcjpwYXNz",
        "Authorization: Digest abc123",
        "Authorization: Token tok123",
        "Authorization=Token tok123",
        "Authorization: Bearer abc]def_leaked",
    ):
        p1 = auth_pat.sub(auth_rep, auth_sample)
        p2 = auth_pat.sub(auth_rep, p1)
        p3 = auth_pat.sub(auth_rep, p2)
        assert p1 == p2 == p3
        assert "leaked" not in p1 and "dXNlcjpwYXNz" not in p1 and "eyJhbGciOiJIUzI1NiJ9" not in p1

    # Scheme preservation, quoted punctuation/suffix closure, embedded quotes, and zero suffix leaks
    assert redact_text("Authorization: Bearer eyJhbGciOiJIUzI1NiJ9") == "Authorization: Bearer [REDACTED_TOKEN]"
    assert redact_text("Authorization=Basic dXNlcjpwYXNz") == "Authorization=Basic [REDACTED_TOKEN]"
    assert redact_text("api_key=abc]def_leaked") == "api_key=[REDACTED]"
    assert redact_text("api_key=[REDACTED]leaked_suffix") == "api_key=[REDACTED]"
    assert redact_text("api_key=[REDACTED]]") == "api_key=[REDACTED]"
    assert redact_text('Customer said api_key="my secret value".') == "Customer said api_key=[REDACTED]."
    assert redact_text('Customer said (password: "my secret pass")') == "Customer said (password: [REDACTED])"
    assert redact_text('Authorization: Bearer "tok one two".') == "Authorization: Bearer [REDACTED_TOKEN]."
    assert redact_text('["api_key": "my secret value"]') == '["api_key": "[REDACTED]"]'
    assert redact_text('api_key="my secret value"extra_leaked') == "api_key=[REDACTED]"
    assert redact_text('"api_key": "foo bar"extra_leaked') == '"api_key": "[REDACTED]"'
    assert redact_text('api_key=abc"def_leaked') == "api_key=[REDACTED]"
    assert redact_text('api_key=user@example.com"secret_part') == "api_key=[REDACTED]"
    assert redact_text('{"note": "api_key=secret123"}') == '{"note": "api_key=[REDACTED]"}'
    assert redact_text("(api_key=[REDACTED])") == "(api_key=[REDACTED])"
    assert redact_text("api_key=[REDACTED].") == "api_key=[REDACTED]."
    assert redact_text("token=Bearer abc") == "token=Bearer [REDACTED]"
    assert redact_text("api_key=Basic abc") == "api_key=Basic [REDACTED]"
    assert redact_text("password: Digest abc") == "password: Digest [REDACTED]"
    assert redact_text("Authorization: Bearer\nhello") == "Authorization: [REDACTED]\nhello"
    for tricky_sample in (
        'api_key="a b""c"',
        '[api_key="my secret"]',
        '"api_key": "foo""password": "bar_secret"',
        'Customer said api_key="my secret value".',
        'token=Bearer abc',
        'api_key=Basic .',
    ):
        t1 = redact_text(tricky_sample)
        assert t1 == redact_text(t1) == redact_text(redact_text(t1))

    # Dict-key idempotency in redact_payload() (including Bearer key redacting to TOKEN)
    for payload in (
        {"Bearer eyJhbGciOiJIUzI1NiJ9": "normal_value"},
        {"Authorization: Bearer eyJhbGciOiJIUzI1NiJ9": "normal_value"},
        {"offer_token": "1111-2222", "accepted_offer_token": "3333-4444", "note": "api_key=abc]def"},
    ):
        d1 = redact_payload(payload)
        d2 = redact_payload(d1)
        assert d1 == d2

    unreachable = mg_settings.model_copy(
        update={
            "mongodb_uri": SecretStr("mongodb://user:pass@127.0.0.1:27999/voxrelay?authSource=admin"),
            "mongo_timeout_ms": 400,
            "mongo_stage_timeout_ms": 300,
            "mongo_python_timeout_seconds": 0.8,
        }
    )
    online = AuditStore.from_settings(mg_settings)
    offline = AuditStore.from_settings(unreachable)
    try:
        await online.ensure_indexes()

        # 2. A2a: offline.write -> online.replay -> online.write at equal revision must NOT raise AuditRevisionConflictError
        corr_a2a = uuid.uuid4()
        snap_a2a = _make_snapshot(
            correlation_id=corr_a2a,
            visit_id=V1_ID,
            customer_id=C01_ID,
            audit_revision=1,
            sent_to_human=False,
            escalation_id=None,
            one_line_reason="Idempotent equal-revision check.",
            extra_text=(
                "Customer said api_key=leak123 and password: secret456 "
                "and Authorization: Bearer eyJhbGciOiJIUzI1NiJ9 and Authorization=Basic dXNlcjpwYXNz"
            ),
            created_at=now,
        )
        assert await offline.write(snap_a2a) == AuditStatus.DEGRADED_LOCAL_RECOVERY
        sum_a2a = await online.replay()
        assert (sum_a2a.acknowledged, sum_a2a.retained, sum_a2a.failed) == (1, 0, 0)
        assert await online.write(snap_a2a) == AuditStatus.ACKNOWLEDGED
        stored_a2a = await online.collection.find_one({"_id": f"corr-{corr_a2a}"})
        assert stored_a2a is not None
        assert stored_a2a["transcript"][1]["text"] == (
            "Customer said api_key=[REDACTED] and password: [REDACTED] "
            "and Authorization: Bearer [REDACTED_TOKEN] and Authorization=Basic [REDACTED_TOKEN]"
        )

        # 3. A2b: online.write -> offline.write -> online.replay drains identical spool entry cleanly
        corr_a2b = uuid.uuid4()
        snap_a2b = _make_snapshot(
            correlation_id=corr_a2b,
            visit_id=V1_ID,
            customer_id=C01_ID,
            audit_revision=1,
            sent_to_human=False,
            escalation_id=None,
            one_line_reason="Reverse idempotent replay check.",
            extra_text="Authorization: Bearer eyJhbGciOiJIUzI1NiJ9 and api_key=xyz",
            created_at=now,
        )
        assert await online.write(snap_a2b) == AuditStatus.ACKNOWLEDGED
        assert await offline.write(snap_a2b) == AuditStatus.DEGRADED_LOCAL_RECOVERY
        sum_a2b = await online.replay()
        assert (sum_a2b.acknowledged, sum_a2b.retained, sum_a2b.failed) == (1, 0, 0)
        assert spool_path.read_bytes() == b""

        # 4. D14: End-to-end PG record_response -> audit_snapshot -> offline.write -> online.replay -> online.write
        repo = VisitRepository.from_settings(pg_settings, clock=clock)  # type: ignore[arg-type]
        snap_start = await repo.start(Attempt(visit_id=V1_ID, expected_version=1, request_key="ar1:d14:start"))
        await repo.record_response(
            identity=snap_start.identity,
            turn=Turn(
                call_id=snap_start.identity.call_id,
                turn_id=uuid.uuid4(),
                kind=TurnKind.KEYPAD,
                value="1",
            ),
            outcome=CallOutcome.CONFIRMED_KEY_1,
            reply="Customer mentioned api_key=leak123 and Authorization: Bearer tok1234567890 in reply",
            key="ar1:d14:resp",
        )
        pg_audit_snap = await repo.audit_snapshot(snap_start.identity.call_id)
        assert pg_audit_snap.audit_revision == 2
        assert await offline.write(pg_audit_snap) == AuditStatus.DEGRADED_LOCAL_RECOVERY
        sum_d14 = await online.replay()
        assert (sum_d14.acknowledged, sum_d14.retained, sum_d14.failed) == (1, 0, 0)
        assert await online.write(pg_audit_snap) == AuditStatus.ACKNOWLEDGED

        # 5. A6c: Malformed retained record stays byte-identical across 3 replays (zero growth, no stray ']')
        spool_path.write_bytes(b'{"document":{"_id":"bad"},"note":"password=UNQUOTED_PASS_V24"}\n')
        os.chmod(spool_path, 0o600)
        r_m1 = await online.replay()
        bytes_m1 = spool_path.read_bytes()
        r_m2 = await online.replay()
        bytes_m2 = spool_path.read_bytes()
        r_m3 = await online.replay()
        bytes_m3 = spool_path.read_bytes()
        assert (r_m1.acknowledged, r_m1.retained, r_m1.failed) == (0, 1, 1)
        assert (r_m2.acknowledged, r_m2.retained, r_m2.failed) == (0, 1, 1)
        assert (r_m3.acknowledged, r_m3.retained, r_m3.failed) == (0, 1, 1)
        assert bytes_m1 == bytes_m2 == bytes_m3
        assert b"UNQUOTED_PASS_V24" not in bytes_m1 and b"[REDACTED]]" not in bytes_m1

        # 6. A3: Writer-acknowledged near-4 MiB snapshot with 180 turns of api_key=x stays byte-identical across offline retries and recovers online
        spool_path.write_bytes(b"")
        corr_a3 = uuid.uuid4()
        secret_turn = ("api_key=x " * 100).strip()
        turns_a3 = [
            TranscriptEntry(
                turn_id=str(i),
                speaker="customer",
                language="en",
                text=secret_turn,
                instant=now + timedelta(seconds=i),
            )
            for i in range(180)
        ]
        filler_text = "B" * 1950
        for i in range(180, 2032):
            turns_a3.append(
                TranscriptEntry(
                    turn_id=str(i),
                    speaker="customer",
                    language="en",
                    text=filler_text,
                    instant=now + timedelta(seconds=i),
                )
            )
        snap_a3 = _make_snapshot(
            correlation_id=corr_a3,
            visit_id=V1_ID,
            customer_id=C01_ID,
            audit_revision=1,
            sent_to_human=False,
            escalation_id=None,
            one_line_reason="Near-4 MiB redaction stability check.",
            created_at=now,
        ).model_copy(update={"transcript": turns_a3, "updated_at": turns_a3[-1].instant})
        assert await offline.write(snap_a3) == AuditStatus.DEGRADED_LOCAL_RECOVERY
        size_written = len(spool_path.read_bytes().strip())
        assert 4_190_000 < size_written <= _MAX_SPOOL_LINE_BYTES
        for _ in range(3):
            off_a3 = await offline.replay()
            assert (off_a3.acknowledged, off_a3.retained, off_a3.failed) == (0, 1, 1)
            assert len(spool_path.read_bytes().strip()) == size_written
        on_a3 = await online.replay()
        assert (on_a3.acknowledged, on_a3.retained, on_a3.failed) == (1, 0, 0)
        assert await online.collection.find_one({"_id": f"corr-{corr_a3}"}) is not None
    finally:
        await offline.close()
        await online.close()


async def test_v24_r2_ar2_surrogate_unicode_safety_canonical_retention_and_consistent_4mib_bounds(
    isolated_mongo: tuple[Settings, str, pathlib.Path],
) -> None:
    """V24-R2-AR-2: Lone UTF-16 surrogates never crash offline/online replay or direct write, valid records survive exact 4 MiB retries, and oversized unredacted entries stay bounded."""
    from voxrelay.audit import (
        _MAX_SPOOL_LINE_BYTES,
        _doc_to_jsonable,
        _retain_recoverable_entry,
        _snapshot_to_document,
    )

    settings, _db, spool_path = isolated_mongo
    now = datetime(2026, 12, 30, 7, 35, 0, tzinfo=UTC)
    unreachable = settings.model_copy(
        update={
            "mongodb_uri": SecretStr("mongodb://user:pass@127.0.0.1:27999/voxrelay?authSource=admin"),
            "mongo_timeout_ms": 400,
            "mongo_stage_timeout_ms": 300,
            "mongo_python_timeout_seconds": 0.8,
        }
    )
    online = AuditStore.from_settings(settings)
    offline = AuditStore.from_settings(unreachable)
    try:
        await online.ensure_indexes()

        # 1. A6: Offline replay with valid document + lone surrogate in untrusted envelope fields preserves valid record cleanly
        corr_a6 = uuid.uuid4()
        snap_a6 = _make_snapshot(
            correlation_id=corr_a6,
            visit_id=V1_ID,
            customer_id=C01_ID,
            audit_revision=1,
            sent_to_human=False,
            escalation_id=None,
            one_line_reason="Valid record with surrogate envelope metadata.",
            extra_text="Emoji 🔥 and Hindi नमस्ते and line-sep \u2028 preserved",
            created_at=now,
        )
        spool_path.write_bytes(
            json.dumps(
                {
                    "audit_revision": 1,
                    "document": {**snap_a6.model_dump(mode="json"), "_id": f"corr-{corr_a6}"},
                    "extra_note": "\ud800",
                    "error_code": "SMUGGLED_\ud800",
                    "recorded_at": "INVALID_\ud800",
                },
                ensure_ascii=True,
            ).encode("utf-8")
            + b"\n"
        )
        os.chmod(spool_path, 0o600)
        off_a6 = await offline.replay()
        assert (off_a6.acknowledged, off_a6.retained, off_a6.failed) == (0, 1, 1)
        retained_a6 = spool_path.read_text(encoding="utf-8")
        assert "extra_note" not in retained_a6 and "SMUGGLED" not in retained_a6
        assert "\\u2028" in retained_a6  # U+2028 stays escaped in NDJSON
        on_a6 = await online.replay()
        assert (on_a6.acknowledged, on_a6.retained, on_a6.failed) == (1, 0, 0)
        stored_a6 = await online.collection.find_one({"_id": f"corr-{corr_a6}"})
        assert stored_a6 is not None
        assert stored_a6["transcript"][1]["text"] == "Emoji 🔥 and Hindi नमस्ते and line-sep \u2028 preserved"

        # 2. A8: Online mixed spool [valid_1, conflicting_doc_with_\ud800] commits valid_1 and atomically replaces spool
        corr_conflict = uuid.uuid4()
        snap_orig = _make_snapshot(
            correlation_id=corr_conflict,
            visit_id=V1_ID,
            customer_id=C01_ID,
            audit_revision=1,
            sent_to_human=False,
            escalation_id=None,
            one_line_reason="Original committed revision.",
            created_at=now,
        )
        assert await online.write(snap_orig) == AuditStatus.ACKNOWLEDGED
        snap_divergent = snap_orig.model_copy(
            update={
                "agent_decision_log": AgentDecisionLog(
                    action="CONFIRM_VISIT",
                    sent_to_human=False,
                    one_line_reason="Divergent revision triggering conflict.",
                )
            }
        )
        corr_valid_mix = uuid.uuid4()
        snap_valid_mix = _make_snapshot(
            correlation_id=corr_valid_mix,
            visit_id=V1_ID,
            customer_id=C01_ID,
            audit_revision=1,
            sent_to_human=False,
            escalation_id=None,
            one_line_reason="Valid record ahead of conflicting surrogate entry.",
            created_at=now,
        )
        spool_path.write_bytes(
            json.dumps(
                {"audit_revision": 1, "document": {**snap_valid_mix.model_dump(mode="json"), "_id": f"corr-{corr_valid_mix}"}},
                ensure_ascii=True,
            ).encode("utf-8")
            + b"\n"
            + json.dumps(
                {
                    "audit_revision": 1,
                    "document": {**snap_divergent.model_dump(mode="json"), "_id": f"corr-{corr_conflict}"},
                    "extra_note": "\ud800",
                },
                ensure_ascii=True,
            ).encode("utf-8")
            + b"\n"
        )
        on_a8 = await online.replay()
        assert (on_a8.acknowledged, on_a8.retained, on_a8.failed) == (1, 1, 1)
        assert await online.collection.find_one({"_id": f"corr-{corr_valid_mix}"}) is not None
        lines_a8 = [ln for ln in spool_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
        assert len(lines_a8) == 1 and "extra_note" not in lines_a8[0]
        assert stat.S_IMODE(os.stat(spool_path).st_mode) == 0o600
        on_a8_second = await online.replay()
        assert (on_a8_second.acknowledged, on_a8_second.retained, on_a8_second.failed) == (0, 1, 1)
        assert [ln for ln in spool_path.read_text(encoding="utf-8").splitlines() if ln.strip()] == lines_a8

        # 3. A8c + depth symmetry: direct write with lone surrogate or >64 nesting depth returns AUDIT_UNAVAILABLE
        snap_surrogate = _make_snapshot(
            correlation_id=uuid.uuid4(),
            visit_id=V1_ID,
            customer_id=C01_ID,
            audit_revision=1,
            sent_to_human=False,
            escalation_id=None,
            extra_text="bad \ud800 text",
            created_at=now,
        )
        assert await online.write(snap_surrogate) == AuditStatus.AUDIT_UNAVAILABLE
        assert await offline.write(snap_surrogate) == AuditStatus.AUDIT_UNAVAILABLE

        deep_checks: dict[str, object] = {"leaf": True}
        for _ in range(70):
            deep_checks = {"nested": deep_checks}
        snap_deep = _make_snapshot(
            correlation_id=uuid.uuid4(),
            visit_id=V1_ID,
            customer_id=C01_ID,
            audit_revision=1,
            sent_to_human=False,
            escalation_id=None,
            created_at=now,
        ).model_copy(update={"trustguard_checks": deep_checks})
        assert await offline.write(snap_deep) == AuditStatus.AUDIT_UNAVAILABLE

        # Pathological >=1000-level nesting must cleanly return AUDIT_UNAVAILABLE online & offline without crashing
        extreme_checks: dict[str, object] = {"leaf": True}
        for _ in range(1000):
            extreme_checks = {"nested": extreme_checks}
        snap_extreme = _make_snapshot(
            correlation_id=uuid.uuid4(),
            visit_id=V1_ID,
            customer_id=C01_ID,
            audit_revision=1,
            sent_to_human=False,
            escalation_id=None,
            created_at=now,
        ).model_copy(update={"trustguard_checks": extreme_checks})
        assert await online.write(snap_extreme) == AuditStatus.AUDIT_UNAVAILABLE
        assert await offline.write(snap_extreme) == AuditStatus.AUDIT_UNAVAILABLE

        # Direct _retain_recoverable_entry() hardening: non-dict entry and float/bool/mismatched audit_revision
        direct_doc = _snapshot_to_document(snap_a6)
        direct_doc_json = _doc_to_jsonable(direct_doc)
        non_dict_diag = json.loads(
            _retain_recoverable_entry("not_a_dict", error_code="TimeoutError", line_bytes=42, doc=direct_doc)  # type: ignore[arg-type]
        )
        assert non_dict_diag["diagnostic_type"] == "malformed_spool_record"
        assert non_dict_diag["error_code"] == "TypeError"
        for bad_env_rev in (1.0, True, False, 999, "1"):
            bad_rev_diag = json.loads(
                _retain_recoverable_entry(
                    {"audit_revision": bad_env_rev, "document": direct_doc_json},
                    error_code="TimeoutError",
                    line_bytes=200,
                )
            )
            assert bad_rev_diag["diagnostic_type"] == "malformed_spool_record"
            assert bad_rev_diag["error_code"] == "ValueError"

        # 4. Exact 4,194,304-byte writer-acknowledged record survives longer retry error_code via minimal canonical fallback
        spool_path.write_bytes(b"")
        corr_exact = uuid.uuid4()
        exact_turns = [
            TranscriptEntry(
                turn_id=str(i),
                speaker="customer",
                language="en",
                text="C" * 1950,
                instant=now + timedelta(seconds=i),
            )
            for i in range(2020)
        ]
        probe_snap = _make_snapshot(
            correlation_id=corr_exact,
            visit_id=V1_ID,
            customer_id=C01_ID,
            audit_revision=1,
            sent_to_human=False,
            escalation_id=None,
            one_line_reason="Exact 4 MiB boundary check.",
            created_at=now,
        ).model_copy(update={"transcript": exact_turns, "updated_at": exact_turns[-1].instant})
        await offline._append_recovery_spool(_snapshot_to_document(probe_snap), error_code="OSError")
        probe_len = len(spool_path.read_bytes().strip())
        spool_path.write_bytes(b"")
        n_more = max(0, (_MAX_SPOOL_LINE_BYTES - probe_len - 2100) // 2060)
        if n_more:
            base_idx = len(exact_turns)
            exact_turns.extend(
                TranscriptEntry(
                    turn_id=str(base_idx + offset),
                    speaker="customer",
                    language="en",
                    text="C" * 1950,
                    instant=now + timedelta(seconds=base_idx + offset),
                )
                for offset in range(n_more)
            )
            probe_snap = probe_snap.model_copy(update={"transcript": exact_turns, "updated_at": exact_turns[-1].instant})
            await offline._append_recovery_spool(_snapshot_to_document(probe_snap), error_code="OSError")
            probe_len = len(spool_path.read_bytes().strip())
            spool_path.write_bytes(b"")
        while _MAX_SPOOL_LINE_BYTES - probe_len > 2100:
            idx = len(exact_turns)
            exact_turns.append(
                TranscriptEntry(
                    turn_id=str(idx),
                    speaker="customer",
                    language="en",
                    text="C" * 1950,
                    instant=now + timedelta(seconds=idx),
                )
            )
            probe_snap = probe_snap.model_copy(update={"transcript": exact_turns, "updated_at": exact_turns[-1].instant})
            await offline._append_recovery_spool(_snapshot_to_document(probe_snap), error_code="OSError")
            probe_len = len(spool_path.read_bytes().strip())
            spool_path.write_bytes(b"")
        idx = len(exact_turns)
        exact_turns.append(
            TranscriptEntry(turn_id=str(idx), speaker="customer", language="en", text="D", instant=now + timedelta(seconds=idx))
        )
        probe_snap = probe_snap.model_copy(update={"transcript": exact_turns, "updated_at": exact_turns[-1].instant})
        await offline._append_recovery_spool(_snapshot_to_document(probe_snap), error_code="OSError")
        probe_len = len(spool_path.read_bytes().strip())
        spool_path.write_bytes(b"")
        pad_len = _MAX_SPOOL_LINE_BYTES - probe_len + 1
        exact_turns[-1] = TranscriptEntry(
            turn_id=str(idx), speaker="customer", language="en", text="D" * pad_len, instant=now + timedelta(seconds=idx)
        )
        snap_exact = probe_snap.model_copy(update={"transcript": exact_turns, "updated_at": exact_turns[-1].instant})
        assert await offline._append_recovery_spool(_snapshot_to_document(snap_exact), error_code="OSError") is True
        assert len(spool_path.read_bytes().strip()) == _MAX_SPOOL_LINE_BYTES
        off_exact = await offline.replay()
        assert (off_exact.acknowledged, off_exact.retained, off_exact.failed) == (0, 1, 1)
        assert len(spool_path.read_bytes().strip()) <= _MAX_SPOOL_LINE_BYTES
        on_exact = await online.replay()
        assert (on_exact.acknowledged, on_exact.retained, on_exact.failed) == (1, 0, 0)
        assert await online.collection.find_one({"_id": f"corr-{corr_exact}"}) is not None

        # 5. A9: Externally injected unredacted near-4 MiB entry expanding past 4 MiB on redaction is bounded on disk (never >4 MiB, zero leaked emails)
        corr_a9 = uuid.uuid4()
        email_turn = ("a@b.co " * 250).strip()
        turns_a9 = [
            TranscriptEntry(
                turn_id=str(i),
                speaker="customer",
                language="en",
                text=email_turn,
                instant=now + timedelta(seconds=i),
            )
            for i in range(10)
        ]
        for i in range(10, 2033):
            turns_a9.append(
                TranscriptEntry(
                    turn_id=str(i),
                    speaker="customer",
                    language="en",
                    text="E" * 1950,
                    instant=now + timedelta(seconds=i),
                )
            )
        snap_a9 = _make_snapshot(
            correlation_id=corr_a9,
            visit_id=V1_ID,
            customer_id=C01_ID,
            audit_revision=1,
            sent_to_human=False,
            escalation_id=None,
            one_line_reason="Unredacted near-4 MiB overflow guard check.",
            created_at=now,
        ).model_copy(update={"transcript": turns_a9, "updated_at": turns_a9[-1].instant})
        raw_a9 = json.dumps(
            {"audit_revision": 1, "document": {**snap_a9.model_dump(mode="json"), "_id": f"corr-{corr_a9}"}},
            separators=(",", ":"),
            ensure_ascii=False,
        ).encode("utf-8")
        assert 4_185_000 < len(raw_a9) <= _MAX_SPOOL_LINE_BYTES
        spool_path.write_bytes(raw_a9 + b"\n")
        off_a9 = await offline.replay()
        assert (off_a9.acknowledged, off_a9.retained, off_a9.failed) == (0, 1, 1)
        retained_a9 = spool_path.read_bytes().strip()
        assert len(retained_a9) < 256 and b"a@b.co" not in retained_a9
        diag_a9 = json.loads(retained_a9)
        assert diag_a9["diagnostic_type"] == "malformed_spool_record"
        assert diag_a9["error_code"] == "RecordTooLarge"
        assert diag_a9["redacted"] is True

        # 6. Bloated untrusted envelope metadata dropped by canonicalization so valid document recovers online
        corr_bloat = uuid.uuid4()
        snap_bloat = _make_snapshot(
            correlation_id=corr_bloat,
            visit_id=V1_ID,
            customer_id=C01_ID,
            audit_revision=1,
            sent_to_human=False,
            escalation_id=None,
            one_line_reason="Bloated envelope canonicalization check.",
            created_at=now,
        )
        spool_path.write_bytes(
            json.dumps(
                {
                    "audit_revision": 1,
                    "document": {**snap_bloat.model_dump(mode="json"), "_id": f"corr-{corr_bloat}"},
                    "extra_bloat": "Z" * 100_000,
                },
                separators=(",", ":"),
                ensure_ascii=False,
            ).encode("utf-8")
            + b"\n"
        )
        off_bloat = await offline.replay()
        assert (off_bloat.acknowledged, off_bloat.retained, off_bloat.failed) == (0, 1, 1)
        assert len(spool_path.read_bytes().strip()) < 2500
        on_bloat = await online.replay()
        assert (on_bloat.acknowledged, on_bloat.retained, on_bloat.failed) == (1, 0, 0)
        assert await online.collection.find_one({"_id": f"corr-{corr_bloat}"}) is not None
    finally:
        await offline.close()
        await online.close()

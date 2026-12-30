"""Authoritative transactional PostgreSQL repository (CP2 / D22).

Implements VisitRepository from 02-architecture/IMPLEMENTATION-CONTRACTS.md v2.0
and 02-POSTGRESQL.md: strict READ COMMITTED transactions, canonical lock ordering
(customers -> visits -> final_schedule -> waiting_list / human_escalations),
durable mutation_idempotency_records replay, savepoint-guarded slot updates,
offer-token-bound waitlist promotion, and single-consumption escalation resolution.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, date, datetime
from typing import Any, TypeVar

import psycopg
from psycopg import errors as pg_errors
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.range import Range

from voxrelay.clock import IST, Clock, SystemClock, validate_ist_interval
from voxrelay.config import SAFE_IDENTIFIER_RE, Settings
from voxrelay.contracts import (
    BOOKING_STATUS_TO_SLOT_STATE,
    Action,
    AgentDecisionLog,
    Attempt,
    AuditSnapshot,
    BookingStatus,
    CallOutcome,
    CommandData,
    DecisionHistoryEntry,
    DecisionResult,
    EscalationReasonCode,
    EscalationStatus,
    HumanEscalationContext,
    IdempotencyConflictError,
    Identity,
    InvalidTransitionError,
    Language,
    OfferExpiredError,
    PersistenceUnavailableError,
    Priority,
    ProposalSource,
    QueueEntry,
    ResolutionConsumedError,
    ScheduleRow,
    Slot,
    SlotConflictError,
    SlotState,
    Snapshot,
    StaleVersionError,
    StoredResult,
    Ticket,
    TranscriptEntry,
    Turn,
    TurnKind,
    UnknownTargetError,
    compute_request_fingerprint,
    validate_transition,
)
from voxrelay.setup import TOMORROW_SQL_PATH

T = TypeVar("T")

_TOMORROW_SQL = TOMORROW_SQL_PATH.read_text(encoding="utf-8")


class _CanonicalRelockRetry(Exception):
    """Internal retry signal when newly committed competing rows require canonical lock re-acquisition."""


def _slot_from_range(technician_id: uuid.UUID, slot_range: Range[datetime]) -> Slot:
    assert slot_range.lower is not None and slot_range.upper is not None
    return Slot(
        technician_id=technician_id,
        start=slot_range.lower.astimezone(IST),
        end=slot_range.upper.astimezone(IST),
    )


def _slots_disjoint(old_slot: Slot, new_slot: Slot) -> bool:
    if old_slot.technician_id != new_slot.technician_id:
        return True
    return old_slot.end <= new_slot.start or new_slot.end <= old_slot.start


def _range_contains(outer: Range[datetime], inner: Range[datetime]) -> bool:
    if outer.lower is None or outer.upper is None or inner.lower is None or inner.upper is None:
        return False
    return outer.lower <= inner.lower and inner.upper <= outer.upper


def _slots_equal(a: Slot, b: Slot) -> bool:
    return (
        a.technician_id == b.technician_id
        and a.start.astimezone(UTC) == b.start.astimezone(UTC)
        and a.end.astimezone(UTC) == b.end.astimezone(UTC)
    )


def _sanitize_one_line_reason(text: str | None, *, fallback: str) -> str:
    if text is None:
        return fallback
    cleaned = " ".join(part.strip() for part in text.splitlines() if part.strip()).strip()
    return cleaned if cleaned else fallback


def _queue_entry_from_row(row: dict[str, Any]) -> QueueEntry:
    pref: Range[datetime] = row["preferred_slot_range"]
    assert pref.lower is not None and pref.upper is not None
    offered_slot: Slot | None = None
    if row.get("offered_technician_id") is not None and row.get("offered_slot_range") is not None:
        offered_slot = _slot_from_range(row["offered_technician_id"], row["offered_slot_range"])
    return QueueEntry(
        waitlist_id=row["waitlist_id"],
        customer_id=row["customer_id"],
        service_date=row["service_date"],
        priority_rank=int(row["priority_rank"]),
        created_at=row["created_at"].astimezone(UTC),
        preferred_start=pref.lower.astimezone(IST),
        preferred_end=pref.upper.astimezone(IST),
        appliance_type=row["appliance_type"],
        status=row["status"],
        offer_token=row.get("offer_token"),
        offered_slot=offered_slot,
        expires_at=row["expires_at"].astimezone(UTC) if row.get("expires_at") is not None else None,
        source_visit_id=row.get("offered_from_visit_id"),
    )


def _deserialize_stored_result(payload: Any, *, replayed: bool) -> StoredResult:
    if isinstance(payload, str):
        raw = json.loads(payload)
    else:
        raw = dict(payload)
    raw.pop("_audit_meta", None)
    raw.pop("_release_meta", None)
    raw["replayed"] = replayed
    return StoredResult.model_validate_json(json.dumps(raw))


def _deserialize_snapshot(payload: Any) -> Snapshot:
    if isinstance(payload, str):
        return Snapshot.model_validate_json(payload)
    return Snapshot.model_validate_json(json.dumps(payload))


def _extract_call_id_from_thread(thread_id: str) -> uuid.UUID:
    prefix = ":call:"
    if prefix in thread_id:
        try:
            return uuid.UUID(thread_id.rsplit(prefix, 1)[1])
        except ValueError:
            pass
    return uuid.uuid5(uuid.NAMESPACE_URL, thread_id)


class VisitRepository:
    """Authoritative PostgreSQL operational repository implementing IMPLEMENTATION-CONTRACTS.md v2.0."""

    def __init__(
        self,
        dsn: str,
        *,
        schema: str = "voxrelay",
        clock: Clock | None = None,
    ) -> None:
        if not SAFE_IDENTIFIER_RE.match(schema):
            raise ValueError(f"Invalid PostgreSQL schema: {schema!r}")
        self._dsn = dsn
        self._schema = schema
        self._clock: Clock = clock or SystemClock()

    @classmethod
    def from_settings(cls, settings: Settings, *, clock: Clock | None = None) -> VisitRepository:
        return cls(settings.pg_dsn(), schema=settings.pg_schema, clock=clock)

    async def _connect(self) -> psycopg.AsyncConnection[dict[str, Any]]:
        try:
            return await psycopg.AsyncConnection.connect(
                self._dsn,
                row_factory=dict_row,
            )
        except psycopg.OperationalError as exc:
            raise PersistenceUnavailableError("PostgreSQL connection unavailable") from exc

    async def _set_local_search_path(self, cur: psycopg.AsyncCursor[dict[str, Any]]) -> None:
        await cur.execute(
            sql.SQL("SET LOCAL search_path TO {}, public").format(sql.Identifier(self._schema))
        )

    async def _run_tx(
        self,
        fn: Callable[
            [psycopg.AsyncConnection[dict[str, Any]], psycopg.AsyncCursor[dict[str, Any]]],
            Awaitable[T],
        ],
    ) -> T:
        """Execute a READ COMMITTED transaction with bounded 1-retry on deadlock/serialization abort (M03)."""
        last_exc: Exception | None = None
        for attempt in range(2):
            conn = await self._connect()
            try:
                async with conn:
                    async with conn.transaction():
                        async with conn.cursor() as cur:
                            await cur.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
                            await self._set_local_search_path(cur)
                            return await fn(conn, cur)
            except (
                pg_errors.DeadlockDetected,
                pg_errors.SerializationFailure,
                _CanonicalRelockRetry,
            ) as exc:
                last_exc = exc
                if attempt == 0:
                    continue
                raise PersistenceUnavailableError("Transient database contention persisted") from exc
            except psycopg.OperationalError as exc:
                raise PersistenceUnavailableError("PostgreSQL operational failure") from exc
        assert last_exc is not None
        raise last_exc

    async def _check_idempotency(
        self,
        cur: psycopg.AsyncCursor[dict[str, Any]],
        *,
        operation_type: str,
        idempotency_key: str,
        fingerprint: str,
    ) -> StoredResult | None:
        await cur.execute(
            """
            SELECT request_fingerprint, response_payload
            FROM mutation_idempotency_records
            WHERE operation_type = %s AND idempotency_key = %s
            """,
            (operation_type, idempotency_key),
        )
        row = await cur.fetchone()
        if row is None:
            return None
        if row["request_fingerprint"] != fingerprint:
            raise IdempotencyConflictError(
                f"Idempotency key {idempotency_key!r} reused with a different request payload"
            )
        return _deserialize_stored_result(row["response_payload"], replayed=True)

    async def _insert_idempotency(
        self,
        cur: psycopg.AsyncCursor[dict[str, Any]],
        *,
        operation_type: str,
        idempotency_key: str,
        target_visit_id: uuid.UUID | None,
        fingerprint: str,
        result: StoredResult,
        call_id: uuid.UUID | None = None,
        correlation_id: uuid.UUID | None = None,
        thread_id: str | None = None,
        opt_out: bool | None = None,
        release_meta: dict[str, Any] | None = None,
    ) -> None:
        payload = json.loads(result.model_dump_json())
        if (
            call_id is not None
            or correlation_id is not None
            or thread_id is not None
            or opt_out is not None
        ):
            meta: dict[str, Any] = {
                "call_id": str(call_id) if call_id is not None else None,
                "correlation_id": str(correlation_id) if correlation_id is not None else None,
                "thread_id": thread_id,
            }
            if opt_out is not None:
                meta["opt_out"] = bool(opt_out)
            payload["_audit_meta"] = meta
        if release_meta is not None:
            payload["_release_meta"] = dict(release_meta)
        await cur.execute(
            """
            INSERT INTO mutation_idempotency_records (
                operation_type, idempotency_key, target_visit_id,
                request_fingerprint, outcome_status, response_payload
            )
            VALUES (%s, %s, %s, %s, %s, %s::jsonb)
            """,
            (
                operation_type,
                idempotency_key,
                target_visit_id,
                fingerprint,
                result.outcome_status,
                json.dumps(payload),
            ),
        )

    async def _lock_call_audit_scope(
        self,
        cur: psycopg.AsyncCursor[dict[str, Any]],
        call_id: uuid.UUID,
        *,
        shared: bool = False,
    ) -> None:
        """Acquire a transaction-scoped leaf advisory lock per call_id for revision consistency."""
        lock_fn = "pg_advisory_xact_lock_shared" if shared else "pg_advisory_xact_lock"
        await cur.execute(
            f"SELECT {lock_fn}(hashtextextended(%s, 0))",
            (f"{self._schema}:call:{call_id}",),
        )

    async def _validate_call_identity(
        self,
        cur: psycopg.AsyncCursor[dict[str, Any]],
        identity: Identity,
        *,
        expected_visit_id: uuid.UUID,
    ) -> None:
        """Verify Identity visit/thread/correlation consistency with bound call_start so audit revisions never drift."""
        if identity.visit_id != expected_visit_id:
            raise InvalidTransitionError("Proposal visit_id does not match target visit")
        expected_thread_id = f"visit:{expected_visit_id}:call:{identity.call_id}"
        if identity.thread_id != expected_thread_id:
            raise InvalidTransitionError("Proposal thread_id does not match visit_id and call_id")
        await cur.execute(
            """
            SELECT target_visit_id, response_payload
            FROM mutation_idempotency_records
            WHERE operation_type = 'call_start'
              AND response_payload->'identity'->>'call_id' = %s
            LIMIT 1
            """,
            (str(identity.call_id),),
        )
        bound_start = await cur.fetchone()
        if bound_start is not None:
            if bound_start["target_visit_id"] != expected_visit_id:
                raise InvalidTransitionError("call_id is bound to a different visit")
            ident = (
                bound_start["response_payload"].get("identity")
                if isinstance(bound_start["response_payload"], dict)
                else None
            )
            if isinstance(ident, dict):
                bound_corr = ident.get("correlation_id")
                if bound_corr is not None and str(bound_corr) != str(identity.correlation_id):
                    raise InvalidTransitionError(
                        "Proposal correlation_id does not match bound call_start correlation_id"
                    )

    async def _fetch_call_audit_events(
        self,
        cur: psycopg.AsyncCursor[dict[str, Any]],
        *,
        visit_id: uuid.UUID,
        call_id: uuid.UUID,
        correlation_id: uuid.UUID,
        thread_id: str,
        call_created_at: datetime | None,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
        """Collect call-owned responses, escalations, and mutations using shared ownership rules."""
        await cur.execute(
            """
            SELECT response_id, raw_keypad, outcome, reply_message, created_at
            FROM call_responses
            WHERE call_id = %s
            ORDER BY created_at ASC, response_id ASC
            """,
            (call_id,),
        )
        responses = await cur.fetchall()

        await cur.execute(
            """
            SELECT *
            FROM human_escalations
            WHERE visit_id = %s
              AND (correlation_id = %s OR thread_id = %s)
            ORDER BY created_at ASC, escalation_id ASC
            """,
            (visit_id, correlation_id, thread_id),
        )
        esc_rows = await cur.fetchall()
        esc_ids = {str(r["escalation_id"]) for r in esc_rows}

        call_id_str = str(call_id)
        await cur.execute(
            """
            SELECT operation_type, idempotency_key, outcome_status, response_payload, created_at
            FROM mutation_idempotency_records
            WHERE (
                target_visit_id = %s
                OR response_payload->'_audit_meta'->>'call_id' = %s
            )
              AND operation_type NOT IN ('call_start', 'call_response')
            ORDER BY created_at ASC, idempotency_key ASC
            """,
            (visit_id, call_id_str),
        )
        raw_mutations = await cur.fetchall()
        next_call_created_at: datetime | None = None
        if call_created_at is not None:
            has_untagged = any(
                isinstance(m["response_payload"], dict)
                and m["response_payload"].get("ticket_id") is None
                and not (
                    isinstance(m["response_payload"].get("_audit_meta"), dict)
                    and m["response_payload"]["_audit_meta"].get("call_id") is not None
                )
                for m in raw_mutations
            )
            if has_untagged:
                await cur.execute(
                    """
                    SELECT created_at
                    FROM mutation_idempotency_records
                    WHERE target_visit_id = %s
                      AND operation_type = 'call_start'
                      AND response_payload->'identity'->>'call_id' <> %s
                      AND created_at > %s
                    ORDER BY created_at ASC
                    LIMIT 1
                    """,
                    (visit_id, call_id_str, call_created_at),
                )
                next_call_row = await cur.fetchone()
                next_call_created_at = (
                    next_call_row["created_at"] if next_call_row is not None else None
                )

        mutations: list[dict[str, Any]] = []
        for m in raw_mutations:
            payload = m["response_payload"] if isinstance(m["response_payload"], dict) else {}
            m_ticket_id = payload.get("ticket_id")
            meta = (
                payload.get("_audit_meta")
                if isinstance(payload.get("_audit_meta"), dict)
                else None
            )
            if m_ticket_id is not None:
                if str(m_ticket_id) not in esc_ids:
                    continue
            elif meta is not None and meta.get("call_id") is not None:
                if str(meta.get("call_id")) != call_id_str:
                    continue
                if meta.get("thread_id") is not None and str(meta.get("thread_id")) != thread_id:
                    continue
            else:
                if call_created_at is None:
                    continue
                if m["created_at"] < call_created_at:
                    continue
                if next_call_created_at is not None and m["created_at"] >= next_call_created_at:
                    continue
            mutations.append(m)

        return responses, esc_rows, mutations

    async def _compute_call_audit_revision(
        self,
        cur: psycopg.AsyncCursor[dict[str, Any]],
        *,
        visit_id: uuid.UUID,
        call_id: uuid.UUID,
        correlation_id: uuid.UUID,
        thread_id: str,
        pending_mutation_count: int = 1,
    ) -> int:
        """Derive the authoritative per-call audit_revision under the call lock (D22)."""
        await self._lock_call_audit_scope(cur, call_id, shared=False)
        await cur.execute(
            """
            SELECT created_at, response_payload
            FROM mutation_idempotency_records
            WHERE operation_type = 'call_start'
              AND response_payload->'identity'->>'call_id' = %s
            LIMIT 1
            """,
            (str(call_id),),
        )
        start_rec = await cur.fetchone()
        call_created_at: datetime | None = None
        effective_visit_id = visit_id
        effective_correlation_id = correlation_id
        effective_thread_id = thread_id
        if start_rec is not None:
            call_created_at = start_rec["created_at"].astimezone(UTC)
            ident = (
                start_rec["response_payload"].get("identity")
                if isinstance(start_rec["response_payload"], dict)
                else None
            )
            if isinstance(ident, dict):
                if ident.get("visit_id"):
                    effective_visit_id = uuid.UUID(str(ident["visit_id"]))
                if ident.get("correlation_id"):
                    effective_correlation_id = uuid.UUID(str(ident["correlation_id"]))
                if ident.get("thread_id"):
                    effective_thread_id = str(ident["thread_id"])
        responses, esc_rows, mutations = await self._fetch_call_audit_events(
            cur,
            visit_id=effective_visit_id,
            call_id=call_id,
            correlation_id=effective_correlation_id,
            thread_id=effective_thread_id,
            call_created_at=call_created_at,
        )
        resolved_esc_count = sum(1 for r in esc_rows if r["resolved_at"] is not None)
        return max(
            1,
            1 + len(responses) + len(mutations) + pending_mutation_count + resolved_esc_count,
        )

    async def _fetch_offer_release_meta(
        self,
        cur: psycopg.AsyncCursor[dict[str, Any]],
        offer_token: uuid.UUID,
    ) -> dict[str, Any] | None:
        """Look up durable source release provenance bound to an offer token."""
        await cur.execute(
            """
            SELECT response_payload->'_release_meta' AS release_meta
            FROM mutation_idempotency_records
            WHERE outcome_status = 'offered'
              AND response_payload->>'offer_token' = %s
            ORDER BY created_at DESC
            LIMIT 1
            """,
            (str(offer_token),),
        )
        row = await cur.fetchone()
        if row is None or not isinstance(row["release_meta"], dict):
            return None
        return row["release_meta"]

    async def _is_release_event_promoted(
        self,
        cur: psycopg.AsyncCursor[dict[str, Any]],
        *,
        source_visit_id: uuid.UUID,
        source_version: int,
        release_key: str,
        technician_id: uuid.UUID,
        slot_range: Range[datetime],
    ) -> bool:
        """Check whether the exact committed release event has already been consumed by a promotion (OBS-5)."""
        source_visit_str = str(source_visit_id)
        source_version_str = str(source_version)
        await cur.execute(
            """
            SELECT 1
            FROM waiting_list wl
            LEFT JOIN mutation_idempotency_records mir
              ON mir.outcome_status = 'promoted'
             AND mir.response_payload->>'offer_token' = wl.offer_token::text
            WHERE wl.offered_from_visit_id = %s
              AND wl.status = 'accepted_promoted'
              AND (
                  (
                      mir.response_payload->'_release_meta'->>'source_visit_id' = %s
                      AND mir.response_payload->'_release_meta'->>'source_version' = %s
                      AND mir.response_payload->'_release_meta'->>'release_key' = %s
                  )
                  OR (
                      mir.response_payload->'_release_meta' IS NULL
                      AND wl.offered_technician_id = %s
                      AND wl.offered_slot_range = %s
                  )
              )
            LIMIT 1
            """,
            (
                source_visit_id,
                source_visit_str,
                source_version_str,
                release_key,
                technician_id,
                slot_range,
            ),
        )
        return await cur.fetchone() is not None

    async def _read_committed_idempotency_winner(
        self,
        *,
        operation_type: str,
        idempotency_key: str,
        fingerprint: str,
    ) -> StoredResult:
        async def _op(_conn: Any, cur: psycopg.AsyncCursor[dict[str, Any]]) -> StoredResult:
            winner = await self._check_idempotency(
                cur,
                operation_type=operation_type,
                idempotency_key=idempotency_key,
                fingerprint=fingerprint,
            )
            if winner is None:
                raise PersistenceUnavailableError("Committed idempotency winner not found")
            return winner

        return await self._run_tx(_op)

    async def _lock_visit_bundle(
        self,
        cur: psycopg.AsyncCursor[dict[str, Any]],
        visit_id: uuid.UUID,
        *,
        for_share: bool = False,
    ) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
        """Lock customer -> visit -> final_schedule in strict canonical order (M03, H02)."""
        lock_clause = "FOR SHARE" if for_share else "FOR UPDATE"
        await cur.execute("SELECT customer_id FROM visits WHERE visit_id = %s", (visit_id,))
        lookup = await cur.fetchone()
        if lookup is None:
            raise UnknownTargetError(f"Visit {visit_id} not found")
        customer_id = lookup["customer_id"]

        await cur.execute(
            f"SELECT * FROM customers WHERE customer_id = %s {lock_clause}",
            (customer_id,),
        )
        customer = await cur.fetchone()
        if customer is None:
            raise UnknownTargetError(f"Customer {customer_id} not found")

        await cur.execute(
            f"SELECT * FROM visits WHERE visit_id = %s {lock_clause}",
            (visit_id,),
        )
        visit = await cur.fetchone()
        if visit is None or visit["customer_id"] != customer["customer_id"]:
            raise UnknownTargetError(f"Visit {visit_id} disappeared or mismatched customer")

        await cur.execute(
            f"SELECT * FROM final_schedule WHERE visit_id = %s {lock_clause}",
            (visit_id,),
        )
        schedule = await cur.fetchone()
        if schedule is None:
            raise InvalidTransitionError(f"Visit {visit_id} is missing its paired final_schedule row")

        return customer, visit, schedule

    async def _require_active_technician(
        self,
        cur: psycopg.AsyncCursor[dict[str, Any]],
        technician_id: uuid.UUID,
    ) -> None:
        """Verify target technician exists and is active under FOR SHARE lock (V24-F7)."""
        await cur.execute(
            "SELECT active FROM technicians WHERE technician_id = %s FOR SHARE",
            (technician_id,),
        )
        tech = await cur.fetchone()
        if tech is None:
            raise UnknownTargetError(f"Technician {technician_id} not found")
        if not tech["active"]:
            raise InvalidTransitionError(f"Technician {technician_id} is inactive")

    async def _fetch_active_ticket_id(
        self,
        cur: psycopg.AsyncCursor[dict[str, Any]],
        visit_id: uuid.UUID,
    ) -> uuid.UUID | None:
        await cur.execute(
            """
            SELECT escalation_id
            FROM human_escalations
            WHERE visit_id = %s AND status IN ('open', 'in_review')
            ORDER BY created_at DESC
            LIMIT 1
            """,
            (visit_id,),
        )
        row = await cur.fetchone()
        return row["escalation_id"] if row is not None else None

    async def _update_visit_and_schedule_pair(
        self,
        cur: psycopg.AsyncCursor[dict[str, Any]],
        *,
        visit_id: uuid.UUID,
        expected_version: int,
        technician_id: uuid.UUID,
        service_date: date,
        slot_range: Range[datetime],
        target_status: BookingStatus,
        decision_reason: str,
        correlation_id: uuid.UUID,
        idempotency_key: str,
        appliance_problem: str | None = None,
        address_landmark: str | None = None,
    ) -> int:
        """Single atomic paired update for visits + final_schedule with rowcount == 1 checks (H02)."""
        slot_state, is_dispatchable = BOOKING_STATUS_TO_SLOT_STATE[target_status]
        now_utc = self._clock.now_utc()

        await cur.execute(
            """
            UPDATE visits
            SET technician_id = %s,
                service_date = %s,
                slot_range = %s,
                booking_status = %s,
                appliance_problem = COALESCE(%s, appliance_problem),
                address_landmark = COALESCE(%s, address_landmark),
                correlation_id = %s,
                version = version + 1,
                updated_at = %s
            WHERE visit_id = %s AND version = %s
            RETURNING version
            """,
            (
                technician_id,
                service_date,
                slot_range,
                target_status.value,
                appliance_problem,
                address_landmark,
                correlation_id,
                now_utc,
                visit_id,
                expected_version,
            ),
        )
        row = await cur.fetchone()
        if cur.rowcount != 1 or row is None:
            raise StaleVersionError(
                f"Expected version {expected_version} for visit {visit_id} did not match"
            )
        new_version = int(row["version"])

        await cur.execute(
            """
            UPDATE final_schedule
            SET technician_id = %s,
                service_date = %s,
                slot_range = %s,
                booking_status = %s,
                slot_state = %s,
                is_dispatchable = %s,
                decision_reason = %s,
                correlation_id = %s,
                last_idempotency_key = %s,
                updated_at = %s
            WHERE visit_id = %s
            """,
            (
                technician_id,
                service_date,
                slot_range,
                target_status.value,
                slot_state.value,
                is_dispatchable,
                decision_reason,
                correlation_id,
                idempotency_key,
                now_utc,
                visit_id,
            ),
        )
        if cur.rowcount != 1:
            raise InvalidTransitionError(f"Paired final_schedule row missing for visit {visit_id}")
        return new_version

    async def _expire_customer_waitlist_rows(
        self,
        cur: psycopg.AsyncCursor[dict[str, Any]],
        customer_id: uuid.UUID,
    ) -> int:
        """Expire all open/offered waitlist rows for a customer opting into DNC (H06)."""
        now_utc = self._clock.now_utc()
        await cur.execute(
            """
            SELECT waitlist_id
            FROM waiting_list
            WHERE customer_id = %s AND status IN ('waiting', 'offered')
            ORDER BY waitlist_id
            FOR UPDATE
            """,
            (customer_id,),
        )
        rows = await cur.fetchall()
        if not rows:
            return 0
        await cur.execute(
            """
            UPDATE waiting_list
            SET status = 'expired',
                mock_customer_accepted = FALSE,
                accepted_offer_token = NULL,
                mock_accepted_at = NULL,
                updated_at = %s
            WHERE customer_id = %s AND status IN ('waiting', 'offered')
            """,
            (now_utc, customer_id),
        )
        return cur.rowcount

    # ------------------------------------------------------------------
    # Public Repository Protocol (IMPLEMENTATION-CONTRACTS.md v2.0)
    # ------------------------------------------------------------------

    async def lookup(
        self,
        operation_type: str,
        key: str,
        fingerprint: str,
    ) -> StoredResult | None:
        """Read-only lookup of a committed operation outcome by key and fingerprint."""

        async def _op(_conn: Any, cur: psycopg.AsyncCursor[dict[str, Any]]) -> StoredResult | None:
            return await self._check_idempotency(
                cur,
                operation_type=operation_type,
                idempotency_key=key,
                fingerprint=fingerprint,
            )

        return await self._run_tx(_op)

    async def schedule(self, day: date) -> list[ScheduleRow]:
        """Run exact tomorrow.sql query with Psycopg 3 bound parameter (M03)."""

        async def _op(_conn: Any, cur: psycopg.AsyncCursor[dict[str, Any]]) -> list[ScheduleRow]:
            await cur.execute(_TOMORROW_SQL, {"tomorrow_date": day})
            rows = await cur.fetchall()
            result: list[ScheduleRow] = []
            for r in rows:
                start_ist = r["start_ist"].replace(tzinfo=IST)
                end_ist = r["end_ist"].replace(tzinfo=IST)
                result.append(
                    ScheduleRow(
                        technician_id=r["technician_id"],
                        technician_name=r["technician_name"],
                        visit_id=r["visit_id"],
                        customer_id=r["customer_id"],
                        customer_name=r["customer_name"],
                        appliance_type=r["appliance_type"],
                        start_ist=start_ist,
                        end_ist=end_ist,
                        slot_start_ist=r["slot_start_ist"],
                        slot_end_ist=r["slot_end_ist"],
                        booking_status=BookingStatus(r["booking_status"]),
                        slot_state=SlotState(r["slot_state"]),
                        is_dispatchable=bool(r["is_dispatchable"]),
                        decision_reason=r["decision_reason"],
                        version=int(r["version"]),
                    )
                )
            return result

        return await self._run_tx(_op)

    async def start(self, attempt: Attempt) -> Snapshot:
        """Bind a new simulated call to a trusted visit under lock (02-POSTGRESQL.md §6)."""
        fingerprint = compute_request_fingerprint(
            "call_start",
            attempt.visit_id,
            {"visit_id": str(attempt.visit_id), "expected_version": attempt.expected_version},
        )

        async def _op(_conn: Any, cur: psycopg.AsyncCursor[dict[str, Any]]) -> Snapshot:
            await cur.execute(
                """
                SELECT request_fingerprint, response_payload
                FROM mutation_idempotency_records
                WHERE operation_type = 'call_start' AND idempotency_key = %s
                """,
                (attempt.request_key,),
            )
            existing = await cur.fetchone()
            if existing is not None:
                if existing["request_fingerprint"] != fingerprint:
                    raise IdempotencyConflictError("call_start idempotency key payload mismatch")
                return _deserialize_snapshot(existing["response_payload"])

            customer, visit, _schedule = await self._lock_visit_bundle(cur, attempt.visit_id)
            await cur.execute(
                """
                SELECT request_fingerprint, response_payload
                FROM mutation_idempotency_records
                WHERE operation_type = 'call_start' AND idempotency_key = %s
                """,
                (attempt.request_key,),
            )
            existing_after_lock = await cur.fetchone()
            if existing_after_lock is not None:
                if existing_after_lock["request_fingerprint"] != fingerprint:
                    raise IdempotencyConflictError("call_start idempotency key payload mismatch")
                return _deserialize_snapshot(existing_after_lock["response_payload"])

            if int(visit["version"]) != attempt.expected_version:
                raise StaleVersionError(
                    f"Visit version is {visit['version']}, expected {attempt.expected_version}"
                )

            call_id = uuid.uuid4()
            correlation_id = uuid.uuid4()
            thread_id = f"visit:{visit['visit_id']}:call:{call_id}"
            active_ticket = await self._fetch_active_ticket_id(cur, visit["visit_id"])
            snapshot = Snapshot(
                identity=Identity(
                    visit_id=visit["visit_id"],
                    customer_id=customer["customer_id"],
                    call_id=call_id,
                    correlation_id=correlation_id,
                    thread_id=thread_id,
                    service_date=visit["service_date"],
                ),
                version=int(visit["version"]),
                booking_status=BookingStatus(visit["booking_status"]),
                slot=_slot_from_range(visit["technician_id"], visit["slot_range"]),
                do_not_call=bool(customer["do_not_call"]),
                language=Language(customer["preferred_language"]),
                appliance_type=visit["appliance_type"],
                active_ticket=active_ticket,
            )
            await cur.execute(
                """
                INSERT INTO mutation_idempotency_records (
                    operation_type, idempotency_key, target_visit_id,
                    request_fingerprint, outcome_status, response_payload
                )
                VALUES ('call_start', %s, %s, %s, 'started', %s::jsonb)
                """,
                (
                    attempt.request_key,
                    visit["visit_id"],
                    fingerprint,
                    snapshot.model_dump_json(),
                ),
            )
            return snapshot

        try:
            return await self._run_tx(_op)
        except pg_errors.UniqueViolation as exc:
            if getattr(exc.diag, "constraint_name", "") == "mutation_idempotency_records_pkey":
                async def _read_winner(
                    _conn: Any, cur: psycopg.AsyncCursor[dict[str, Any]]
                ) -> Snapshot:
                    await cur.execute(
                        """
                        SELECT request_fingerprint, response_payload
                        FROM mutation_idempotency_records
                        WHERE operation_type = 'call_start' AND idempotency_key = %s
                        """,
                        (attempt.request_key,),
                    )
                    row = await cur.fetchone()
                    if row is None:
                        raise PersistenceUnavailableError("Committed call_start winner not found")
                    if row["request_fingerprint"] != fingerprint:
                        raise IdempotencyConflictError("call_start idempotency key payload mismatch")
                    return _deserialize_snapshot(row["response_payload"])

                return await self._run_tx(_read_winner)
            raise

    async def load(self, call_id: uuid.UUID) -> Snapshot:
        """Restore live committed Snapshot for a bound call_id (02-POSTGRESQL.md §6)."""

        async def _op(_conn: Any, cur: psycopg.AsyncCursor[dict[str, Any]]) -> Snapshot:
            await cur.execute(
                """
                SELECT response_payload
                FROM mutation_idempotency_records
                WHERE operation_type = 'call_start'
                  AND response_payload->'identity'->>'call_id' = %s
                LIMIT 1
                """,
                (str(call_id),),
            )
            start_rec = await cur.fetchone()
            visit_id: uuid.UUID | None = None
            correlation_id: uuid.UUID | None = None
            thread_id: str | None = None

            if start_rec is not None:
                ident = start_rec["response_payload"]["identity"]
                visit_id = uuid.UUID(ident["visit_id"])
                correlation_id = uuid.UUID(ident["correlation_id"])
                thread_id = ident["thread_id"]
            else:
                await cur.execute(
                    """
                    SELECT visit_id, correlation_id
                    FROM call_responses
                    WHERE call_id = %s
                    ORDER BY created_at ASC, response_id ASC
                    LIMIT 1
                    """,
                    (call_id,),
                )
                first_resp = await cur.fetchone()
                if first_resp is not None:
                    visit_id = first_resp["visit_id"]
                    correlation_id = first_resp["correlation_id"]
                    thread_id = f"visit:{visit_id}:call:{call_id}"

            if visit_id is None or correlation_id is None or thread_id is None:
                raise UnknownTargetError(f"Call {call_id} not found")

            customer, visit, _schedule = await self._lock_visit_bundle(
                cur, visit_id, for_share=True
            )
            active_ticket = await self._fetch_active_ticket_id(cur, visit_id)
            return Snapshot(
                identity=Identity(
                    visit_id=visit["visit_id"],
                    customer_id=customer["customer_id"],
                    call_id=call_id,
                    correlation_id=correlation_id,
                    thread_id=thread_id,
                    service_date=visit["service_date"],
                ),
                version=int(visit["version"]),
                booking_status=BookingStatus(visit["booking_status"]),
                slot=_slot_from_range(visit["technician_id"], visit["slot_range"]),
                do_not_call=bool(customer["do_not_call"]),
                language=Language(customer["preferred_language"]),
                appliance_type=visit["appliance_type"],
                active_ticket=active_ticket,
            )

        return await self._run_tx(_op)

    async def record_response(
        self,
        identity: Identity,
        turn: Turn,
        outcome: str | CallOutcome,
        reply: str,
        key: str,
    ) -> None:
        """Append immutable keypad/silence call_responses event deriving customer_id from locked visit (M02)."""
        if turn.call_id != identity.call_id:
            raise InvalidTransitionError("Turn call_id does not match trusted Identity.call_id")
        if identity.thread_id != f"visit:{identity.visit_id}:call:{identity.call_id}":
            raise InvalidTransitionError("Identity thread_id does not match visit_id and call_id")
        if turn.kind not in (TurnKind.KEYPAD, TurnKind.SILENCE):
            raise InvalidTransitionError(
                "record_response only records keypad or silence events; text turns belong in audit/ledger"
            )
        outcome_enum = CallOutcome(outcome)
        raw_keypad = turn.value if turn.kind == TurnKind.KEYPAD else None
        fingerprint = compute_request_fingerprint(
            "call_response",
            identity.visit_id,
            {
                "call_id": str(identity.call_id),
                "turn_id": str(turn.turn_id),
                "raw_keypad": raw_keypad,
                "outcome": outcome_enum.value,
                "reply_message": reply,
            },
        )

        async def _op(_conn: Any, cur: psycopg.AsyncCursor[dict[str, Any]]) -> None:
            await cur.execute(
                """
                SELECT request_fingerprint
                FROM mutation_idempotency_records
                WHERE operation_type = 'call_response' AND idempotency_key = %s
                """,
                (key,),
            )
            existing = await cur.fetchone()
            if existing is not None:
                if existing["request_fingerprint"] != fingerprint:
                    raise IdempotencyConflictError("call_response idempotency key payload mismatch")
                return

            customer, visit, _schedule = await self._lock_visit_bundle(cur, identity.visit_id)
            await cur.execute(
                """
                SELECT request_fingerprint
                FROM mutation_idempotency_records
                WHERE operation_type = 'call_response' AND idempotency_key = %s
                """,
                (key,),
            )
            existing_after_lock = await cur.fetchone()
            if existing_after_lock is not None:
                if existing_after_lock["request_fingerprint"] != fingerprint:
                    raise IdempotencyConflictError("call_response idempotency key payload mismatch")
                return

            if identity.customer_id != customer["customer_id"]:
                raise InvalidTransitionError("Mismatched customer_id for target visit")

            await cur.execute(
                """
                SELECT target_visit_id
                FROM mutation_idempotency_records
                WHERE operation_type = 'call_start'
                  AND response_payload->'identity'->>'call_id' = %s
                LIMIT 1
                """,
                (str(identity.call_id),),
            )
            bound_start = await cur.fetchone()
            if bound_start is not None and bound_start["target_visit_id"] != visit["visit_id"]:
                raise InvalidTransitionError("call_id is bound to a different visit")
            await cur.execute(
                """
                SELECT visit_id
                FROM call_responses
                WHERE call_id = %s
                LIMIT 1
                """,
                (identity.call_id,),
            )
            bound_resp = await cur.fetchone()
            if bound_resp is not None and bound_resp["visit_id"] != visit["visit_id"]:
                raise InvalidTransitionError("call_id already recorded responses for a different visit")

            await self._lock_call_audit_scope(cur, identity.call_id, shared=False)

            await cur.execute(
                """
                INSERT INTO call_responses (
                    call_id, visit_id, customer_id, raw_keypad, outcome,
                    reply_message, correlation_id, idempotency_key
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING response_id, created_at
                """,
                (
                    identity.call_id,
                    visit["visit_id"],
                    customer["customer_id"],
                    raw_keypad,
                    outcome_enum.value,
                    reply,
                    identity.correlation_id,
                    key,
                ),
            )
            inserted = await cur.fetchone()
            assert inserted is not None
            payload = {
                "response_id": str(inserted["response_id"]),
                "call_id": str(identity.call_id),
                "turn_id": str(turn.turn_id),
                "visit_id": str(visit["visit_id"]),
                "customer_id": str(customer["customer_id"]),
                "outcome": outcome_enum.value,
                "raw_keypad": raw_keypad,
                "reply_message": reply,
                "correlation_id": str(identity.correlation_id),
                "created_at": inserted["created_at"].astimezone(UTC).isoformat(),
            }
            await cur.execute(
                """
                INSERT INTO mutation_idempotency_records (
                    operation_type, idempotency_key, target_visit_id,
                    request_fingerprint, outcome_status, response_payload
                )
                VALUES ('call_response', %s, %s, %s, 'recorded', %s::jsonb)
                """,
                (key, visit["visit_id"], fingerprint, json.dumps(payload)),
            )

        try:
            await self._run_tx(_op)
        except pg_errors.UniqueViolation as exc:
            if getattr(exc.diag, "constraint_name", "") in (
                "mutation_idempotency_records_pkey",
                "call_responses_idempotency_key_key",
            ):
                async def _verify_winner(
                    _conn: Any, cur: psycopg.AsyncCursor[dict[str, Any]]
                ) -> None:
                    await cur.execute(
                        """
                        SELECT request_fingerprint
                        FROM mutation_idempotency_records
                        WHERE operation_type = 'call_response' AND idempotency_key = %s
                        """,
                        (key,),
                    )
                    row = await cur.fetchone()
                    if row is None:
                        raise PersistenceUnavailableError("Committed call_response winner not found")
                    if row["request_fingerprint"] != fingerprint:
                        raise IdempotencyConflictError("call_response idempotency key payload mismatch")

                await self._run_tx(_verify_winner)
                return
            raise

    async def available(
        self,
        day: date,
        start: datetime,
        end: datetime,
        exclude_visit: uuid.UUID | None = None,
    ) -> list[Slot]:
        """Read-only availability query returning concrete Slot objects for free active technicians."""
        validate_ist_interval(day, start, end, require_one_hour=True)
        target_range = Range(start, end, "[)")
        start_ist = start.astimezone(IST)
        end_ist = end.astimezone(IST)

        async def _op(_conn: Any, cur: psycopg.AsyncCursor[dict[str, Any]]) -> list[Slot]:
            await cur.execute(
                """
                SELECT t.technician_id
                FROM technicians t
                WHERE t.active = TRUE
                  AND NOT EXISTS (
                      SELECT 1
                      FROM final_schedule fs
                      WHERE fs.technician_id = t.technician_id
                        AND fs.service_date = %s
                        AND fs.slot_state IN ('reserved', 'dispatchable')
                        AND fs.slot_range && %s
                        AND (%s::uuid IS NULL OR fs.visit_id <> %s::uuid)
                  )
                ORDER BY t.technician_id ASC
                """,
                (day, target_range, exclude_visit, exclude_visit),
            )
            return [
                Slot(technician_id=row["technician_id"], start=start_ist, end=end_ist)
                for row in await cur.fetchall()
            ]

        return await self._run_tx(_op)

    async def queue(self, day: date, slot: Slot) -> list[QueueEntry]:
        """List eligible waiting-list candidates ordered by priority_rank, created_at, waitlist_id."""
        target_range = Range(slot.start, slot.end, "[)")

        async def _op(_conn: Any, cur: psycopg.AsyncCursor[dict[str, Any]]) -> list[QueueEntry]:
            await cur.execute(
                """
                SELECT wl.*
                FROM waiting_list wl
                JOIN customers c ON c.customer_id = wl.customer_id
                WHERE wl.service_date = %s
                  AND wl.status = 'waiting'
                  AND c.do_not_call = FALSE
                  AND wl.preferred_slot_range @> %s
                  AND NOT EXISTS (
                      SELECT 1
                      FROM final_schedule fs
                      WHERE fs.customer_id = wl.customer_id
                        AND fs.service_date = %s
                        AND fs.slot_state IN ('reserved', 'dispatchable')
                        AND fs.slot_range && %s
                  )
                ORDER BY wl.priority_rank ASC, wl.created_at ASC, wl.waitlist_id ASC
                """,
                (day, target_range, day, target_range),
            )
            return [_queue_entry_from_row(r) for r in await cur.fetchall()]

        return await self._run_tx(_op)

    async def load_offer(self, waitlist_id: uuid.UUID) -> QueueEntry:
        """Load a specific waiting_list row including active offer metadata (IMPLEMENTATION-CONTRACTS.md)."""

        async def _op(_conn: Any, cur: psycopg.AsyncCursor[dict[str, Any]]) -> QueueEntry:
            await cur.execute(
                "SELECT * FROM waiting_list WHERE waitlist_id = %s",
                (waitlist_id,),
            )
            row = await cur.fetchone()
            if row is None:
                raise UnknownTargetError(f"Waitlist entry {waitlist_id} not found")
            return _queue_entry_from_row(row)

        return await self._run_tx(_op)

    async def load_ticket(self, ticket: uuid.UUID) -> Ticket:
        """Load a human escalation ticket with its authoritative Identity and visit version."""

        async def _op(_conn: Any, cur: psycopg.AsyncCursor[dict[str, Any]]) -> Ticket:
            await cur.execute(
                """
                SELECT h.*, v.service_date, v.version
                FROM human_escalations h
                JOIN visits v ON v.visit_id = h.visit_id
                WHERE h.escalation_id = %s
                """,
                (ticket,),
            )
            row = await cur.fetchone()
            if row is None:
                raise UnknownTargetError(f"Escalation ticket {ticket} not found")
            call_id = _extract_call_id_from_thread(row["thread_id"])
            return Ticket(
                escalation_id=row["escalation_id"],
                identity=Identity(
                    visit_id=row["visit_id"],
                    customer_id=row["customer_id"],
                    call_id=call_id,
                    correlation_id=row["correlation_id"],
                    thread_id=row["thread_id"],
                    service_date=row["service_date"],
                ),
                thread_id=row["thread_id"],
                reason_code=EscalationReasonCode(row["reason_code"]),
                priority=Priority(row["priority"]),
                status=EscalationStatus(row["status"]),
                version=int(row["version"]),
            )

        return await self._run_tx(_op)

    async def audit_snapshot(self, call_id: uuid.UUID) -> AuditSnapshot:
        """Build a typed, committed AuditSnapshot from PostgreSQL state for MongoDB audit writes (03-MONGODB.md §6)."""

        async def _op(_conn: Any, cur: psycopg.AsyncCursor[dict[str, Any]]) -> AuditSnapshot:
            await cur.execute(
                """
                SELECT created_at, response_payload
                FROM mutation_idempotency_records
                WHERE operation_type = 'call_start'
                  AND response_payload->'identity'->>'call_id' = %s
                LIMIT 1
                """,
                (str(call_id),),
            )
            start_rec = await cur.fetchone()
            if start_rec is None:
                raise UnknownTargetError(f"Call {call_id} not found")

            ident = start_rec["response_payload"]["identity"]
            visit_id = uuid.UUID(ident["visit_id"])
            correlation_id = uuid.UUID(ident["correlation_id"])
            thread_id = ident["thread_id"]
            call_created_at = start_rec["created_at"].astimezone(UTC)

            customer, visit, _schedule = await self._lock_visit_bundle(
                cur, visit_id, for_share=True
            )
            await self._lock_call_audit_scope(cur, call_id, shared=True)

            responses, esc_rows, mutations = await self._fetch_call_audit_events(
                cur,
                visit_id=visit_id,
                call_id=call_id,
                correlation_id=correlation_id,
                thread_id=thread_id,
                call_created_at=call_created_at,
            )
            esc = esc_rows[-1] if esc_rows else None

            transcript: list[TranscriptEntry] = []
            for resp in responses:
                ts = resp["created_at"].astimezone(UTC)
                transcript.append(
                    TranscriptEntry(
                        turn_id=str(resp["response_id"]),
                        speaker="customer",
                        language=customer["preferred_language"],
                        keypad=resp["raw_keypad"],
                        text=None,
                        instant=ts,
                    )
                )
                transcript.append(
                    TranscriptEntry(
                        turn_id=f"{resp['response_id']}:reply",
                        speaker="calling_agent",
                        language=customer["preferred_language"],
                        text=resp["reply_message"],
                        keypad=None,
                        instant=ts,
                    )
                )

            decision_history: list[DecisionHistoryEntry] = []
            latest_action = "RETAIN_UNCONFIRMED"
            for idx, m in enumerate(mutations, start=1):
                dec = m["response_payload"].get("decision") if isinstance(m["response_payload"], dict) else None
                if isinstance(dec, dict):
                    latest_action = str(dec.get("action", latest_action))
                    decision_history.append(
                        DecisionHistoryEntry(
                            event_id=str(idx),
                            action=latest_action,
                            reason=_sanitize_one_line_reason(
                                str(dec.get("reason", "")),
                                fallback="Operational decision recorded.",
                            ),
                            instant=m["created_at"].astimezone(UTC),
                        )
                    )

            hec: HumanEscalationContext | None = None
            sent_to_human = False
            if esc is not None:
                sent_to_human = True
                hec = HumanEscalationContext(
                    escalation_id=esc["escalation_id"],
                    thread_id=esc["thread_id"],
                    reason_code=esc["reason_code"],
                    priority=esc["priority"],
                    status=esc["status"],
                    resolution_action=esc["resolution_action"],
                    resolved_at=(
                        esc["resolved_at"].astimezone(UTC) if esc["resolved_at"] is not None else None
                    ),
                )

            start_dnc = bool(start_rec["response_payload"].get("do_not_call", False))
            resp_dnc = any(
                str(r["outcome"]) == CallOutcome.SUPPRESSED_DNC.value for r in responses
            )
            mut_dnc = any(
                d.action == Action.MARK_DO_NOT_CALL.value for d in decision_history
            ) or any(
                isinstance(m["response_payload"], dict)
                and isinstance(m["response_payload"].get("_audit_meta"), dict)
                and bool(m["response_payload"]["_audit_meta"].get("opt_out", False))
                for m in mutations
            )
            call_do_not_call = start_dnc or resp_dnc or mut_dnc

            latest_resp_is_newer_dnc = (
                bool(responses)
                and str(responses[-1]["outcome"]) == CallOutcome.SUPPRESSED_DNC.value
                and (
                    not decision_history
                    or responses[-1]["created_at"].astimezone(UTC) > decision_history[-1].instant
                )
            )

            if latest_resp_is_newer_dnc:
                latest_action = "SUPPRESSED_DNC"
                one_line_reason = _sanitize_one_line_reason(
                    str(responses[-1]["reply_message"]),
                    fallback="Call suppressed due to persistent Do-Not-Call preference.",
                )
            elif decision_history:
                latest_action = decision_history[-1].action
                one_line_reason = decision_history[-1].reason
            elif responses:
                last_outcome = str(responses[-1]["outcome"])
                if last_outcome == CallOutcome.SUPPRESSED_DNC.value:
                    latest_action = "SUPPRESSED_DNC"
                elif last_outcome == CallOutcome.INVALID_KEYPAD.value:
                    latest_action = Action.REQUEST_CLARIFICATION.value
                else:
                    latest_action = Action.RETAIN_UNCONFIRMED.value
                one_line_reason = _sanitize_one_line_reason(
                    str(responses[-1]["reply_message"]),
                    fallback=f"Call outcome recorded: {last_outcome}.",
                )
            elif call_do_not_call:
                latest_action = "SUPPRESSED_DNC"
                one_line_reason = "Call suppressed due to persistent Do-Not-Call preference."
            else:
                one_line_reason = "Call started; awaiting customer input."

            resolved_esc_count = sum(1 for r in esc_rows if r["resolved_at"] is not None)
            audit_revision = max(
                1,
                1 + len(responses) + len(mutations) + resolved_esc_count,
            )
            event_times = (
                [call_created_at]
                + [r["created_at"].astimezone(UTC) for r in responses]
                + [m["created_at"].astimezone(UTC) for m in mutations]
                + [r["created_at"].astimezone(UTC) for r in esc_rows]
                + [
                    r["resolved_at"].astimezone(UTC)
                    for r in esc_rows
                    if r["resolved_at"] is not None
                ]
            )
            updated_at = max(event_times)

            return AuditSnapshot(
                audit_revision=audit_revision,
                correlation_id=correlation_id,
                call_id=call_id,
                visit_id=visit["visit_id"],
                customer_id=customer["customer_id"],
                service_date=visit["service_date"],
                timezone="Asia/Kolkata",
                transcript=transcript,
                extracted_json=None,
                llm_invoked=False,
                extraction_source="deterministic",
                rag_evidence=[],
                rag_abstained=False,
                trustguard_checks={
                    "do_not_call": call_do_not_call,
                    "sent_to_human": sent_to_human,
                },
                agent_decision_log=AgentDecisionLog(
                    action=latest_action,
                    sent_to_human=sent_to_human,
                    one_line_reason=one_line_reason,
                ),
                decision_history=decision_history,
                human_escalation_context=hec,
                created_at=call_created_at,
                updated_at=updated_at,
            )

        return await self._run_tx(_op)

    async def apply(self, command: CommandData) -> StoredResult:
        """Apply a non-escalation, non-human operational mutation atomically with durable idempotency (D22)."""
        proposal = command.proposal
        if proposal.action == Action.ESCALATE_HUMAN:
            raise InvalidTransitionError("Use prepare_escalation() for ESCALATE_HUMAN")
        if proposal.source == ProposalSource.HUMAN:
            raise InvalidTransitionError("Use consume() for human escalation resolutions")

        fingerprint = command.request_fingerprint

        async def _op(
            conn: psycopg.AsyncConnection[dict[str, Any]],
            cur: psycopg.AsyncCursor[dict[str, Any]],
        ) -> StoredResult:
            replayed = await self._check_idempotency(
                cur,
                operation_type=command.operation_type,
                idempotency_key=command.idempotency_key,
                fingerprint=fingerprint,
            )
            if replayed is not None:
                return replayed

            if proposal.action == Action.OFFER_WAITLIST:
                return await self._apply_offer_waitlist(cur, command, fingerprint)
            if proposal.action == Action.PROMOTE_WAITLIST:
                return await self._apply_promote_waitlist(conn, cur, command, fingerprint)

            customer, visit, _schedule = await self._lock_visit_bundle(cur, command.target_visit_id)
            if proposal.identity.customer_id != customer["customer_id"]:
                raise InvalidTransitionError("Proposal customer_id does not match locked visit")

            replayed_after_lock = await self._check_idempotency(
                cur,
                operation_type=command.operation_type,
                idempotency_key=command.idempotency_key,
                fingerprint=fingerprint,
            )
            if replayed_after_lock is not None:
                return replayed_after_lock

            await self._validate_call_identity(
                cur, proposal.identity, expected_visit_id=visit["visit_id"]
            )

            current_status = BookingStatus(visit["booking_status"])
            old_slot = _slot_from_range(visit["technician_id"], visit["slot_range"])

            if proposal.action == Action.CONFIRM_VISIT:
                if customer["do_not_call"]:
                    raise InvalidTransitionError("Cannot confirm dispatchable visit for DNC customer")
                target_status = BookingStatus.CONFIRMED_DISPATCHABLE
                validate_transition(current_status, target_status)
                new_version = await self._update_visit_and_schedule_pair(
                    cur,
                    visit_id=command.target_visit_id,
                    expected_version=proposal.expected_version,
                    technician_id=visit["technician_id"],
                    service_date=visit["service_date"],
                    slot_range=visit["slot_range"],
                    target_status=target_status,
                    decision_reason=proposal.reason,
                    correlation_id=proposal.identity.correlation_id,
                    idempotency_key=command.idempotency_key,
                    appliance_problem=command.appliance_problem,
                    address_landmark=command.address_landmark,
                )
                audit_revision = await self._compute_call_audit_revision(
                    cur,
                    visit_id=command.target_visit_id,
                    call_id=proposal.identity.call_id,
                    correlation_id=proposal.identity.correlation_id,
                    thread_id=proposal.identity.thread_id,
                )
                result = StoredResult(
                    operation_type=command.operation_type,
                    idempotency_key=command.idempotency_key,
                    replayed=False,
                    outcome_status="confirmed",
                    decision=DecisionResult(
                        action=Action.CONFIRM_VISIT,
                        visit_id=command.target_visit_id,
                        version=new_version,
                        booking_status=target_status,
                        slot=old_slot,
                        dispatchable=True,
                        reason=proposal.reason,
                    ),
                    audit_revision=audit_revision,
                )
                await self._insert_idempotency(
                    cur,
                    operation_type=command.operation_type,
                    idempotency_key=command.idempotency_key,
                    target_visit_id=command.target_visit_id,
                    fingerprint=fingerprint,
                    result=result,
                    call_id=proposal.identity.call_id,
                    correlation_id=proposal.identity.correlation_id,
                    thread_id=proposal.identity.thread_id,
                )
                return result

            if proposal.action in (Action.RETAIN_UNCONFIRMED, Action.REQUEST_CLARIFICATION):
                default_target = (
                    BookingStatus.CLARIFICATION_PENDING
                    if proposal.action == Action.REQUEST_CLARIFICATION
                    else BookingStatus.UNCONFIRMED_NO_ANSWER
                )
                target_status = command.target_status or default_target
                slot_state_for_target, dispatchable_for_target = BOOKING_STATUS_TO_SLOT_STATE[
                    target_status
                ]
                if slot_state_for_target != SlotState.RESERVED or dispatchable_for_target:
                    raise InvalidTransitionError(
                        f"{proposal.action.value} only permits non-dispatchable reserved statuses; got {target_status.value!r}"
                    )
                if proposal.action == Action.REQUEST_CLARIFICATION and target_status not in (
                    BookingStatus.CLARIFICATION_PENDING,
                    BookingStatus.PENDING_CONFIRMATION,
                ):
                    raise InvalidTransitionError(
                        f"REQUEST_CLARIFICATION cannot transition to {target_status.value!r}"
                    )
                validate_transition(current_status, target_status)
                new_version = await self._update_visit_and_schedule_pair(
                    cur,
                    visit_id=command.target_visit_id,
                    expected_version=proposal.expected_version,
                    technician_id=visit["technician_id"],
                    service_date=visit["service_date"],
                    slot_range=visit["slot_range"],
                    target_status=target_status,
                    decision_reason=proposal.reason,
                    correlation_id=proposal.identity.correlation_id,
                    idempotency_key=command.idempotency_key,
                    appliance_problem=command.appliance_problem,
                    address_landmark=command.address_landmark,
                )
                audit_revision = await self._compute_call_audit_revision(
                    cur,
                    visit_id=command.target_visit_id,
                    call_id=proposal.identity.call_id,
                    correlation_id=proposal.identity.correlation_id,
                    thread_id=proposal.identity.thread_id,
                )
                result = StoredResult(
                    operation_type=command.operation_type,
                    idempotency_key=command.idempotency_key,
                    replayed=False,
                    outcome_status="retained",
                    decision=DecisionResult(
                        action=proposal.action,
                        visit_id=command.target_visit_id,
                        version=new_version,
                        booking_status=target_status,
                        slot=old_slot,
                        dispatchable=False,
                        reason=proposal.reason,
                    ),
                    audit_revision=audit_revision,
                )
                await self._insert_idempotency(
                    cur,
                    operation_type=command.operation_type,
                    idempotency_key=command.idempotency_key,
                    target_visit_id=command.target_visit_id,
                    fingerprint=fingerprint,
                    result=result,
                    call_id=proposal.identity.call_id,
                    correlation_id=proposal.identity.correlation_id,
                    thread_id=proposal.identity.thread_id,
                )
                return result

            if proposal.action == Action.CANCEL_VISIT:
                target_status = BookingStatus.CANCELLED
                validate_transition(current_status, target_status)
                new_version = await self._update_visit_and_schedule_pair(
                    cur,
                    visit_id=command.target_visit_id,
                    expected_version=proposal.expected_version,
                    technician_id=visit["technician_id"],
                    service_date=visit["service_date"],
                    slot_range=visit["slot_range"],
                    target_status=target_status,
                    decision_reason=proposal.reason,
                    correlation_id=proposal.identity.correlation_id,
                    idempotency_key=command.idempotency_key,
                )
                audit_revision = await self._compute_call_audit_revision(
                    cur,
                    visit_id=command.target_visit_id,
                    call_id=proposal.identity.call_id,
                    correlation_id=proposal.identity.correlation_id,
                    thread_id=proposal.identity.thread_id,
                )
                result = StoredResult(
                    operation_type=command.operation_type,
                    idempotency_key=command.idempotency_key,
                    replayed=False,
                    outcome_status="cancelled",
                    decision=DecisionResult(
                        action=Action.CANCEL_VISIT,
                        visit_id=command.target_visit_id,
                        version=new_version,
                        booking_status=target_status,
                        slot=old_slot,
                        dispatchable=False,
                        reason=proposal.reason,
                    ),
                    audit_revision=audit_revision,
                    freed_slot=old_slot,
                )
                await self._insert_idempotency(
                    cur,
                    operation_type=command.operation_type,
                    idempotency_key=command.idempotency_key,
                    target_visit_id=command.target_visit_id,
                    fingerprint=fingerprint,
                    result=result,
                    call_id=proposal.identity.call_id,
                    correlation_id=proposal.identity.correlation_id,
                    thread_id=proposal.identity.thread_id,
                )
                return result

            if proposal.action == Action.RESCHEDULE_VISIT:
                if customer["do_not_call"]:
                    raise InvalidTransitionError("Cannot reschedule visit for DNC customer")
                if proposal.slot is None:
                    raise InvalidTransitionError("RESCHEDULE_VISIT requires a target Slot")
                target_status = BookingStatus.RESCHEDULED_DISPATCHABLE
                validate_transition(current_status, target_status)
                new_day = proposal.slot.start.astimezone(IST).date()
                if new_day != visit["service_date"]:
                    raise InvalidTransitionError(
                        f"RESCHEDULE_VISIT must keep trusted service_date {visit['service_date']}; got {new_day}"
                    )
                await self._require_active_technician(cur, proposal.slot.technician_id)
                new_range = Range(proposal.slot.start, proposal.slot.end, "[)")

                try:
                    async with conn.transaction():
                        new_version = await self._update_visit_and_schedule_pair(
                            cur,
                            visit_id=command.target_visit_id,
                            expected_version=proposal.expected_version,
                            technician_id=proposal.slot.technician_id,
                            service_date=new_day,
                            slot_range=new_range,
                            target_status=target_status,
                            decision_reason=proposal.reason,
                            correlation_id=proposal.identity.correlation_id,
                            idempotency_key=command.idempotency_key,
                            appliance_problem=command.appliance_problem,
                            address_landmark=command.address_landmark,
                        )
                except pg_errors.ExclusionViolation as exc:
                    raise SlotConflictError(
                        "Requested technician or customer slot overlaps an existing active booking"
                    ) from exc

                freed = old_slot if _slots_disjoint(old_slot, proposal.slot) else None
                audit_revision = await self._compute_call_audit_revision(
                    cur,
                    visit_id=command.target_visit_id,
                    call_id=proposal.identity.call_id,
                    correlation_id=proposal.identity.correlation_id,
                    thread_id=proposal.identity.thread_id,
                )
                result = StoredResult(
                    operation_type=command.operation_type,
                    idempotency_key=command.idempotency_key,
                    replayed=False,
                    outcome_status="rescheduled",
                    decision=DecisionResult(
                        action=Action.RESCHEDULE_VISIT,
                        visit_id=command.target_visit_id,
                        version=new_version,
                        booking_status=target_status,
                        slot=proposal.slot,
                        dispatchable=True,
                        reason=proposal.reason,
                    ),
                    audit_revision=audit_revision,
                    freed_slot=freed,
                )
                await self._insert_idempotency(
                    cur,
                    operation_type=command.operation_type,
                    idempotency_key=command.idempotency_key,
                    target_visit_id=command.target_visit_id,
                    fingerprint=fingerprint,
                    result=result,
                    call_id=proposal.identity.call_id,
                    correlation_id=proposal.identity.correlation_id,
                    thread_id=proposal.identity.thread_id,
                )
                return result

            if proposal.action == Action.MARK_DO_NOT_CALL:
                now_utc = self._clock.now_utc()
                await cur.execute(
                    """
                    UPDATE customers
                    SET do_not_call = TRUE,
                        do_not_call_at = COALESCE(do_not_call_at, %s),
                        do_not_call_reason = COALESCE(%s, do_not_call_reason, 'Customer opt-out'),
                        updated_at = %s
                    WHERE customer_id = %s
                    """,
                    (now_utc, command.do_not_call_reason, now_utc, customer["customer_id"]),
                )
                await self._expire_customer_waitlist_rows(cur, customer["customer_id"])

                target_status = BookingStatus.DNC_HOLD
                validate_transition(current_status, target_status)
                new_version = await self._update_visit_and_schedule_pair(
                    cur,
                    visit_id=command.target_visit_id,
                    expected_version=proposal.expected_version,
                    technician_id=visit["technician_id"],
                    service_date=visit["service_date"],
                    slot_range=visit["slot_range"],
                    target_status=target_status,
                    decision_reason=proposal.reason,
                    correlation_id=proposal.identity.correlation_id,
                    idempotency_key=command.idempotency_key,
                )
                audit_revision = await self._compute_call_audit_revision(
                    cur,
                    visit_id=command.target_visit_id,
                    call_id=proposal.identity.call_id,
                    correlation_id=proposal.identity.correlation_id,
                    thread_id=proposal.identity.thread_id,
                )
                result = StoredResult(
                    operation_type=command.operation_type,
                    idempotency_key=command.idempotency_key,
                    replayed=False,
                    outcome_status="dnc_recorded",
                    decision=DecisionResult(
                        action=Action.MARK_DO_NOT_CALL,
                        visit_id=command.target_visit_id,
                        version=new_version,
                        booking_status=target_status,
                        slot=old_slot,
                        dispatchable=False,
                        reason=proposal.reason,
                    ),
                    audit_revision=audit_revision,
                )
                await self._insert_idempotency(
                    cur,
                    operation_type=command.operation_type,
                    idempotency_key=command.idempotency_key,
                    target_visit_id=command.target_visit_id,
                    fingerprint=fingerprint,
                    result=result,
                    call_id=proposal.identity.call_id,
                    correlation_id=proposal.identity.correlation_id,
                    thread_id=proposal.identity.thread_id,
                    opt_out=True,
                )
                return result

            raise InvalidTransitionError(f"Unsupported action for apply(): {proposal.action.value}")

        try:
            return await self._run_tx(_op)
        except (OfferExpiredError, SlotConflictError) as exc:
            if (
                proposal.action == Action.PROMOTE_WAITLIST
                and command.waitlist_id is not None
                and command.offer_token is not None
                and getattr(exc, "_expire_offer", False)
            ):
                await self._expire_offer_after_rollback(command.waitlist_id, command.offer_token)
            raise
        except pg_errors.UniqueViolation as exc:
            constraint = getattr(exc.diag, "constraint_name", "")
            if constraint == "mutation_idempotency_records_pkey":
                return await self._read_committed_idempotency_winner(
                    operation_type=command.operation_type,
                    idempotency_key=command.idempotency_key,
                    fingerprint=fingerprint,
                )
            if constraint == "waiting_list_promotion_idempotency_key_key":
                winner = await self.lookup(
                    command.operation_type,
                    command.idempotency_key,
                    fingerprint,
                )
                if winner is not None:
                    return winner
                raise IdempotencyConflictError(
                    f"Promotion idempotency key {command.idempotency_key!r} already used by another promotion"
                ) from exc
            raise

    async def _expire_offer_after_rollback(
        self,
        waitlist_id: uuid.UUID,
        offer_token: uuid.UUID,
    ) -> None:
        """Persist offer expiration in a clean transaction after a failed/raced promotion rolls back."""
        now_utc = self._clock.now_utc()

        async def _op(_conn: Any, cur: psycopg.AsyncCursor[dict[str, Any]]) -> None:
            await cur.execute(
                """
                UPDATE waiting_list
                SET status = 'expired',
                    mock_customer_accepted = FALSE,
                    accepted_offer_token = NULL,
                    mock_accepted_at = NULL,
                    updated_at = %s
                WHERE waitlist_id = %s
                  AND status = 'offered'
                  AND offer_token = %s
                """,
                (now_utc, waitlist_id, offer_token),
            )

        await self._run_tx(_op)

    async def _apply_offer_waitlist(
        self,
        cur: psycopg.AsyncCursor[dict[str, Any]],
        command: CommandData,
        fingerprint: str,
    ) -> StoredResult:
        """Issue an explicit 15-minute offer with transactional expiry continuation & source validation (H03, ADR-009, V24-F5, V24-F8)."""
        proposal = command.proposal
        if proposal.slot is None or command.waitlist_id is None:
            raise InvalidTransitionError(
                "OFFER_WAITLIST requires waitlist_id and freed proposal.slot"
            )
        offer_range = Range(proposal.slot.start, proposal.slot.end, "[)")
        service_day = proposal.slot.start.astimezone(IST).date()
        now_utc = self._clock.now_utc()

        # Lightweight unlocked discovery so we can acquire all locks in strict canonical order:
        # customers (ascending UUID) -> visits -> final_schedule -> waiting_list (ascending UUID).
        await cur.execute(
            "SELECT visit_id, customer_id FROM visits WHERE visit_id = %s",
            (command.target_visit_id,),
        )
        source_lookup = await cur.fetchone()
        if source_lookup is None:
            raise UnknownTargetError(f"Source visit {command.target_visit_id} not found")

        await cur.execute(
            "SELECT waitlist_id, customer_id FROM waiting_list WHERE waitlist_id = %s",
            (command.waitlist_id,),
        )
        wl_lookup = await cur.fetchone()
        if wl_lookup is None:
            raise UnknownTargetError(f"Waitlist entry {command.waitlist_id} not found")

        await cur.execute(
            """
            SELECT waitlist_id, customer_id
            FROM waiting_list
            WHERE offered_technician_id = %s
              AND offered_slot_range && %s
              AND status = 'offered'
            ORDER BY waitlist_id ASC
            """,
            (proposal.slot.technician_id, offer_range),
        )
        competing_lookup = await cur.fetchall()

        write_customer_ids = {wl_lookup["customer_id"]} | {
            r["customer_id"] for r in competing_lookup
        }
        all_customer_ids = sorted(write_customer_ids | {source_lookup["customer_id"]})
        locked_customers: dict[uuid.UUID, dict[str, Any]] = {}
        for cid in all_customer_ids:
            lock_clause = "FOR UPDATE" if cid in write_customer_ids else "FOR SHARE"
            await cur.execute(
                f"SELECT * FROM customers WHERE customer_id = %s {lock_clause}",
                (cid,),
            )
            crow = await cur.fetchone()
            if crow is not None:
                locked_customers[cid] = crow

        customer = locked_customers.get(wl_lookup["customer_id"])
        if customer is None:
            raise UnknownTargetError("Candidate customer not found")

        await cur.execute(
            "SELECT * FROM visits WHERE visit_id = %s FOR SHARE",
            (command.target_visit_id,),
        )
        source_visit = await cur.fetchone()
        if source_visit is None:
            raise UnknownTargetError(f"Source visit {command.target_visit_id} not found")

        await cur.execute(
            "SELECT * FROM final_schedule WHERE visit_id = %s FOR SHARE",
            (command.target_visit_id,),
        )
        source_schedule = await cur.fetchone()
        if source_schedule is None:
            raise InvalidTransitionError(
                f"Source visit {command.target_visit_id} is missing its paired final_schedule row"
            )

        all_wl_ids = sorted({command.waitlist_id} | {r["waitlist_id"] for r in competing_lookup})
        locked_wl: dict[uuid.UUID, dict[str, Any]] = {}
        for wid in all_wl_ids:
            await cur.execute(
                "SELECT * FROM waiting_list WHERE waitlist_id = %s FOR UPDATE",
                (wid,),
            )
            wrow = await cur.fetchone()
            if wrow is not None:
                locked_wl[wid] = wrow

        wl = locked_wl.get(command.waitlist_id)
        if wl is None:
            raise UnknownTargetError(f"Waitlist entry {command.waitlist_id} not found")

        # Post-lock idempotency recheck guarantees concurrent identical retries replay cleanly (H04)
        replayed_after_lock = await self._check_idempotency(
            cur,
            operation_type=command.operation_type,
            idempotency_key=command.idempotency_key,
            fingerprint=fingerprint,
        )
        if replayed_after_lock is not None:
            return replayed_after_lock

        if customer["do_not_call"]:
            raise OfferExpiredError("Cannot offer slot to a Do-Not-Call customer")
        if wl["status"] != "waiting":
            raise OfferExpiredError(f"Waitlist entry is not in 'waiting' status ({wl['status']})")
        if wl["service_date"] != service_day:
            raise OfferExpiredError("Offered slot date does not match waitlist service_date")
        if not _range_contains(wl["preferred_slot_range"], offer_range):
            raise OfferExpiredError("Offered slot falls outside candidate's preferred_slot_range")

        # V24-F8: Validate source visit identity, version, status, and freed-slot authorization
        if source_visit["customer_id"] != proposal.identity.customer_id:
            raise InvalidTransitionError("Proposal customer_id does not match source visit")
        await self._validate_call_identity(
            cur, proposal.identity, expected_visit_id=source_visit["visit_id"]
        )
        source_status_str = str(source_visit["booking_status"])
        if source_status_str not in ("cancelled", "rescheduled_dispatchable"):
            raise InvalidTransitionError(
                f"Source visit {command.target_visit_id} in status {source_status_str!r} cannot authorize a waiting-list offer"
            )
        source_version = int(source_visit["version"])
        release_key = str(source_schedule["last_idempotency_key"])
        if source_version != proposal.expected_version:
            raise StaleVersionError(
                f"Expected version {proposal.expected_version} for source visit {command.target_visit_id} did not match current version {source_version}"
            )
        if source_visit["service_date"] != service_day:
            raise InvalidTransitionError("Offered slot date does not match source visit service_date")
        if source_status_str == "cancelled":
            if (
                source_visit["technician_id"] != proposal.slot.technician_id
                or source_visit["slot_range"] != offer_range
            ):
                raise InvalidTransitionError(
                    "Offered slot does not match the slot freed by the cancelled source visit"
                )
        else:
            await cur.execute(
                """
                SELECT response_payload
                FROM mutation_idempotency_records
                WHERE target_visit_id = %s
                  AND idempotency_key = %s
                  AND response_payload->'decision'->>'action' = 'RESCHEDULE_VISIT'
                  AND response_payload->'decision'->>'version' = %s
                LIMIT 1
                """,
                (source_visit["visit_id"], release_key, str(source_version)),
            )
            src_ledger = await cur.fetchone()
            freed_raw = (
                src_ledger["response_payload"].get("freed_slot")
                if src_ledger is not None and isinstance(src_ledger["response_payload"], dict)
                else None
            )
            if not isinstance(freed_raw, dict):
                raise InvalidTransitionError(
                    "Rescheduled source visit did not authorize a disjoint freed slot"
                )
            authorized_slot = Slot.model_validate_json(json.dumps(freed_raw))
            if not _slots_equal(authorized_slot, proposal.slot):
                raise InvalidTransitionError(
                    "Offered slot does not match the slot freed by the rescheduled source visit"
                )

        await self._require_active_technician(cur, proposal.slot.technician_id)

        # Verify freed slot is still open (no active reserved/dispatchable overlap)
        await cur.execute(
            """
            SELECT 1 FROM final_schedule
            WHERE technician_id = %s
              AND service_date = %s
              AND slot_state IN ('reserved', 'dispatchable')
              AND slot_range && %s
            """,
            (proposal.slot.technician_id, service_day, offer_range),
        )
        if await cur.fetchone() is not None:
            raise SlotConflictError("Freed slot is no longer available to offer")

        # V24-F8 / OBS-5: Reject only when THIS committed release event was already promoted
        if await self._is_release_event_promoted(
            cur,
            source_visit_id=source_visit["visit_id"],
            source_version=source_version,
            release_key=release_key,
            technician_id=proposal.slot.technician_id,
            slot_range=offer_range,
        ):
            raise InvalidTransitionError(
                f"Source visit {command.target_visit_id} freed slot has already been promoted"
            )

        await cur.execute(
            """
            SELECT 1 FROM final_schedule
            WHERE customer_id = %s
              AND service_date = %s
              AND slot_state IN ('reserved', 'dispatchable')
              AND slot_range && %s
            """,
            (customer["customer_id"], service_day, offer_range),
        )
        if await cur.fetchone() is not None:
            raise OfferExpiredError("Candidate customer already has an active overlapping visit")

        # V24-F5 / OBS-5: Transactionally expire unanswered expired or superseded-release offers
        await cur.execute(
            """
            SELECT waitlist_id, offered_from_visit_id, offer_token, expires_at
            FROM waiting_list
            WHERE offered_technician_id = %s
              AND offered_slot_range && %s
              AND status = 'offered'
            ORDER BY waitlist_id ASC
            """,
            (proposal.slot.technician_id, offer_range),
        )
        live_competing = await cur.fetchall()
        expired_offer_ids: list[uuid.UUID] = []
        superseded_offer_tokens: list[tuple[uuid.UUID, uuid.UUID]] = []
        for comp in live_competing:
            if comp["expires_at"] is not None and comp["expires_at"] <= now_utc:
                if comp["waitlist_id"] not in locked_wl:
                    raise _CanonicalRelockRetry(
                        "Competing expired offer appeared after discovery; re-locking in canonical order"
                    )
                expired_offer_ids.append(comp["waitlist_id"])
                continue

            is_superseded = False
            if (
                comp["offered_from_visit_id"] == source_visit["visit_id"]
                and comp["offer_token"] is not None
            ):
                comp_meta = await self._fetch_offer_release_meta(cur, comp["offer_token"])
                if comp_meta is not None and (
                    str(comp_meta.get("source_version")) != str(source_version)
                    or comp_meta.get("release_key") != release_key
                ):
                    is_superseded = True
            if is_superseded:
                if comp["waitlist_id"] not in locked_wl:
                    raise _CanonicalRelockRetry(
                        "Competing superseded offer appeared after discovery; re-locking in canonical order"
                    )
                superseded_offer_tokens.append((comp["waitlist_id"], comp["offer_token"]))
                continue

            raise SlotConflictError("An active offer already exists for this technician slot")

        if expired_offer_ids:
            await cur.execute(
                """
                UPDATE waiting_list
                SET status = 'expired',
                    mock_customer_accepted = FALSE,
                    accepted_offer_token = NULL,
                    mock_accepted_at = NULL,
                    updated_at = %s
                WHERE waitlist_id = ANY(%s)
                  AND status = 'offered'
                  AND expires_at <= %s
                """,
                (now_utc, expired_offer_ids, now_utc),
            )
        for sup_wid, sup_tok in superseded_offer_tokens:
            await cur.execute(
                """
                UPDATE waiting_list
                SET status = 'expired',
                    mock_customer_accepted = FALSE,
                    accepted_offer_token = NULL,
                    mock_accepted_at = NULL,
                    updated_at = %s
                WHERE waitlist_id = %s
                  AND status = 'offered'
                  AND offer_token = %s
                """,
                (now_utc, sup_wid, sup_tok),
            )

        offer_token = command.offer_token or uuid.uuid4()
        expires_at = self._clock.offer_expires_at(minutes=15)
        try:
            await cur.execute(
                """
                UPDATE waiting_list
                SET status = 'offered',
                    offered_technician_id = %s,
                    offered_slot_range = %s,
                    offered_from_visit_id = %s,
                    offer_token = %s,
                    expires_at = %s,
                    accepted_offer_token = NULL,
                    mock_customer_accepted = FALSE,
                    mock_accepted_at = NULL,
                    updated_at = %s
                WHERE waitlist_id = %s AND status = 'waiting'
                """,
                (
                    proposal.slot.technician_id,
                    offer_range,
                    command.target_visit_id,
                    offer_token,
                    expires_at,
                    now_utc,
                    command.waitlist_id,
                ),
            )
        except pg_errors.UniqueViolation as exc:
            constraint = getattr(exc.diag, "constraint_name", "")
            if constraint == "uq_active_slot_offer":
                raise SlotConflictError(
                    "An active offer already exists for this technician slot"
                ) from exc
            if constraint == "waiting_list_offer_token_key":
                raise InvalidTransitionError("Offer token has already been used") from exc
            if constraint == "uq_waiting_list_active_customer_day":
                raise OfferExpiredError(
                    "Customer already has an active waitlist entry for this day"
                ) from exc
            raise

        if cur.rowcount != 1:
            raise OfferExpiredError("Failed to transition waitlist entry to offered")

        source_status = BookingStatus(source_visit["booking_status"])
        audit_revision = await self._compute_call_audit_revision(
            cur,
            visit_id=command.target_visit_id,
            call_id=proposal.identity.call_id,
            correlation_id=proposal.identity.correlation_id,
            thread_id=proposal.identity.thread_id,
        )
        result = StoredResult(
            operation_type=command.operation_type,
            idempotency_key=command.idempotency_key,
            replayed=False,
            outcome_status="offered",
            decision=DecisionResult(
                action=Action.OFFER_WAITLIST,
                visit_id=command.target_visit_id,
                version=source_version,
                booking_status=source_status,
                slot=proposal.slot,
                dispatchable=BOOKING_STATUS_TO_SLOT_STATE[source_status][1],
                reason=proposal.reason,
            ),
            audit_revision=audit_revision,
            offer_token=offer_token,
            waitlist_id=command.waitlist_id,
        )
        await self._insert_idempotency(
            cur,
            operation_type=command.operation_type,
            idempotency_key=command.idempotency_key,
            target_visit_id=command.target_visit_id,
            fingerprint=fingerprint,
            result=result,
            call_id=proposal.identity.call_id,
            correlation_id=proposal.identity.correlation_id,
            thread_id=proposal.identity.thread_id,
            release_meta={
                "source_visit_id": str(source_visit["visit_id"]),
                "source_version": source_version,
                "release_key": release_key,
                "offer_token": str(offer_token),
            },
        )
        return result

    async def _apply_promote_waitlist(
        self,
        conn: psycopg.AsyncConnection[dict[str, Any]],
        cur: psycopg.AsyncCursor[dict[str, Any]],
        command: CommandData,
        fingerprint: str,
    ) -> StoredResult:
        """Accept or decline a token-bound waiting-list offer under canonical locks (H03, H05, V24-F7, V24-F8)."""
        proposal = command.proposal
        if command.waitlist_id is None or command.offer_token is None or command.accepted is None:
            raise InvalidTransitionError(
                "PROMOTE_WAITLIST requires waitlist_id, offer_token, and explicit accepted boolean"
            )
        now_utc = self._clock.now_utc()

        await cur.execute(
            "SELECT customer_id, offered_from_visit_id FROM waiting_list WHERE waitlist_id = %s",
            (command.waitlist_id,),
        )
        lookup = await cur.fetchone()
        if lookup is None:
            raise UnknownTargetError(f"Waitlist entry {command.waitlist_id} not found")

        source_customer_id: uuid.UUID | None = None
        if lookup["offered_from_visit_id"] is not None:
            await cur.execute(
                "SELECT customer_id FROM visits WHERE visit_id = %s",
                (lookup["offered_from_visit_id"],),
            )
            src_cust_row = await cur.fetchone()
            if src_cust_row is not None:
                source_customer_id = src_cust_row["customer_id"]

        # Canonical lock order: customers (ascending UUID) -> visits -> final_schedule -> waiting_list
        wl_customer_id = lookup["customer_id"]
        cust_ids = sorted({wl_customer_id} | ({source_customer_id} if source_customer_id is not None else set()))
        locked_customers: dict[uuid.UUID, dict[str, Any]] = {}
        for cid in cust_ids:
            lock_clause = "FOR UPDATE" if cid == wl_customer_id else "FOR SHARE"
            await cur.execute(
                f"SELECT * FROM customers WHERE customer_id = %s {lock_clause}",
                (cid,),
            )
            crow = await cur.fetchone()
            if crow is not None:
                locked_customers[cid] = crow

        customer = locked_customers.get(wl_customer_id)
        if customer is None:
            raise UnknownTargetError("Waitlist customer not found")

        source_visit: dict[str, Any] | None = None
        source_schedule: dict[str, Any] | None = None
        if lookup["offered_from_visit_id"] is not None:
            await cur.execute(
                "SELECT * FROM visits WHERE visit_id = %s FOR SHARE",
                (lookup["offered_from_visit_id"],),
            )
            source_visit = await cur.fetchone()
            if source_visit is not None:
                await cur.execute(
                    "SELECT * FROM final_schedule WHERE visit_id = %s FOR SHARE",
                    (lookup["offered_from_visit_id"],),
                )
                source_schedule = await cur.fetchone()

        await cur.execute(
            "SELECT * FROM waiting_list WHERE waitlist_id = %s FOR UPDATE",
            (command.waitlist_id,),
        )
        wl = await cur.fetchone()
        if wl is None:
            raise UnknownTargetError(f"Waitlist entry {command.waitlist_id} not found")

        replayed_after_lock = await self._check_idempotency(
            cur,
            operation_type=command.operation_type,
            idempotency_key=command.idempotency_key,
            fingerprint=fingerprint,
        )
        if replayed_after_lock is not None:
            return replayed_after_lock

        if wl["promotion_idempotency_key"] == command.idempotency_key:
            raise IdempotencyConflictError(
                f"Promotion idempotency key {command.idempotency_key!r} already used by another operation"
            )

        if wl["status"] != "offered" or wl["offer_token"] != command.offer_token:
            raise OfferExpiredError("Offer token is stale, invalid, or no longer active")
        if (
            wl["offered_from_visit_id"] is None
            or wl["offered_slot_range"] is None
            or wl["offered_technician_id"] is None
        ):
            raise OfferExpiredError("Offer is missing source visit or slot metadata")
        if not _range_contains(wl["preferred_slot_range"], wl["offered_slot_range"]):
            raise OfferExpiredError("Offered slot violates candidate preference")

        # V24-F8: Validate target visit binding and source visit integrity
        if (
            command.target_visit_id != wl["offered_from_visit_id"]
            or proposal.identity.visit_id != wl["offered_from_visit_id"]
        ):
            raise InvalidTransitionError(
                "PROMOTE_WAITLIST target_visit_id must match the offer's offered_from_visit_id"
            )
        if (
            source_visit is None
            or source_visit["visit_id"] != wl["offered_from_visit_id"]
            or source_schedule is None
        ):
            raise _CanonicalRelockRetry(
                "Waitlist source visit changed before lock; re-locking in canonical order"
            )
        if proposal.identity.customer_id != source_visit["customer_id"]:
            raise InvalidTransitionError(
                "Proposal customer_id does not match source visit"
            )
        await self._validate_call_identity(
            cur, proposal.identity, expected_visit_id=source_visit["visit_id"]
        )
        if source_visit["booking_status"] not in ("cancelled", "rescheduled_dispatchable"):
            raise InvalidTransitionError(
                f"Source visit {wl['offered_from_visit_id']} in status {source_visit['booking_status']!r} cannot authorize promotion"
            )
        current_release_version = int(source_visit["version"])
        current_release_key = str(source_schedule["last_idempotency_key"])
        if current_release_version != proposal.expected_version:
            raise StaleVersionError(
                f"Expected version {proposal.expected_version} for source visit {wl['offered_from_visit_id']} did not match current version {current_release_version}"
            )

        offered_slot = _slot_from_range(wl["offered_technician_id"], wl["offered_slot_range"])
        if proposal.slot is not None and not _slots_equal(proposal.slot, offered_slot):
            raise InvalidTransitionError("Proposal slot does not match the offered waiting-list slot")

        # OBS-5: Verify durable offer provenance matches the authoritative committed release event
        offer_release_meta = await self._fetch_offer_release_meta(cur, wl["offer_token"])
        if offer_release_meta is not None:
            if (
                offer_release_meta.get("source_visit_id") != str(source_visit["visit_id"])
                or str(offer_release_meta.get("source_version")) != str(current_release_version)
                or offer_release_meta.get("release_key") != current_release_key
            ):
                err = OfferExpiredError("Offer token is bound to a superseded source release event")
                err._expire_offer = True  # type: ignore[attr-defined]
                raise err

        if wl["expires_at"] is None or wl["expires_at"] <= now_utc:
            err = OfferExpiredError("Offer has expired")
            err._expire_offer = True  # type: ignore[attr-defined]
            raise err

        if not command.accepted:
            src_version = current_release_version
            src_status = BookingStatus(source_visit["booking_status"])

            await cur.execute(
                """
                UPDATE waiting_list
                SET status = 'declined',
                    mock_customer_accepted = FALSE,
                    accepted_offer_token = NULL,
                    mock_accepted_at = NULL,
                    updated_at = %s
                WHERE waitlist_id = %s
                """,
                (now_utc, command.waitlist_id),
            )
            audit_revision = await self._compute_call_audit_revision(
                cur,
                visit_id=source_visit["visit_id"],
                call_id=proposal.identity.call_id,
                correlation_id=proposal.identity.correlation_id,
                thread_id=proposal.identity.thread_id,
            )
            result = StoredResult(
                operation_type=command.operation_type,
                idempotency_key=command.idempotency_key,
                replayed=False,
                outcome_status="offer_declined",
                decision=DecisionResult(
                    action=Action.PROMOTE_WAITLIST,
                    visit_id=wl["offered_from_visit_id"],
                    version=src_version,
                    booking_status=src_status,
                    slot=offered_slot,
                    dispatchable=BOOKING_STATUS_TO_SLOT_STATE[src_status][1],
                    reason=proposal.reason,
                ),
                audit_revision=audit_revision,
                offer_token=command.offer_token,
                waitlist_id=command.waitlist_id,
                freed_slot=offered_slot,
            )
            await self._insert_idempotency(
                cur,
                operation_type=command.operation_type,
                idempotency_key=command.idempotency_key,
                target_visit_id=wl["offered_from_visit_id"],
                fingerprint=fingerprint,
                result=result,
                call_id=proposal.identity.call_id,
                correlation_id=proposal.identity.correlation_id,
                thread_id=proposal.identity.thread_id,
            )
            return result

        # Acceptance path: recheck live consent, release consumption, and technician eligibility under lock (H06, V24-F7, OBS-5)
        if customer["do_not_call"]:
            err = OfferExpiredError("Customer opted into Do-Not-Call; offer expired")
            err._expire_offer = True  # type: ignore[attr-defined]
            raise err

        if await self._is_release_event_promoted(
            cur,
            source_visit_id=source_visit["visit_id"],
            source_version=current_release_version,
            release_key=current_release_key,
            technician_id=wl["offered_technician_id"],
            slot_range=wl["offered_slot_range"],
        ):
            err = OfferExpiredError("Source release event has already been promoted")
            err._expire_offer = True  # type: ignore[attr-defined]
            raise err

        await self._require_active_technician(cur, wl["offered_technician_id"])

        new_visit_id = uuid.uuid4()
        try:
            async with conn.transaction():
                await cur.execute(
                    """
                    INSERT INTO visits (
                        visit_id, customer_id, technician_id, service_date, slot_range,
                        booking_status, appliance_type, appliance_problem, address_landmark,
                        correlation_id, version
                    )
                    VALUES (%s, %s, %s, %s, %s, 'waitlist_promoted_dispatchable', %s, %s, %s, %s, 1)
                    """,
                    (
                        new_visit_id,
                        wl["customer_id"],
                        wl["offered_technician_id"],
                        wl["service_date"],
                        wl["offered_slot_range"],
                        wl["appliance_type"],
                        wl["appliance_problem"],
                        wl["address_landmark"],
                        proposal.identity.correlation_id,
                    ),
                )
                await cur.execute(
                    """
                    INSERT INTO final_schedule (
                        visit_id, customer_id, technician_id, service_date, slot_range,
                        booking_status, slot_state, is_dispatchable, decision_reason,
                        correlation_id, last_idempotency_key
                    )
                    VALUES (%s, %s, %s, %s, %s, 'waitlist_promoted_dispatchable',
                            'dispatchable', TRUE, %s, %s, %s)
                    """,
                    (
                        new_visit_id,
                        wl["customer_id"],
                        wl["offered_technician_id"],
                        wl["service_date"],
                        wl["offered_slot_range"],
                        proposal.reason,
                        proposal.identity.correlation_id,
                        command.idempotency_key,
                    ),
                )
                await cur.execute(
                    """
                    UPDATE waiting_list
                    SET status = 'accepted_promoted',
                        accepted_offer_token = %s,
                        mock_customer_accepted = TRUE,
                        mock_accepted_at = %s,
                        promoted_visit_id = %s,
                        promotion_idempotency_key = %s,
                        updated_at = %s
                    WHERE waitlist_id = %s
                    """,
                    (
                        command.offer_token,
                        now_utc,
                        new_visit_id,
                        command.idempotency_key,
                        now_utc,
                        command.waitlist_id,
                    ),
                )
        except pg_errors.ExclusionViolation as exc:
            err = SlotConflictError(
                "Offered slot was claimed concurrently or conflicts with an active customer booking"
            )
            err._expire_offer = True  # type: ignore[attr-defined]
            raise err from exc

        audit_revision = await self._compute_call_audit_revision(
            cur,
            visit_id=source_visit["visit_id"],
            call_id=proposal.identity.call_id,
            correlation_id=proposal.identity.correlation_id,
            thread_id=proposal.identity.thread_id,
        )
        result = StoredResult(
            operation_type=command.operation_type,
            idempotency_key=command.idempotency_key,
            replayed=False,
            outcome_status="promoted",
            decision=DecisionResult(
                action=Action.PROMOTE_WAITLIST,
                visit_id=new_visit_id,
                version=1,
                booking_status=BookingStatus.WAITLIST_PROMOTED_DISPATCHABLE,
                slot=offered_slot,
                dispatchable=True,
                reason=proposal.reason,
            ),
            audit_revision=audit_revision,
            offer_token=command.offer_token,
            waitlist_id=command.waitlist_id,
        )
        await self._insert_idempotency(
            cur,
            operation_type=command.operation_type,
            idempotency_key=command.idempotency_key,
            target_visit_id=new_visit_id,
            fingerprint=fingerprint,
            result=result,
            call_id=proposal.identity.call_id,
            correlation_id=proposal.identity.correlation_id,
            thread_id=proposal.identity.thread_id,
            release_meta={
                "source_visit_id": str(source_visit["visit_id"]),
                "source_version": current_release_version,
                "release_key": current_release_key,
                "offer_token": str(command.offer_token),
                "waitlist_id": str(command.waitlist_id),
            },
        )
        return result

    async def prepare_escalation(
        self,
        command: CommandData,
        reason_code: str | EscalationReasonCode,
        priority: Priority | str,
    ) -> StoredResult:
        """Atomically create escalation ticket + reserved hold + optional DNC, replay-safe (H04, H06, H07)."""
        proposal = command.proposal
        if proposal.action != Action.ESCALATE_HUMAN:
            raise InvalidTransitionError(
                "prepare_escalation() requires proposal.action='ESCALATE_HUMAN'"
            )
        reason_enum = EscalationReasonCode(reason_code)
        priority_enum = Priority(priority)
        fingerprint = command.request_fingerprint

        async def _op(_conn: Any, cur: psycopg.AsyncCursor[dict[str, Any]]) -> StoredResult:
            replayed = await self._check_idempotency(
                cur,
                operation_type=command.operation_type,
                idempotency_key=command.idempotency_key,
                fingerprint=fingerprint,
            )
            if replayed is not None:
                if replayed.ticket_id is not None:
                    await cur.execute(
                        "SELECT status FROM human_escalations WHERE escalation_id = %s",
                        (replayed.ticket_id,),
                    )
                    live_ticket = await cur.fetchone()
                    if live_ticket is not None:
                        replayed = replayed.model_copy(
                            update={"escalation_status": EscalationStatus(live_ticket["status"])}
                        )
                return replayed

            customer, visit, _schedule = await self._lock_visit_bundle(cur, command.target_visit_id)
            if proposal.identity.customer_id != customer["customer_id"]:
                raise InvalidTransitionError("Proposal customer_id does not match locked visit")

            replayed_after_lock = await self._check_idempotency(
                cur,
                operation_type=command.operation_type,
                idempotency_key=command.idempotency_key,
                fingerprint=fingerprint,
            )
            if replayed_after_lock is not None:
                if replayed_after_lock.ticket_id is not None:
                    await cur.execute(
                        "SELECT status FROM human_escalations WHERE escalation_id = %s",
                        (replayed_after_lock.ticket_id,),
                    )
                    live_ticket = await cur.fetchone()
                    if live_ticket is not None:
                        replayed_after_lock = replayed_after_lock.model_copy(
                            update={"escalation_status": EscalationStatus(live_ticket["status"])}
                        )
                return replayed_after_lock

            await self._validate_call_identity(
                cur, proposal.identity, expected_visit_id=visit["visit_id"]
            )

            current_status = BookingStatus(visit["booking_status"])
            slot = _slot_from_range(visit["technician_id"], visit["slot_range"])

            try:
                await cur.execute(
                    """
                    INSERT INTO human_escalations (
                        visit_id, customer_id, thread_id, reason_code, priority,
                        summary, status, correlation_id, idempotency_key
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, 'open', %s, %s)
                    ON CONFLICT (idempotency_key) DO NOTHING
                    RETURNING escalation_id, status
                    """,
                    (
                        visit["visit_id"],
                        customer["customer_id"],
                        proposal.identity.thread_id,
                        reason_enum.value,
                        priority_enum.value,
                        command.escalation_summary or proposal.reason,
                        proposal.identity.correlation_id,
                        command.idempotency_key,
                    ),
                )
            except pg_errors.UniqueViolation as exc:
                if getattr(exc.diag, "constraint_name", "") == "uq_live_escalation":
                    raise InvalidTransitionError(
                        f"Visit {visit['visit_id']} already has an active open escalation ticket"
                    ) from exc
                raise

            inserted = await cur.fetchone()
            if inserted is None:
                await cur.execute(
                    """
                    SELECT escalation_id, visit_id, customer_id, thread_id, reason_code, priority, status
                    FROM human_escalations
                    WHERE idempotency_key = %s
                    """,
                    (command.idempotency_key,),
                )
                existing_ticket = await cur.fetchone()
                if existing_ticket is None:
                    raise PersistenceUnavailableError("Conflicting escalation ticket not found")
                if (
                    existing_ticket["visit_id"] != visit["visit_id"]
                    or existing_ticket["customer_id"] != customer["customer_id"]
                    or existing_ticket["thread_id"] != proposal.identity.thread_id
                    or existing_ticket["reason_code"] != reason_enum.value
                    or existing_ticket["priority"] != priority_enum.value
                ):
                    raise IdempotencyConflictError(
                        f"Escalation idempotency key {command.idempotency_key!r} reused with conflicting target or payload"
                    )
                await cur.execute(
                    """
                    SELECT operation_type, request_fingerprint
                    FROM mutation_idempotency_records
                    WHERE idempotency_key = %s
                      AND operation_type NOT IN ('call_start', 'call_response')
                    ORDER BY created_at DESC
                    LIMIT 1
                    """,
                    (command.idempotency_key,),
                )
                ledger_row = await cur.fetchone()
                if ledger_row is not None and (
                    ledger_row["operation_type"] != command.operation_type
                    or ledger_row["request_fingerprint"] != fingerprint
                ):
                    raise IdempotencyConflictError(
                        f"Escalation idempotency key {command.idempotency_key!r} reused with a different request payload"
                    )
                audit_revision = await self._compute_call_audit_revision(
                    cur,
                    visit_id=visit["visit_id"],
                    call_id=proposal.identity.call_id,
                    correlation_id=proposal.identity.correlation_id,
                    thread_id=proposal.identity.thread_id,
                    pending_mutation_count=0,
                )
                return StoredResult(
                    operation_type=command.operation_type,
                    idempotency_key=command.idempotency_key,
                    replayed=True,
                    outcome_status=f"existing_ticket_{existing_ticket['status']}",
                    decision=DecisionResult(
                        action=Action.ESCALATE_HUMAN,
                        visit_id=visit["visit_id"],
                        version=int(visit["version"]),
                        booking_status=current_status,
                        slot=slot,
                        dispatchable=BOOKING_STATUS_TO_SLOT_STATE[current_status][1],
                        reason=proposal.reason,
                    ),
                    audit_revision=audit_revision,
                    ticket_id=existing_ticket["escalation_id"],
                    escalation_status=EscalationStatus(existing_ticket["status"]),
                )

            # Combined urgent hazard + DNC opt-out commits both atomically (H06)
            if proposal.flags.opt_out:
                now_utc = self._clock.now_utc()
                await cur.execute(
                    """
                    UPDATE customers
                    SET do_not_call = TRUE,
                        do_not_call_at = COALESCE(do_not_call_at, %s),
                        do_not_call_reason = COALESCE(%s, do_not_call_reason, 'Combined hazard and opt-out'),
                        updated_at = %s
                    WHERE customer_id = %s
                    """,
                    (now_utc, command.do_not_call_reason, now_utc, customer["customer_id"]),
                )
                await self._expire_customer_waitlist_rows(cur, customer["customer_id"])

            target_status = (
                BookingStatus.CONTRADICTION_HOLD
                if reason_enum == EscalationReasonCode.CONTRADICTORY_CONFIRMATION
                else BookingStatus.ESCALATED_HUMAN
            )
            validate_transition(current_status, target_status)
            new_version = await self._update_visit_and_schedule_pair(
                cur,
                visit_id=visit["visit_id"],
                expected_version=proposal.expected_version,
                technician_id=visit["technician_id"],
                service_date=visit["service_date"],
                slot_range=visit["slot_range"],
                target_status=target_status,
                decision_reason=proposal.reason,
                correlation_id=proposal.identity.correlation_id,
                idempotency_key=command.idempotency_key,
            )

            audit_revision = await self._compute_call_audit_revision(
                cur,
                visit_id=visit["visit_id"],
                call_id=proposal.identity.call_id,
                correlation_id=proposal.identity.correlation_id,
                thread_id=proposal.identity.thread_id,
            )
            result = StoredResult(
                operation_type=command.operation_type,
                idempotency_key=command.idempotency_key,
                replayed=False,
                outcome_status="escalated",
                decision=DecisionResult(
                    action=Action.ESCALATE_HUMAN,
                    visit_id=visit["visit_id"],
                    version=new_version,
                    booking_status=target_status,
                    slot=slot,
                    dispatchable=False,
                    reason=proposal.reason,
                ),
                audit_revision=audit_revision,
                ticket_id=inserted["escalation_id"],
                escalation_status=EscalationStatus.OPEN,
            )
            await self._insert_idempotency(
                cur,
                operation_type=command.operation_type,
                idempotency_key=command.idempotency_key,
                target_visit_id=visit["visit_id"],
                fingerprint=fingerprint,
                result=result,
                call_id=proposal.identity.call_id,
                correlation_id=proposal.identity.correlation_id,
                thread_id=proposal.identity.thread_id,
                opt_out=proposal.flags.opt_out,
            )
            return result

        try:
            return await self._run_tx(_op)
        except pg_errors.UniqueViolation as exc:
            if getattr(exc.diag, "constraint_name", "") == "mutation_idempotency_records_pkey":
                return await self._read_committed_idempotency_winner(
                    operation_type=command.operation_type,
                    idempotency_key=command.idempotency_key,
                    fingerprint=fingerprint,
                )
            raise

    async def consume(
        self,
        ticket: uuid.UUID,
        command: CommandData,
    ) -> StoredResult:
        """Consume an open escalation ticket exactly once with its paired booking resolution (H04, H06)."""
        proposal = command.proposal
        if proposal.source != ProposalSource.HUMAN:
            raise InvalidTransitionError("consume() requires proposal.source='human'")
        if command.ticket_id is not None and command.ticket_id != ticket:
            raise InvalidTransitionError("command.ticket_id does not match path ticket parameter")
        fingerprint = command.request_fingerprint

        async def _op(
            conn: psycopg.AsyncConnection[dict[str, Any]],
            cur: psycopg.AsyncCursor[dict[str, Any]],
        ) -> StoredResult:
            replayed = await self._check_idempotency(
                cur,
                operation_type=command.operation_type,
                idempotency_key=command.idempotency_key,
                fingerprint=fingerprint,
            )
            if replayed is not None:
                return replayed

            await cur.execute(
                "SELECT visit_id FROM human_escalations WHERE escalation_id = %s",
                (ticket,),
            )
            ticket_lookup = await cur.fetchone()
            if ticket_lookup is None:
                raise UnknownTargetError(f"Escalation ticket {ticket} not found")

            # Canonical lock order: customer -> visit -> final_schedule -> human_escalations
            customer, visit, _schedule = await self._lock_visit_bundle(cur, ticket_lookup["visit_id"])
            if proposal.identity.visit_id != visit["visit_id"]:
                raise InvalidTransitionError("Proposal visit_id does not match ticket visit_id")
            if proposal.identity.customer_id != customer["customer_id"]:
                raise InvalidTransitionError("Proposal customer_id does not match locked visit")

            await cur.execute(
                "SELECT * FROM human_escalations WHERE escalation_id = %s FOR UPDATE",
                (ticket,),
            )
            ticket_row = await cur.fetchone()
            if ticket_row is None:
                raise UnknownTargetError(f"Escalation ticket {ticket} not found")
            if proposal.identity.thread_id != ticket_row["thread_id"]:
                raise InvalidTransitionError(
                    "Proposal thread_id does not match escalation ticket thread_id"
                )

            replayed_after_lock = await self._check_idempotency(
                cur,
                operation_type=command.operation_type,
                idempotency_key=command.idempotency_key,
                fingerprint=fingerprint,
            )
            if replayed_after_lock is not None:
                return replayed_after_lock

            await self._validate_call_identity(
                cur, proposal.identity, expected_visit_id=visit["visit_id"]
            )

            if ticket_row["resolution_idempotency_key"] == command.idempotency_key:
                raise IdempotencyConflictError(
                    f"Resolution idempotency key {command.idempotency_key!r} already used by another operation"
                )

            if (
                ticket_row["status"] not in ("open", "in_review")
                or ticket_row["resolution_idempotency_key"] is not None
            ):
                raise ResolutionConsumedError(
                    f"Escalation ticket {ticket} has already been consumed ({ticket_row['status']})"
                )

            current_status = BookingStatus(visit["booking_status"])
            old_slot = _slot_from_range(visit["technician_id"], visit["slot_range"])
            now_utc = self._clock.now_utc()

            await cur.execute(
                """
                UPDATE human_escalations
                SET status = 'resolved',
                    resolution_action = %s,
                    resolution_notes = %s,
                    resolved_at = %s,
                    resolution_idempotency_key = %s
                WHERE escalation_id = %s
                  AND status IN ('open', 'in_review')
                  AND resolution_idempotency_key IS NULL
                """,
                (
                    proposal.action.value,
                    command.resolution_notes or proposal.reason,
                    now_utc,
                    command.idempotency_key,
                    ticket,
                ),
            )
            if cur.rowcount != 1:
                raise ResolutionConsumedError(f"Escalation ticket {ticket} already consumed")

            freed_slot: Slot | None = None
            target_slot = old_slot
            target_day = visit["service_date"]
            target_range = visit["slot_range"]

            if proposal.action == Action.RETAIN_UNCONFIRMED:
                cur_slot_state, cur_disp = BOOKING_STATUS_TO_SLOT_STATE[current_status]
                if cur_slot_state != SlotState.RESERVED or cur_disp:
                    raise InvalidTransitionError(
                        f"RETAIN_UNCONFIRMED cannot retain non-reserved status {current_status.value!r}"
                    )
                target_status = current_status
                dispatchable = False
            elif proposal.action == Action.CONFIRM_VISIT:
                if customer["do_not_call"]:
                    raise InvalidTransitionError("Cannot confirm dispatchable visit for DNC customer")
                target_status = BookingStatus.CONFIRMED_DISPATCHABLE
                dispatchable = True
            elif proposal.action == Action.CANCEL_VISIT:
                target_status = BookingStatus.CANCELLED
                dispatchable = False
                freed_slot = old_slot
            elif proposal.action == Action.RESCHEDULE_VISIT:
                if customer["do_not_call"]:
                    raise InvalidTransitionError("Cannot reschedule visit for DNC customer")
                if proposal.slot is None:
                    raise InvalidTransitionError("RESCHEDULE_VISIT resolution requires target Slot")
                target_status = BookingStatus.RESCHEDULED_DISPATCHABLE
                dispatchable = True
                target_slot = proposal.slot
                target_day = proposal.slot.start.astimezone(IST).date()
                if target_day != visit["service_date"]:
                    raise InvalidTransitionError(
                        f"Human RESCHEDULE_VISIT must keep trusted service_date {visit['service_date']}; got {target_day}"
                    )
                await self._require_active_technician(cur, proposal.slot.technician_id)
                target_range = Range(proposal.slot.start, proposal.slot.end, "[)")
                if _slots_disjoint(old_slot, proposal.slot):
                    freed_slot = old_slot
            else:
                raise InvalidTransitionError(
                    f"Unsupported human resolution action: {proposal.action.value}"
                )

            validate_transition(current_status, target_status)

            try:
                async with conn.transaction():
                    new_version = await self._update_visit_and_schedule_pair(
                        cur,
                        visit_id=visit["visit_id"],
                        expected_version=proposal.expected_version,
                        technician_id=target_slot.technician_id,
                        service_date=target_day,
                        slot_range=target_range,
                        target_status=target_status,
                        decision_reason=proposal.reason,
                        correlation_id=proposal.identity.correlation_id,
                        idempotency_key=command.idempotency_key,
                    )
            except pg_errors.ExclusionViolation as exc:
                raise SlotConflictError(
                    "Human resolution reschedule conflicts with an existing booking"
                ) from exc

            audit_revision = await self._compute_call_audit_revision(
                cur,
                visit_id=visit["visit_id"],
                call_id=proposal.identity.call_id,
                correlation_id=proposal.identity.correlation_id,
                thread_id=proposal.identity.thread_id,
            )
            result = StoredResult(
                operation_type=command.operation_type,
                idempotency_key=command.idempotency_key,
                replayed=False,
                outcome_status="resolved",
                decision=DecisionResult(
                    action=proposal.action,
                    visit_id=visit["visit_id"],
                    version=new_version,
                    booking_status=target_status,
                    slot=target_slot,
                    dispatchable=dispatchable,
                    reason=proposal.reason,
                ),
                audit_revision=audit_revision,
                ticket_id=ticket,
                freed_slot=freed_slot,
                escalation_status=EscalationStatus.RESOLVED,
            )
            await self._insert_idempotency(
                cur,
                operation_type=command.operation_type,
                idempotency_key=command.idempotency_key,
                target_visit_id=visit["visit_id"],
                fingerprint=fingerprint,
                result=result,
                call_id=proposal.identity.call_id,
                correlation_id=proposal.identity.correlation_id,
                thread_id=proposal.identity.thread_id,
            )
            return result

        try:
            return await self._run_tx(_op)
        except pg_errors.UniqueViolation as exc:
            constraint = getattr(exc.diag, "constraint_name", "")
            if constraint == "mutation_idempotency_records_pkey":
                return await self._read_committed_idempotency_winner(
                    operation_type=command.operation_type,
                    idempotency_key=command.idempotency_key,
                    fingerprint=fingerprint,
                )
            if constraint == "human_escalations_resolution_idempotency_key_key":
                winner = await self.lookup(
                    command.operation_type,
                    command.idempotency_key,
                    fingerprint,
                )
                if winner is not None:
                    return winner
                raise IdempotencyConflictError(
                    f"Resolution idempotency key {command.idempotency_key!r} already used by another resolution"
                ) from exc
            raise

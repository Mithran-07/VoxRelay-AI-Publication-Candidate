"""Isolated database initialization, LangGraph saver setup, seeding, and recovery CLI."""

from __future__ import annotations

import argparse
import asyncio
import json
import pathlib
from dataclasses import dataclass
from datetime import date

import psycopg
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.range import Range

from voxrelay.clock import Clock, SystemClock, parse_ist_slot
from voxrelay.config import SAFE_IDENTIFIER_RE, Settings, load_settings

IMPL_ROOT = pathlib.Path(__file__).resolve().parents[1]
SCHEMA_SQL_PATH = IMPL_ROOT / "sql" / "001_schema.sql"
TOMORROW_SQL_PATH = IMPL_ROOT / "sql" / "tomorrow.sql"
SCENARIO_FIXTURE_PATH = IMPL_ROOT / "fixtures" / "scenario.json"

REQUIRED_BUSINESS_TABLES = (
    "customers",
    "technicians",
    "visits",
    "waiting_list",
    "call_responses",
    "final_schedule",
    "human_escalations",
    "mutation_idempotency_records",
)


@dataclass(frozen=True)
class SetupReport:
    schema: str
    service_date: date
    migration_applied: bool
    saver_initialized: bool
    seeded_customers: int
    seeded_technicians: int
    seeded_visits: int
    seeded_waitlist: int
    mongo_indexes_ensured: bool = False


InitSummary = SetupReport


def _validate_schema_name(schema: str) -> str:
    if not SAFE_IDENTIFIER_RE.match(schema):
        raise ValueError(f"Unsafe PostgreSQL schema identifier: {schema!r}")
    return schema


async def ensure_extensions(conn: psycopg.AsyncConnection) -> None:
    """Install required PostgreSQL extensions into public so isolated schemas can use them."""
    async with conn.cursor() as cur:
        await cur.execute("CREATE EXTENSION IF NOT EXISTS btree_gist SCHEMA public")
        await cur.execute("CREATE EXTENSION IF NOT EXISTS pgcrypto SCHEMA public")


async def init_postgres(
    settings: Settings,
    *,
    clock: Clock | None = None,
    schema: str | None = None,
    seed: bool = True,
    init_saver: bool = True,
) -> InitSummary:
    """Idempotently initialize extensions, business schema, LangGraph saver, and Ch 2 seed."""
    active_clock = clock or SystemClock()
    target_schema = _validate_schema_name(schema or settings.pg_schema)
    service_day = active_clock.tomorrow_date()

    # 1. Extensions + schema + DDL inside a single migration transaction
    migration_applied = False
    async with await psycopg.AsyncConnection.connect(settings.pg_dsn()) as conn:
        async with conn.transaction():
            await ensure_extensions(conn)
            async with conn.cursor() as cur:
                await cur.execute(
                    sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(target_schema))
                )
                await cur.execute(
                    sql.SQL("SET LOCAL search_path TO {}, public").format(sql.Identifier(target_schema))
                )
                await cur.execute(
                    """
                    SELECT table_name
                    FROM information_schema.tables
                    WHERE table_schema = %s
                    """,
                    (target_schema,),
                )
                existing_tables = {row[0] for row in await cur.fetchall()}

                if not existing_tables.intersection(REQUIRED_BUSINESS_TABLES):
                    ddl = SCHEMA_SQL_PATH.read_text(encoding="utf-8")
                    await cur.execute(ddl)
                    migration_applied = True
                else:
                    missing = set(REQUIRED_BUSINESS_TABLES) - existing_tables
                    if missing:
                        raise RuntimeError(
                            f"Schema {target_schema!r} is partially initialized; missing tables: {sorted(missing)}"
                        )

    # 2. Initialize AsyncPostgresSaver separately on a dedicated autocommit + dict_row connection
    saver_initialized = False
    if init_saver:
        async with await psycopg.AsyncConnection.connect(
            settings.pg_dsn(),
            autocommit=True,
            row_factory=dict_row,
            options=f"-c search_path={target_schema},public",
        ) as saver_conn:
            saver = AsyncPostgresSaver(saver_conn)
            await saver.setup()
            saver_initialized = True

    # 3. Idempotent mock seed (never overwrites existing live rows on repeat init)
    seeded_customers = 0
    seeded_technicians = 0
    seeded_visits = 0
    seeded_waitlist = 0
    if seed:
        seeded_customers, seeded_technicians, seeded_visits, seeded_waitlist = await seed_scenario(
            settings,
            service_date=service_day,
            schema=target_schema,
        )

    return InitSummary(
        schema=target_schema,
        service_date=service_day,
        migration_applied=migration_applied,
        saver_initialized=saver_initialized,
        seeded_customers=seeded_customers,
        seeded_technicians=seeded_technicians,
        seeded_visits=seeded_visits,
        seeded_waitlist=seeded_waitlist,
    )


async def seed_scenario(
    settings: Settings,
    *,
    service_date: date,
    schema: str | None = None,
) -> tuple[int, int, int, int]:
    """Idempotently seed Chapter 2 fixtures (3 techs, 14 customers, 10 paired visits, 4 waiting)."""
    target_schema = _validate_schema_name(schema or settings.pg_schema)
    data = json.loads(SCENARIO_FIXTURE_PATH.read_text(encoding="utf-8"))

    tech_by_alias = {t["alias"]: t["technician_id"] for t in data["technicians"]}
    cust_by_alias = {c["alias"]: c["customer_id"] for c in data["customers"]}

    inserted_customers = 0
    inserted_technicians = 0
    inserted_visits = 0
    inserted_waitlist = 0

    async with await psycopg.AsyncConnection.connect(settings.pg_dsn()) as conn:
        async with conn.transaction():
            async with conn.cursor() as cur:
                await cur.execute(
                    sql.SQL("SET LOCAL search_path TO {}, public").format(sql.Identifier(target_schema))
                )

                for tech in data["technicians"]:
                    await cur.execute(
                        """
                        INSERT INTO technicians (technician_id, full_name, specialization, active)
                        VALUES (%s, %s, %s, %s)
                        ON CONFLICT (technician_id) DO NOTHING
                        """,
                        (tech["technician_id"], tech["full_name"], tech["specialization"], tech["active"]),
                    )
                    inserted_technicians += cur.rowcount

                for cust in data["customers"]:
                    await cur.execute(
                        """
                        INSERT INTO customers (
                            customer_id, full_name, phone_e164, preferred_language, do_not_call
                        )
                        VALUES (%s, %s, %s, %s, %s)
                        ON CONFLICT (customer_id) DO NOTHING
                        """,
                        (
                            cust["customer_id"],
                            cust["full_name"],
                            cust["phone_e164"],
                            cust["preferred_language"],
                            cust["do_not_call"],
                        ),
                    )
                    inserted_customers += cur.rowcount

                for visit in data["visits"]:
                    await cur.execute(
                        "SELECT 1 FROM visits WHERE visit_id = %s",
                        (visit["visit_id"],),
                    )
                    if await cur.fetchone() is not None:
                        continue

                    start_dt, end_dt = parse_ist_slot(
                        service_date,
                        visit["start_time_ist"],
                        visit["end_time_ist"],
                        require_one_hour=True,
                    )
                    slot_range = Range(start_dt, end_dt, "[)")
                    cust_id = cust_by_alias[visit["customer_alias"]]
                    tech_id = tech_by_alias[visit["technician_alias"]]
                    reason = "Initial mock booking awaiting customer confirmation."

                    await cur.execute(
                        """
                        INSERT INTO visits (
                            visit_id, customer_id, technician_id, service_date, slot_range,
                            booking_status, appliance_type, appliance_problem, address_landmark,
                            correlation_id, version
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 1)
                        """,
                        (
                            visit["visit_id"],
                            cust_id,
                            tech_id,
                            service_date,
                            slot_range,
                            visit["booking_status"],
                            visit["appliance_type"],
                            visit["appliance_problem"],
                            visit["address_landmark"],
                            visit["correlation_id"],
                        ),
                    )
                    await cur.execute(
                        """
                        INSERT INTO final_schedule (
                            visit_id, customer_id, technician_id, service_date, slot_range,
                            booking_status, slot_state, is_dispatchable, decision_reason,
                            correlation_id, last_idempotency_key
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, 'reserved', FALSE, %s, %s, %s)
                        """,
                        (
                            visit["visit_id"],
                            cust_id,
                            tech_id,
                            service_date,
                            slot_range,
                            visit["booking_status"],
                            reason,
                            visit["correlation_id"],
                            f"seed:{visit['alias']}",
                        ),
                    )
                    inserted_visits += 1

                for wl in data["waiting_list"]:
                    pref_start, pref_end = parse_ist_slot(
                        service_date,
                        wl["preferred_start_ist"],
                        wl["preferred_end_ist"],
                        require_one_hour=False,
                    )
                    pref_range = Range(pref_start, pref_end, "[)")
                    cust_id = cust_by_alias[wl["customer_alias"]]
                    await cur.execute(
                        """
                        INSERT INTO waiting_list (
                            waitlist_id, customer_id, service_date, preferred_slot_range,
                            appliance_type, appliance_problem, address_landmark,
                            priority_rank, status, mock_customer_accepted
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (waitlist_id) DO NOTHING
                        """,
                        (
                            wl["waitlist_id"],
                            cust_id,
                            service_date,
                            pref_range,
                            wl["appliance_type"],
                            wl["appliance_problem"],
                            wl["address_landmark"],
                            wl["priority_rank"],
                            wl["status"],
                            wl["mock_customer_accepted"],
                        ),
                    )
                    inserted_waitlist += cur.rowcount

    return inserted_customers, inserted_technicians, inserted_visits, inserted_waitlist


async def run_init(settings: Settings, *, clock: Clock | None = None) -> InitSummary:
    """Initialize PostgreSQL and, if available, MongoDB audit indexes."""
    summary = await init_postgres(settings, clock=clock)
    mongo_ok = False
    try:
        from voxrelay.audit import AuditStore
    except ImportError:
        AuditStore = None  # type: ignore[assignment]

    if AuditStore is not None:
        store = AuditStore.from_settings(settings)
        try:
            await store.ensure_indexes()
            mongo_ok = True
        finally:
            await store.close()

    return InitSummary(
        schema=summary.schema,
        service_date=summary.service_date,
        migration_applied=summary.migration_applied,
        saver_initialized=summary.saver_initialized,
        seeded_customers=summary.seeded_customers,
        seeded_technicians=summary.seeded_technicians,
        seeded_visits=summary.seeded_visits,
        seeded_waitlist=summary.seeded_waitlist,
        mongo_indexes_ensured=mongo_ok,
    )


async def init(
    settings: Settings | None = None,
    *,
    clock: Clock | None = None,
) -> SetupReport:
    """CP2 setup entry point (01-INFRASTRUCTURE.md §6)."""
    return await run_init(settings or load_settings(), clock=clock)


async def run_replay(settings: Settings) -> dict[str, int]:
    """Replay local MongoDB recovery spool."""
    from voxrelay.audit import AuditStore

    store = AuditStore.from_settings(settings)
    try:
        summary = await store.replay()
        return {
            "acknowledged": summary.acknowledged,
            "retained": summary.retained,
            "failed": summary.failed,
        }
    finally:
        await store.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m voxrelay.setup")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("init", help="Initialize isolated PostgreSQL schema, saver, seed, and MongoDB indexes")
    sub.add_parser("replay", help="Replay local redacted MongoDB recovery spool")
    args = parser.parse_args(argv)

    settings = load_settings()
    if args.command == "init":
        result = asyncio.run(run_init(settings))
        print(
            json.dumps(
                {
                    "schema": result.schema,
                    "service_date": result.service_date.isoformat(),
                    "migration_applied": result.migration_applied,
                    "saver_initialized": result.saver_initialized,
                    "seeded_customers": result.seeded_customers,
                    "seeded_technicians": result.seeded_technicians,
                    "seeded_visits": result.seeded_visits,
                    "seeded_waitlist": result.seeded_waitlist,
                    "mongo_indexes_ensured": result.mongo_indexes_ensured,
                },
                sort_keys=True,
            )
        )
        return 0
    if args.command == "replay":
        result = asyncio.run(run_replay(settings))
        print(json.dumps(result, sort_keys=True))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())

"""Pytest configuration and isolated real PostgreSQL/MongoDB fixtures (CP2 / D21)."""

from __future__ import annotations

import pathlib
import uuid
from collections.abc import AsyncIterator
from datetime import datetime

import psycopg
import pymongo
import pytest
from psycopg import sql

from voxrelay.clock import IST, FixedClock
from voxrelay.config import Settings, load_settings
from voxrelay.setup import init_postgres


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption(
        "--run-live-llm",
        action="store_true",
        default=False,
        help="Run opt-in live Gemini/LangSmith tests (disabled by default to protect zero spend).",
    )


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    if config.getoption("--run-live-llm"):
        return
    skip_live = pytest.mark.skip(reason="Live LLM tests require explicit --run-live-llm")
    for item in items:
        if "live_llm" in item.keywords:
            item.add_marker(skip_live)


@pytest.fixture()
def fixed_clock() -> FixedClock:
    """Deterministic IST clock on 2026-12-29 10:00+05:30 -> tomorrow = 2026-12-30."""
    return FixedClock(datetime(2026, 12, 29, 10, 0, tzinfo=IST))


@pytest.fixture()
async def isolated_pg(
    fixed_clock: FixedClock,
) -> AsyncIterator[tuple[Settings, str, FixedClock]]:
    """Create a fresh isolated PostgreSQL schema with DDL, saver, and Ch 2 seed; drop on teardown."""
    base = load_settings()
    schema = f"test_vr_{uuid.uuid4().hex[:10]}"
    scoped = base.model_copy(update={"pg_schema": schema})
    await init_postgres(scoped, clock=fixed_clock, schema=schema, seed=True, init_saver=True)
    try:
        yield scoped, schema, fixed_clock
    finally:
        async with await psycopg.AsyncConnection.connect(base.pg_dsn(), autocommit=True) as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema))
                )


@pytest.fixture()
async def isolated_mongo(
    tmp_path: pathlib.Path,
) -> AsyncIterator[tuple[Settings, str, pathlib.Path]]:
    """Create an isolated MongoDB database and isolated temp recovery spool; drop DB on teardown."""
    base = load_settings()
    db_name = f"test_vr_{uuid.uuid4().hex[:10]}"
    recovery_file = tmp_path / "mongo_recovery.jsonl"
    scoped = base.model_copy(
        update={
            "mongo_db_name": db_name,
            "recovery_file_path": recovery_file,
        }
    )
    try:
        yield scoped, db_name, recovery_file
    finally:
        client: pymongo.AsyncMongoClient = pymongo.AsyncMongoClient(
            base.mongo_dsn(),
            timeoutMS=base.mongo_timeout_ms,
        )
        try:
            await client.drop_database(db_name)
        finally:
            await client.close()

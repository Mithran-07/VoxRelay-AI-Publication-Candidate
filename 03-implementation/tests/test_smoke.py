"""CP1 smoke tests: locked imports, repo hygiene, store connectivity, and mock fixtures."""

from __future__ import annotations

import pathlib
import platform
import subprocess
import sys

import psycopg
import pymongo
import pytest
from pydantic import ValidationError

from voxrelay.config import Settings, load_settings

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]


def test_imports_python_runtime_and_interfaces() -> None:
    """Verify isolated ARM64 Python 3.12 runtime and every planned library interface (I11, M08)."""
    resolved = str(pathlib.Path(sys.executable).resolve())
    assert sys.version_info[:2] == (3, 12), f"Expected Python 3.12, got {sys.version}"
    assert "VerityOps" not in resolved, f"Interpreter must not depend on VerityOps AI: {resolved}"
    assert platform.machine() == "arm64", f"Expected native arm64, got {platform.machine()}"

    import fastapi
    import httpx
    import langchain
    import langchain_core.documents
    import langchain_core.vectorstores
    import langchain_google_genai
    import langgraph.checkpoint.postgres.aio
    import langgraph.graph
    import langgraph.types
    import langsmith
    import langsmith.anonymizer
    import numpy
    import psycopg_pool
    import pydantic
    import pydantic_settings
    import uvicorn
    import voxrelay

    assert voxrelay.__version__ == "0.1.0"
    assert hasattr(fastapi, "FastAPI")
    assert hasattr(uvicorn, "run")
    assert hasattr(pydantic, "BaseModel")
    assert hasattr(pydantic_settings, "BaseSettings")
    assert hasattr(langgraph.graph, "StateGraph")
    assert hasattr(langgraph.types, "Command")
    assert hasattr(langgraph.types, "interrupt")
    assert hasattr(langgraph.checkpoint.postgres.aio, "AsyncPostgresSaver")
    assert hasattr(langchain_core.documents, "Document")
    assert hasattr(langchain_core.vectorstores, "InMemoryVectorStore")
    assert hasattr(langchain_google_genai, "ChatGoogleGenerativeAI")
    assert hasattr(langchain_google_genai, "GoogleGenerativeAIEmbeddings")
    assert hasattr(langsmith, "Client")
    assert hasattr(langsmith, "LangSmithSecret")
    assert hasattr(langsmith.anonymizer, "create_anonymizer")
    assert hasattr(psycopg, "AsyncConnection")
    assert hasattr(psycopg_pool, "AsyncConnectionPool")
    assert hasattr(pymongo, "AsyncMongoClient")

    # M08: PyMongo >= 4.13 floor for GA AsyncMongoClient
    major, minor, *_ = (int(part) for part in pymongo.__version__.split(".")[:2])
    assert (major, minor) >= (4, 13), f"PyMongo must be >=4.13, got {pymongo.__version__}"
    assert hasattr(numpy, "dot")
    assert hasattr(httpx, "ASGITransport")
    assert langchain is not None


def test_imports_env_template_and_git_ignore_rules() -> None:
    """Verify .env.example has exactly 8 empty canonical entries and secret paths are ignored (L03)."""
    env_example = REPO_ROOT / ".env.example"
    lines = [line.strip() for line in env_example.read_text(encoding="utf-8").splitlines() if line.strip()]
    expected = [
        "GOOGLE_API_KEY=",
        "GEMINI_MODEL=",
        "EMBEDDING_MODEL=",
        "LANGSMITH_API_KEY=",
        "LANGSMITH_PROJECT=",
        "LANGSMITH_TRACING=",
        "DATABASE_URL=",
        "MONGODB_URI=",
    ]
    assert lines == expected

    assert (REPO_ROOT / "uv.lock").is_file()
    assert (REPO_ROOT / ".python-version").read_text(encoding="utf-8").strip().startswith("3.12")

    for ignored_path in (".env", ".env.local", "03-implementation/var/mongo_recovery.jsonl"):
        res = subprocess.run(
            ["git", "check-ignore", "-q", ignored_path],
            cwd=REPO_ROOT,
            check=False,
        )
        assert res.returncode == 0, f"{ignored_path} must be gitignored"

    res_example = subprocess.run(
        ["git", "check-ignore", "-q", ".env.example"],
        cwd=REPO_ROOT,
        check=False,
    )
    assert res_example.returncode != 0, ".env.example must NOT be gitignored"


def test_config_loopback_and_namespace_validation() -> None:
    """Settings must enforce loopback-only URIs, valid namespaces, and redacted summaries (I12)."""
    with pytest.raises(ValidationError):
        Settings(
            _env_file=None,
            DATABASE_URL="postgresql://user:pass@prod.example.com:5432/db",
            MONGODB_URI="mongodb://user:pass@127.0.0.1:27019/voxrelay?authSource=admin",
        )

    with pytest.raises(ValidationError):
        Settings(
            _env_file=None,
            DATABASE_URL="postgresql://user:pass@127.0.0.1:5439/voxrelay",
            MONGODB_URI="mongodb://user:pass@remote.example.com:27017/db",
        )

    with pytest.raises(ValidationError):
        Settings(
            _env_file=None,
            DATABASE_URL="postgresql://user:pass@127.0.0.1:5439/voxrelay",
            MONGODB_URI="mongodb://user:pass@127.0.0.1:27019/voxrelay?authSource=admin",
            VOXRELAY_PG_SCHEMA="bad;DROP TABLE visits;",
        )

    settings = load_settings()
    assert settings.live_enabled is False
    assert settings.tracing_enabled is False
    summary = settings.redacted_summary()
    assert summary["pg_host"] in {"127.0.0.1", "localhost", "::1"}
    assert summary["mongo_host"] in {"127.0.0.1", "localhost", "::1"}
    assert summary["timezone"] == "Asia/Kolkata"
    assert summary["live_enabled"] is False
    assert summary["tracing_enabled"] is False
    assert settings.pg_dsn() not in str(summary)
    assert settings.mongo_dsn() not in str(summary)


async def test_postgres_live_ping_and_extensions() -> None:
    """Real PostgreSQL container accepts authenticated connection and offers btree_gist + pgcrypto (I12)."""
    settings = load_settings()
    async with await psycopg.AsyncConnection.connect(settings.pg_dsn()) as conn:
        async with conn.cursor() as cur:
            await cur.execute("SELECT 1")
            row = await cur.fetchone()
            assert row == (1,)

            await cur.execute(
                "SELECT name FROM pg_available_extensions WHERE name IN ('btree_gist', 'pgcrypto')"
            )
            exts = {r[0] for r in await cur.fetchall()}
            assert {"btree_gist", "pgcrypto"} <= exts


async def test_mongodb_live_ping_async_client() -> None:
    """Real MongoDB container accepts authenticated AsyncMongoClient ping with CSOT timeout (I12, M08)."""
    settings = load_settings()
    client: pymongo.AsyncMongoClient = pymongo.AsyncMongoClient(
        settings.mongo_dsn(),
        timeoutMS=settings.mongo_timeout_ms,
        serverSelectionTimeoutMS=settings.mongo_stage_timeout_ms,
        connectTimeoutMS=settings.mongo_stage_timeout_ms,
    )
    try:
        res = await client.admin.command("ping")
        assert res.get("ok") == 1.0
    finally:
        await client.close()


def test_fixtures_scenario_counts_overlaps_and_tc05_full() -> None:
    """Verify Ch 2 mock seed: 10 visits, 3 techs, 4 waiting, zero overlaps, 10:00 full (I13, REQ-01)."""
    import json
    import uuid
    from datetime import datetime

    scenario = json.loads((REPO_ROOT / "03-implementation" / "fixtures" / "scenario.json").read_text(encoding="utf-8"))
    meta = scenario["metadata"]
    assert meta["mock_only"] is True
    assert meta["timezone"] == "Asia/Kolkata"
    assert meta["service_day_offset_days"] == 1
    assert meta["appointment_duration_minutes"] == 60
    assert meta["offer_lifetime_minutes"] == 15
    assert meta["ivr_prompt_exact"] == "Press 1 to confirm tomorrow\u2019s visit, 2 to cancel, 3 to reschedule."

    techs = scenario["technicians"]
    customers = scenario["customers"]
    visits = scenario["visits"]
    waitlist = scenario["waiting_list"]

    assert len(techs) == 3
    assert len(customers) == 14
    assert len(visits) == 10
    assert len(waitlist) == 4

    # Validate UUIDv4 uniqueness across all entities
    all_uuids = (
        [t["technician_id"] for t in techs]
        + [c["customer_id"] for c in customers]
        + [v["visit_id"] for v in visits]
        + [w["waitlist_id"] for w in waitlist]
    )
    assert len(all_uuids) == len(set(all_uuids))
    for uid in all_uuids:
        parsed = uuid.UUID(uid)
        assert parsed.version == 4

    # Alternating EN/HI languages, unique mock phones, zero DNC
    assert [c["preferred_language"] for c in customers] == ["en" if i % 2 == 0 else "hi" for i in range(14)]
    assert len({c["phone_e164"] for c in customers}) == 14
    assert all(c["do_not_call"] is False for c in customers)

    # Verify visit durations, operating hours, zero technician/customer overlap, 10:00 full, 16:00 free
    tech_slots: dict[str, list[tuple[str, str]]] = {t["alias"]: [] for t in techs}
    customer_visits: set[str] = set()
    for v in visits:
        assert v["booking_status"] == "pending_confirmation"
        start = datetime.strptime(v["start_time_ist"], "%H:%M")
        end = datetime.strptime(v["end_time_ist"], "%H:%M")
        assert (end - start).total_seconds() == 3600
        assert "08:00" <= v["start_time_ist"] < v["end_time_ist"] <= "20:00"
        assert v["customer_alias"] not in customer_visits
        customer_visits.add(v["customer_alias"])
        slot = (v["start_time_ist"], v["end_time_ist"])
        assert slot not in tech_slots[v["technician_alias"]], f"Overlap on {v['technician_alias']} at {slot}"
        tech_slots[v["technician_alias"]].append(slot)

    # TC05 target: 10:00-11:00 must be full across all 3 technicians
    for t_alias, slots in tech_slots.items():
        assert ("10:00", "11:00") in slots, f"Expected {t_alias} booked at 10:00-11:00 for TC05"
        assert ("16:00", "17:00") not in slots, f"Expected {t_alias} free at 16:00-17:00 for REL-03"

    # Waitlist checks: C11-C14, ranks 1-4, complete details, unaccepted
    assert [w["priority_rank"] for w in waitlist] == [1, 2, 3, 4]
    assert {w["customer_alias"] for w in waitlist} == {"C11", "C12", "C13", "C14"}
    for w in waitlist:
        assert w["status"] == "waiting"
        assert w["mock_customer_accepted"] is False
        assert w["preferred_start_ist"] == "09:00"
        assert w["preferred_end_ist"] == "17:00"
        assert w["appliance_problem"] and w["address_landmark"]


def test_fixtures_knowledge_facts_and_calibration_labels() -> None:
    """Verify Ch 14 15 distinct facts, exact fees, and 12 calibration labels (I13)."""
    import json

    kb = json.loads((REPO_ROOT / "03-implementation" / "fixtures" / "knowledge.json").read_text(encoding="utf-8"))
    docs = kb["documents"]
    labels = kb["calibration_labels"]

    assert len(docs) == 15
    doc_ids = [d["doc_id"] for d in docs]
    assert len(set(doc_ids)) == 15
    assert set(doc_ids) == {f"P0{i}" for i in range(1, 9)} | {f"F0{i}" for i in range(1, 8)}

    expected_fees = {
        "P01": 350,
        "P02": 700,
        "P03": 300,
        "P04": 600,
        "P05": 350,
        "P06": 750,
        "P07": 250,
        "P08": 500,
    }
    by_id = {d["doc_id"]: d for d in docs}
    for pid, fee in expected_fees.items():
        assert by_id[pid]["fee_inr"] == fee
        assert by_id[pid]["price_verified"] is True
        assert by_id[pid]["text_en"] and by_id[pid]["text_hi"]
    for i in range(1, 8):
        fid = f"F0{i}"
        assert by_id[fid]["fee_inr"] is None
        assert by_id[fid]["price_verified"] is False
        assert by_id[fid]["text_en"] and by_id[fid]["text_hi"]

    assert len(labels) == 12
    answerable = [lb for lb in labels if lb["answerable"]]
    unsupported = [lb for lb in labels if not lb["answerable"]]
    assert len(answerable) == 6
    assert len(unsupported) == 6
    assert {lb["expected_fact_id"] for lb in answerable} == {"F01", "F02", "P03", "P01", "F03", "P08"}
    assert all(lb["expected_fact_id"] is None for lb in unsupported)
    assert any(lb["query"] == "How much will the repair cost?" for lb in unsupported)

    readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    demo_notes = (REPO_ROOT / "05-submission" / "demo-video-notes.md").read_text(encoding="utf-8")
    assert "PostgreSQL" in readme and "MongoDB" in readme
    assert "180 seconds" in demo_notes and "16.0h" in demo_notes


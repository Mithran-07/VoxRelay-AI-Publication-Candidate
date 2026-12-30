"""Capture synthetic scenarios through the real ASGI app with per-case isolated stores."""

import asyncio
import json
import os
import runpy
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID, uuid4

import httpx
import psycopg
from psycopg.rows import dict_row

from voxrelay.config import load_settings
from voxrelay.graph import create_application, thread

ROOT = Path("04-verification/evidence")
foundation = runpy.run_path(str(ROOT / "v24-codex-probes.py"))
cases = json.loads((ROOT / "codex-core-cases.json").read_text())
clock, ids = foundation["clock"], foundation["ids"]
day = clock.tomorrow_date()
aliases = {str(value): name for name, value in ids.items()}
schedule_sql = Path("03-implementation/sql/tomorrow.sql").read_text()


async def post(client, url, data, key, code=200):
    headers = {"Idempotency-Key": key}
    result = await client.post(url, headers=headers, json=data)
    assert result.status_code == code, (code, result.status_code, result.json())
    replay = await client.post(url, headers=headers, json=data)
    assert replay.status_code == code and replay.json() == result.json()
    return result.json()


async def capture(case, settings, repo, store, *, app=None, live=False):
    if not live:
        app = create_application(settings, clock)
    expected = case["expect"]
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1:8000"
        ) as client:
            assert (await client.get("/health")).status_code == 200
            url = "/api/v1/calls/simulate"
            started = await post(
                client,
                url,
                {"kind": "start", "visit_id": str(ids[case["visit"]]), "expected_version": 1},
                "start",
            )
            assert started["reply"] == cases["ivr_prompt"]
            call = started["call_id"]
            replies = [started["reply"]]
            for index, item in enumerate(case["turns"]):
                data = {"turn_id": str(uuid4())}
                if item["kind"] == "text":
                    endpoint = f"/api/v1/calls/{call}/details"
                    data["text"] = item["value"]
                else:
                    endpoint = url
                    data.update(item, call_id=call)
                code = 202 if expected["ticket"] and index == len(case["turns"]) - 1 else 200
                output = await post(client, endpoint, data, f"turn-{index}", code)
                replies.append(output["reply"])
            assert (
                output["status"] == expected["call_status"]
                and output["audit_status"] == "acknowledged"
            )
            assert output["correlation_id"] == started["correlation_id"]
            if case["id"] == "TC08":
                suppressed = await post(
                    client,
                    url,
                    {"kind": "start", "visit_id": str(ids["V8"]), "expected_version": 2},
                    "new-call",
                )
                assert (
                    suppressed["status"] == "suppressed"
                    and suppressed["correlation_id"] != output["correlation_id"]
                )
                assert cases["ivr_prompt"] not in suppressed["reply"]
            snapshot = await repo.load(UUID(call))
            assert snapshot.booking_status == expected["booking_status"]
            assert snapshot.version == 1 + expected.get("version_delta", 1)
            checkpoint = await app.state.services.worker().graph.aget_state(thread(snapshot))
            async with await psycopg.AsyncConnection.connect(
                settings.pg_dsn(),
                row_factory=dict_row,
                options=f"-c search_path={settings.pg_schema},public",
            ) as conn:

                async def rows(query, args=()):
                    return await (await conn.execute(query, args)).fetchall()

                schedule = await rows(schedule_sql, {"tomorrow_date": day})
                assert len(schedule) == 10
                row = next(r for r in schedule if r["visit_id"] == snapshot.identity.visit_id)
                assert (
                    row["booking_status"] == expected["booking_status"]
                    and not row["is_dispatchable"]
                )
                assert row["slot_state"] == "reserved"
                assert row["slot_start_ist"].endswith(cases["visits"][case["visit"]]["start"])
                pg = await rows(
                    "SELECT outcome,raw_keypad,correlation_id,reply_message FROM call_responses WHERE visit_id=%s ORDER BY created_at",
                    (row["visit_id"],),
                )
                assert (
                    pg[0]["outcome"] == expected["outcome"]
                    and pg[0]["raw_keypad"] == case["turns"][0]["value"]
                )
                assert str(pg[0]["correlation_id"]) == output["correlation_id"]
                tickets = await rows(
                    "SELECT escalation_id,reason_code,priority,status,correlation_id FROM human_escalations WHERE visit_id=%s",
                    (row["visit_id"],),
                )
                assert len(tickets) == int(bool(expected["ticket"]))
                consent = (
                    await rows(
                        "SELECT do_not_call,do_not_call_at FROM customers WHERE customer_id=%s",
                        (row["customer_id"],),
                    )
                )[0]
                assert consent["do_not_call"] == (case["id"] == "TC08")
                if consent["do_not_call"]:
                    assert (
                        consent["do_not_call_at"]
                        and len(pg) == 2
                        and pg[1]["outcome"] == "suppressed_dnc"
                    )
                assert not await rows("SELECT waitlist_id FROM waiting_list WHERE status='offered'")
                assert await rows(
                    "SELECT thread_id FROM checkpoints WHERE thread_id=%s LIMIT 1",
                    (snapshot.identity.thread_id,),
                )
            docs = await store.collection.find({}).to_list(length=10)
            assert len(docs) == (2 if case["id"] == "TC08" else 1)
            doc = next(d for d in docs if d["correlation_id"] == output["correlation_id"])
            expected_llm = live and case["id"] in {"TC03", "TC04", "TC05", "TC07"}
            assert doc["llm_invoked"] == expected_llm
            assert doc["transcript"][0]["text"] == cases["ivr_prompt"]
            assert doc["audit_revision"] == (await repo.audit_snapshot(UUID(call))).audit_revision
            human = [item.model_dump(mode="json") for item in await store.human_cases()]
            assert bool(human) == bool(expected["ticket"])
            if tickets:
                assert checkpoint.next == ("HumanHandoffWait",)
                assert tickets[0]["reason_code"] == expected["ticket"]["reason_code"]
                assert tickets[0]["priority"] == expected["ticket"]["priority"]
                assert (
                    str(tickets[0]["escalation_id"])
                    == output["ticket_id"]
                    == human[0]["escalation_id"]
                )
                assert doc["agent_decision_log"]["sent_to_human"]
            if case["id"] == "TC07":
                assert doc["rag_abstained"] and len(doc["rag_evidence"]) == 3
                assert not any(ch.isdigit() for ch in output["reply"])
            if case["id"] == "TC08":
                assert any(
                    d["correlation_id"] == suppressed["correlation_id"]
                    and all(t.get("text") != cases["ivr_prompt"] for t in d["transcript"])
                    for d in docs
                )

            def safe_schedule(r):
                return {
                    "visit": aliases[str(r["visit_id"])],
                    "technician": aliases[str(r["technician_id"])],
                    "start": r["slot_start_ist"],
                    "end": r["slot_end_ist"],
                    "booking_status": r["booking_status"],
                    "slot_state": r["slot_state"],
                    "dispatchable": r["is_dispatchable"],
                    "version": r["version"],
                    "reason": r["decision_reason"],
                }

            return {
                "case": case["id"],
                "status": output["status"],
                "http": code,
                "replies": replies,
                "correlation_id": output["correlation_id"],
                "ticket_id": output["ticket_id"],
                "postgres": safe_schedule(row),
                "responses": pg,
                "tickets": tickets,
                "consent": consent,
                "checkpoint_next": checkpoint.next,
                "mongo": doc,
                "human_cases": human,
                "extra_calls": [d for d in docs if d != doc],
                "schedule": [safe_schedule(r) for r in schedule] if case["id"] == "TC05" else [],
            }


async def main():
    os.environ.update(
        VOXRELAY_MODE="offline",
        VOXRELAY_LIVE_ENABLED="false",
        LANGSMITH_TRACING="false",
        LANGCHAIN_TRACING_V2="false",
    )
    result = {
        "commit": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
        "implementation_tree": subprocess.check_output(
            ["git", "rev-parse", "HEAD:03-implementation"], text=True
        ).strip(),
        "recorded_utc": datetime.now(timezone.utc).isoformat(),
        "simulation_clock": clock.now_ist().isoformat(),
        "mode": "offline",
        "cases": [],
    }
    for case in cases["official"]:

        async def run(settings, repo, store):
            result["cases"].append(await capture(case, settings, repo, store))

        await foundation["run_group"](run, load_settings())
        print(case["id"], "verified", flush=True)
    output = json.dumps(result, ensure_ascii=False, indent=2, default=str)
    assert not any(x in output for x in ("mongodb://", "postgresql://", "phone_e164", "api_key"))
    print("BEGIN OFFLINE EVIDENCE")
    print(output)


if __name__ == "__main__":
    asyncio.run(main())

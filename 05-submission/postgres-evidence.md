# VoxRelay AI — PostgreSQL Schema & Schedule Query Demonstration Instructions

> Offline capture on `5630c355f6546cd11fba5b3adbfd6193b485f8ce` at 2026-12-30T11:00:34.907895+00:00. The application tree matches `90eb2e2`. Each case used a fresh PostgreSQL schema and MongoDB database with the fixed clock at 2026-12-29T10:00:00+05:30. HTTP requests were replayed with the original keys. [Full records](../04-verification/evidence/offline-cases.json) · [Capture program](../04-verification/evidence/offline-capture.py)

## 1. Required Tables & Source Files
- **Applied DDL**: `03-implementation/sql/001_schema.sql`
  - **6 Official Core Tables (PDF p.2)**: `customers`, `technicians`, `visits`, `waiting_list`, `call_responses`, `final_schedule`
  - **2 Justified Supporting Tables**: `human_escalations` (stable single-consumption ticket lifecycle), `mutation_idempotency_records` (durable atomic replay ledger with composite PK `(operation_type, idempotency_key)`)
  - **Framework-Managed LangGraph Checkpoints** (created separately by `AsyncPostgresSaver.setup()`): `checkpoints`, `checkpoint_blobs`, `checkpoint_writes`, `checkpoint_migrations`
- **Key Database Invariants**:
  - `btree_gist` exclusion constraints on `final_schedule`: `excl_no_technician_double_booking` **and** `excl_no_customer_double_booking` over finite, half-open `08:00–20:00` `Asia/Kolkata` 1-hour `tstzrange` (`WHERE slot_state IN ('reserved', 'dispatchable')`).
  - Reciprocal `DEFERRABLE INITIALLY DEFERRED` 1:1 foreign keys (`fk_visits_requires_schedule` ↔ `fk_final_schedule_visit_sync`) + `chk_status_slot_state_mapping`.
  - Composite `(visit_id, customer_id)` foreign keys preventing cross-customer misassociation.
  - Persistent `customers.do_not_call` with `chk_dnc_timestamp`.
  - Two-phase waiting-list promotion (`uq_waiting_list_active_customer_day`, `uq_active_slot_offer`, `chk_promoted_requires_acceptance`).

## 2. Required Demonstration Query (`03-implementation/sql/tomorrow.sql`)
Lists tomorrow's schedule by technician in `Asia/Kolkata` timezone using Psycopg 3 parameter binding (`%(tomorrow_date)s`):

```sql
SELECT
    t.technician_id,
    t.full_name AS technician_name,
    v.visit_id,
    c.customer_id,
    c.full_name AS customer_name,
    v.appliance_type,
    lower(fs.slot_range) AT TIME ZONE 'Asia/Kolkata' AS start_ist,
    upper(fs.slot_range) AT TIME ZONE 'Asia/Kolkata' AS end_ist,
    to_char(lower(fs.slot_range) AT TIME ZONE 'Asia/Kolkata', 'YYYY-MM-DD HH24:MI') AS slot_start_ist,
    to_char(upper(fs.slot_range) AT TIME ZONE 'Asia/Kolkata', 'HH24:MI') AS slot_end_ist,
    v.booking_status,
    fs.slot_state,
    fs.is_dispatchable,
    fs.decision_reason,
    v.version
FROM final_schedule fs
JOIN technicians t ON t.technician_id = fs.technician_id
JOIN visits v ON v.visit_id = fs.visit_id
JOIN customers c ON c.customer_id = v.customer_id
WHERE fs.service_date = %(tomorrow_date)s
  AND fs.slot_state IN ('reserved', 'dispatchable')
ORDER BY t.full_name, t.technician_id, lower(fs.slot_range);
```

## 3. Exact Live Demonstration Commands

### A. Initialize & Verify Schema (Native `postgres:16-alpine` on `127.0.0.1:5439`)
```sh
docker compose up -d --wait
uv run --locked python -m voxrelay.setup init
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "\dt voxrelay.*"'
```

### B. Inspect Applied Schema Constraints (`btree_gist` & FKs)
```sh
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "\d+ voxrelay.final_schedule"'
```

### C. Execute Tomorrow's Schedule Query via Python / Psycopg 3
```sh
PYTHONPATH=03-implementation uv run --locked python -c '
import asyncio, pathlib, psycopg
from psycopg.rows import dict_row
from voxrelay.config import load_settings
from voxrelay.clock import SystemClock

async def main():
    s = load_settings()
    sql_text = pathlib.Path("03-implementation/sql/tomorrow.sql").read_text(encoding="utf-8")
    day = SystemClock().tomorrow_date()
    async with await psycopg.AsyncConnection.connect(s.pg_dsn(), row_factory=dict_row, options=f"-c search_path={s.pg_schema},public") as conn:
        async with conn.cursor() as cur:
            await cur.execute(sql_text, {"tomorrow_date": day})
            for r in await cur.fetchall():
                print(*(r[k] for k in ("technician_name", "slot_start_ist", "slot_end_ist", "customer_name", "booking_status", "is_dispatchable", "decision_reason")), sep=" | ")

asyncio.run(main())
'
```

## 4. Actual schedule and call records

The application bound the date 2026-12-30 to `tomorrow.sql` after TC05. The projection uses fixture aliases in place of names. T1, T2 and T3 all have reserved visits at 10:00. V5 remains at 09:00.

| Technician | Visit | IST interval | Booking | Slot | Dispatch | Version | Reason |
| --- | --- | --- | --- | --- | --- | --- | --- |
| T1 | V1 | 2026-12-30 09:00–10:00 | pending_confirmation | reserved | false | 1 | Initial mock booking awaiting customer confirmation. |
| T1 | V2 | 2026-12-30 10:00–11:00 | pending_confirmation | reserved | false | 1 | Initial mock booking awaiting customer confirmation. |
| T1 | V3 | 2026-12-30 11:00–12:00 | pending_confirmation | reserved | false | 1 | Initial mock booking awaiting customer confirmation. |
| T1 | V4 | 2026-12-30 12:00–13:00 | pending_confirmation | reserved | false | 1 | Initial mock booking awaiting customer confirmation. |
| T3 | V8 | 2026-12-30 09:00–10:00 | pending_confirmation | reserved | false | 1 | Initial mock booking awaiting customer confirmation. |
| T3 | V9 | 2026-12-30 10:00–11:00 | pending_confirmation | reserved | false | 1 | Initial mock booking awaiting customer confirmation. |
| T3 | V10 | 2026-12-30 11:00–12:00 | pending_confirmation | reserved | false | 1 | Initial mock booking awaiting customer confirmation. |
| T2 | V5 | 2026-12-30 09:00–10:00 | escalated_human | reserved | false | 2 | The requested time is full, so the original slot remains reserved. |
| T2 | V6 | 2026-12-30 10:00–11:00 | pending_confirmation | reserved | false | 1 | Initial mock booking awaiting customer confirmation. |
| T2 | V7 | 2026-12-30 11:00–12:00 | pending_confirmation | reserved | false | 1 | Initial mock booking awaiting customer confirmation. |

### Recorded keypad and silence events

| Case | Raw keypad | Stored outcome | Final booking | Version | Human ticket |
| --- | --- | --- | --- | --- | --- |
| TC01 | 7 | invalid_keypad | pending_confirmation | 1 | None |
| TC02 | null | no_answer | unconfirmed_no_answer | 2 | None |
| TC03 | 1 | confirmed_key_1 | contradiction_hold | 2 | contradictory_confirmation |
| TC04 | 3 | reschedule_key_3 | escalated_human | 2 | ambiguous_time |
| TC05 | 3 | reschedule_key_3 | escalated_human | 2 | slot_full_no_alternative |
| TC06 | 1 | confirmed_key_1 | escalated_human | 2 | urgent_safety_hazard |
| TC07 | 1 | confirmed_key_1 | escalated_human | 2 | unknown_price_or_faq |
| TC08 | 1 | confirmed_key_1 | dnc_hold | 2 | None |
| TC08 | null | suppressed_dnc | dnc_hold | 2 | None |

TC08 persisted do-not-call at `2026-12-29 10:00:00+05:30`. Each case had a persisted LangGraph checkpoint and zero open offers.

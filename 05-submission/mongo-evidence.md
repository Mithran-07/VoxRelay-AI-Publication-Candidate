# VoxRelay AI — MongoDB Saved Document & Human-Escalation Query Instructions

> Offline capture on `5630c355f6546cd11fba5b3adbfd6193b485f8ce` at 2026-12-30T11:00:34.907895+00:00. The application tree matches `90eb2e2`. Each case used a fresh PostgreSQL schema and MongoDB database with the fixed clock at 2026-12-29T10:00:00+05:30. HTTP requests were replayed with the original keys. [Full records](../04-verification/evidence/offline-cases.json) · [Capture program](../04-verification/evidence/offline-capture.py)

## 1. Collection, Indexes & Failure Boundary
- **Collection**: `call_audit_records` (database `voxrelay` on native `mongo:8`, `127.0.0.1:27019`, via `pymongo >= 4.13` `AsyncMongoClient`)
- **Indexes** (created by `AuditStore.ensure_indexes()`):
  - `uq_correlation_id`: `{ "correlation_id": 1 }` (unique; deterministic `_id = "corr-<correlation_id>"`)
  - `ix_visit_created`: `{ "visit_id": 1, "created_at": -1 }`
  - `ix_human_cases_created`: `{ "agent_decision_log.sent_to_human": 1, "created_at": -1 }` *(serves the official human-cases query via `IXSCAN` with zero blocking `SORT`)*
- **Recovery Spool**: `03-implementation/var/mongo_recovery.jsonl` (`0o600`, `fcntl.flock`, `os.fsync`, atomic `os.replace`, symmetric `4 MiB` / depth-`64` caps, strictly idempotent recursive redaction).

## 2. Stored TC06 document

The MongoDB driver returned UTC BSON datetimes. The fixed simulation clock governs transcript timing. The database records actual commit times.

```json
{
  "_id": "corr-1e51abea-4c54-4c24-9747-f9f61c84db19",
  "audit_revision": 3,
  "correlation_id": "1e51abea-4c54-4c24-9747-f9f61c84db19",
  "call_id": "b1c9834d-feef-41ab-88ee-c0e486fa131b",
  "visit_id": "33333333-0000-4000-8000-000000000006",
  "customer_id": "22222222-0000-4000-8000-000000000006",
  "service_date": "2026-12-30",
  "timezone": "Asia/Kolkata",
  "transcript": [
    {
      "turn_id": "577989bedadcdf86a9dcf3c990fded67c23721044bb0cbd5dce7285a18a6aaa4",
      "speaker": "agent",
      "instant": "2026-12-29 04:30:00",
      "language": null,
      "text": "Press 1 to confirm tomorrow’s visit, 2 to cancel, 3 to reschedule.",
      "keypad": null
    },
    {
      "turn_id": "bae36163-ef6e-474f-a2e8-06eda11071b2",
      "speaker": "customer",
      "instant": "2026-12-29 04:30:00",
      "language": null,
      "text": null,
      "keypad": "1"
    },
    {
      "turn_id": "8067f13b3c93a7af5e05f0a9a2b2bb03f4a3248033f0770b87a08cb0835d1858",
      "speaker": "agent",
      "instant": "2026-12-29 04:30:00",
      "language": null,
      "text": "पुष्टि दर्ज हुई है। कृपया खराबी, पास की पहचान और पसंदीदा समय बताएं।",
      "keypad": null
    },
    {
      "turn_id": "003f5d75-6413-44f0-8147-a12eac4871ff",
      "speaker": "customer",
      "instant": "2026-12-29 04:30:00",
      "language": null,
      "text": "There is a burning smell from the appliance.",
      "keypad": null
    },
    {
      "turn_id": "9274852e5ed516cf63455fc2065d48fa79342b093e5611aa02be596c9f63551c",
      "speaker": "agent",
      "instant": "2026-12-29 04:30:00",
      "language": null,
      "text": "Keep clear of the appliance. Urgent human review requested.",
      "keypad": null
    }
  ],
  "extracted_json": null,
  "llm_invoked": false,
  "extraction_source": "trustguard_deterministic_fast_path",
  "rag_evidence": [],
  "rag_abstained": false,
  "trustguard_checks": {
    "hazard": true,
    "opt_out": false,
    "source": "trustguard_deterministic_fast_path"
  },
  "decision_history": [
    {
      "event_id": "1",
      "action": "ESCALATE_HUMAN",
      "reason": "A safety concern requires urgent human review.",
      "instant": "2026-12-30 11:00:38.206000"
    }
  ],
  "created_at": "2026-12-30 11:00:38.012000",
  "updated_at": "2026-12-30 11:00:38.206000",
  "agent_decision_log": {
    "action": "ESCALATE_HUMAN",
    "one_line_reason": "A safety concern requires urgent human review.",
    "sent_to_human": true
  },
  "human_escalation_context": {
    "escalation_id": "a577eb05-8a3b-4a6b-b314-99718cf6edf5",
    "thread_id": "visit:33333333-0000-4000-8000-000000000006:call:b1c9834d-feef-41ab-88ee-c0e486fa131b",
    "reason_code": "urgent_safety_hazard",
    "priority": "critical",
    "status": "open",
    "resolution_action": null,
    "resolved_at": null
  }
}
```

## 3. Required Query: Cases Sent to a Human (Official PDF p.2)

```javascript
db.call_audit_records.find(
  { "agent_decision_log.sent_to_human": true },
  {
    _id: 0,
    correlation_id: 1,
    visit_id: 1,
    "human_escalation_context.escalation_id": 1,
    "human_escalation_context.priority": 1,
    "human_escalation_context.status": 1,
    "agent_decision_log.one_line_reason": 1,
    created_at: 1
  }
).sort({ created_at: -1 });
```

## 4. Exact Live Demonstration Commands

### A. Run Human-Cases Query via CLI (Read-Only)
```sh
uv run --locked python -m voxrelay.cli human-cases
```

### B. Verify `IXSCAN` Index Plan & Inspect One Saved Document via `mongosh`
```sh
docker compose exec -T mongodb sh -c 'mongosh --quiet -u "$MONGO_INITDB_ROOT_USERNAME" -p "$MONGO_INITDB_ROOT_PASSWORD" --authenticationDatabase admin voxrelay --eval "printjson(db.call_audit_records.find({\"agent_decision_log.sent_to_human\": true}).sort({created_at: -1}).explain(\"executionStats\").queryPlanner.winningPlan)"'
docker compose exec -T mongodb sh -c 'mongosh --quiet -u "$MONGO_INITDB_ROOT_USERNAME" -p "$MONGO_INITDB_ROOT_PASSWORD" --authenticationDatabase admin voxrelay --eval "printjson(db.call_audit_records.findOne({\"agent_decision_log.sent_to_human\": true}))"'
```

### C. Replay Any Spooled Outage Recovery Records
```sh
uv run --locked python -m voxrelay.setup replay
```

## 5. Human-case query results

The application ran the indexed human-case query separately for each case. TC01, TC02 and TC08 returned empty lists. These are the five returned records.

```json
[
  {
    "correlation_id": "381bb5d7-a011-4526-8d68-e932744763d8",
    "visit_id": "33333333-0000-4000-8000-000000000003",
    "escalation_id": "3e78aea4-8431-401c-91e6-092dd08b8565",
    "priority": "high",
    "status": "open",
    "reason": "The customer is unavailable for the confirmed time, so the visit is on hold.",
    "created_at": "2026-12-30T11:00:36.333000Z"
  },
  {
    "correlation_id": "8fa836d0-640a-4100-998b-9cde5f5f97b7",
    "visit_id": "33333333-0000-4000-8000-000000000004",
    "escalation_id": "464cf3e2-a594-48d7-945b-aeccc34245a8",
    "priority": "normal",
    "status": "open",
    "reason": "The requested time is unclear, so the original slot remains reserved.",
    "created_at": "2026-12-30T11:00:36.891000Z"
  },
  {
    "correlation_id": "1d7f01bf-0b62-4859-ac04-b9a4f7489417",
    "visit_id": "33333333-0000-4000-8000-000000000005",
    "escalation_id": "70a668c3-03ae-4826-8373-2f948921a749",
    "priority": "normal",
    "status": "open",
    "reason": "The requested time is full, so the original slot remains reserved.",
    "created_at": "2026-12-30T11:00:37.493000Z"
  },
  {
    "correlation_id": "1e51abea-4c54-4c24-9747-f9f61c84db19",
    "visit_id": "33333333-0000-4000-8000-000000000006",
    "escalation_id": "a577eb05-8a3b-4a6b-b314-99718cf6edf5",
    "priority": "critical",
    "status": "open",
    "reason": "A safety concern requires urgent human review.",
    "created_at": "2026-12-30T11:00:38.012000Z"
  },
  {
    "correlation_id": "f770ad3c-b6ee-4faf-81b5-fcd183b8b89f",
    "visit_id": "33333333-0000-4000-8000-000000000007",
    "escalation_id": "26e34733-e653-4904-9d7f-9c8ee75e495c",
    "priority": "normal",
    "status": "open",
    "reason": "No verified answer is available, so a human review is needed.",
    "created_at": "2026-12-30T11:00:38.514000Z"
  }
]
```

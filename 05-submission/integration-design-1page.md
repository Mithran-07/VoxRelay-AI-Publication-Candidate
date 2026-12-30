# VoxRelay AI — One-Page Booking-Platform Integration Design *(No Code)*

> **Purpose**: Official PDF pp. 1, 3 (`REQ-07`, `REQ-16`, `REQ-28`, 15 marks). Shows how VoxRelay AI plugs into an existing home-appliance booking platform using **illustrative platform contracts**. Real telephony (Twilio/Exotel) is **conceptual only** — zero live outbound calls are placed in this assessment.

```mermaid
flowchart LR
    BP["Existing Booking Platform<br/>(Orders, Techs, Customer CRM)"] -->|"GET /bookings?date=tomorrow<br/>POST /webhooks/booking-events"| GW["VoxRelay FastAPI Boundary<br/>(Idempotency-Key, Auth, Rate Limit)"]
    GW -->|"Confirm / Cancel / Move / Hold"| BP
    GW <-->|"Conceptual Webhook Only<br/>/webhooks/telephony/dtmf & /status"| TEL["Telephony Adapter (Conceptual)<br/>Twilio / Exotel — DNC Pre-Check"]
    GW --> CORE["VoxRelay LangGraph Core<br/>Calling -> Detail -> Decision -> HITL<br/>+ TrustGuard 8 Controls"]
    CORE --> PG[("PostgreSQL<br/>(visits, final_schedule,<br/>human_escalations)")]
    CORE --> MG[("MongoDB<br/>(call_audit_records)")]
    CORE -->|"POST /webhooks/escalations"| DESK["Operations / Safety Desk<br/>(Human Review Queue)"]
    DESK -->|"POST /api/v1/escalations/{id}/resolve"| GW
```

## 1. API Contracts (Platform <-> VoxRelay)

| Direction | Endpoint (Illustrative) | Auth / Safety | Payload & Purpose |
| --- | --- | --- | --- |
| Platform → VoxRelay | `POST /api/v1/calls/simulate` *(prod: `/calls/dispatch`)* | mTLS / HMAC + `Idempotency-Key` | Triggers visit confirmation using `external_booking_id` + `expected_version`; server enforces live DNC check before contact. |
| Platform → VoxRelay | `POST /api/v1/calls/{call_id}/details` | Service token + `Idempotency-Key` | Submits redacted customer free text (EN/HI/Hinglish) for Detail Agent extraction & RAG lookup. |
| VoxRelay → Platform | `PATCH /bookings/{external_booking_id}/status` | OAuth2 + `Idempotency-Key` | Writes back final `confirmed_dispatchable`, `rescheduled_dispatchable`, `cancelled`, `dnc_hold`, or `escalated_human` + 1-line reason. |
| VoxRelay → Platform | `POST /bookings/{external_booking_id}/consent` | OAuth2 + `Idempotency-Key` | Propagates persistent `do_not_call=true` immediately to master CRM suppression list. |
| Desk → VoxRelay | `POST /api/v1/escalations/{escalation_id}/resolve` | Operator auth + `Idempotency-Key` | Resumes paused LangGraph thread; resolution passes identical TrustGuard & PostgreSQL checks as automation. |
| Platform → VoxRelay | `POST /api/v1/waitlist/{waitlist_id}/accept` | Signed customer link + `offer_token` | Records explicit waiting-list acceptance or decline before promoting into a freed slot. |
| Read-only | `GET /api/v1/schedule/tomorrow` · `GET /health` | Internal network | Returns tomorrow's technician schedule (holds separated from dispatchable) and store readiness. |

## 2. Webhooks (Conceptual Telephony & Ops Desk)

- **`POST /webhooks/telephony/dtmf`** *(conceptual Twilio/Exotel callback)*: Signature-verified (`X-Twilio-Signature` / HMAC), maps keypad digit (`1`/`2`/`3`/invalid) + `CallSid` to `call_id`; deduplicated via `Idempotency-Key = call_sid:dtmf:turn`. Never places calls without verified consent.
- **`POST /webhooks/telephony/status`** *(conceptual)*: Maps `no-answer`, `busy`, `failed` to `CallOutcome.NO_ANSWER`, retaining the original booking non-dispatchable.
- **`POST /webhooks/escalations`** *(outbound to Ops/Safety Desk)*: Fires after PostgreSQL commits `human_escalations` AND MongoDB audit records `sent_to_human=true` (so reviewers always have full context). `priority="critical"` routes burning-smell/hazard cases straight to the emergency safety queue — with **no automated callback** if `do_not_call=true`.

## 3. Database Table Mapping

| Booking Platform Table | VoxRelay Table / Collection | Shared Key & Source of Truth |
| --- | --- | --- |
| `crm_customers` | PG `customers` | `customer_id` (`do_not_call` synced bidirectionally; most restrictive flag wins). |
| `field_technicians` | PG `technicians` | `technician_id` (`active` flag rechecked under lock on reschedule & promotion). |
| `service_bookings` | PG `visits` + `final_schedule` | `external_booking_id` ↔ `visit_id` (PG enforces `btree_gist` non-overlap + `reserved` vs `dispatchable`). |
| `booking_waitlist` | PG `waiting_list` | `waitlist_id` + `offer_token` + `offered_from_visit_id` (explicit acceptance required). |
| `comm_attempts` | PG `call_responses` | `call_id` + `correlation_id` (append-only keypad/silence/DNC suppression log). |
| `ops_tickets` | PG `human_escalations` | `escalation_id` + `thread_id` (single-consumption resolution). |
| *(Audit lake)* | Mongo `call_audit_records` | `correlation_id` (transcripts, extracted JSON, RAG evidence, decision logs). |

## 4. Failure Handling, Idempotency & Boundaries

1. **Idempotency Everywhere**: Every mutating API/webhook carries a 1–128 char printable ASCII `Idempotency-Key` bound to a SHA-256 request fingerprint in `mutation_idempotency_records`. Exact retries return stored results; changed payloads return `409 key_reused`.
2. **Database Contention & Rollback**: `READ COMMITTED` + canonical lock order (`customers -> visits -> final_schedule -> waiting_list/human_escalations`) + `SAVEPOINT` rollbacks preserve original bookings on `SlotConflictError` (`TC05`).
3. **Downstream Webhook Outage (5xx/timeout)**: Exponential backoff with jitter (e.g., 3 retries, bounded timeout) + dead-letter queue for platform ops reconciliation; never blocks or reverses committed PostgreSQL state.
4. **MongoDB Audit Outage**: Bounded `3.0s` timeout → redacted `0o600` `fcntl.flock` local recovery spool (`mongo_recovery.jsonl`) with atomic `os.replace` replay. Committed bookings stay intact; residual PG-to-`fsync` crash window is documented honestly.
5. **LLM / RAG Failure**: Bounded `10s` timeout, `0` retries → safe `llm_failure` / `unknown_price_or_faq` human escalation; **deterministic Safety Guard fast-path works even when Gemini is completely offline** (`TC06`).
6. **Consent & Privacy**: Persistent DNC checked live under lock pre-call, on waitlist offers/promotion, and on human resume; all logs, webhooks, and traces redact PII and credentials before export.

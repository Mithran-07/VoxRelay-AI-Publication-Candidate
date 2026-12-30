# VoxRelay AI — From Conversation to Coordinated Action

> **Snapshot status** · Frozen implementation commit `8417ed9` (`03-implementation` tree `d525c5a958eaae7bd8888051d65860efde8b5c9b`, lockfile SHA-256 `499a193570a7b3a4989602f945c700bb5dd25ef10a3f2ab41c779cd37b8b7597`).
> **Joint `CP8`**: `PASS_WITH_LIMITATIONS` under [ADR-014](DECISIONS.md#adr-014--frozen-implementation-acceptance-with-external-provider-limitations) · **`E101` written package**: `PASS` · **`E102` / `CP10` LangSmith trace pair**: `PASS_WITH_LIMITATIONS` (2 private synthetic AWS root traces captured; `0` Gemini calls; `$0.00` extra spend).
> **Demo video (`F111`) & final acceptance (`V112`)**: [Watch the 3-minute demonstration](https://drive.google.com/file/d/150MzB9j06YT3SjzUVT1_hr4KzWxDn7-Q/view?usp=share_link) (`demo-final.mp4`, `180 s`, `1920×1080`, `30 fps`, AAC `48 kHz`, `-16.0 LUFS`, `35` captions; technical conformance verified, `$0` extra spend). Owner end-to-end listening confirmation, timed 20-minute rehearsal, LangSmith reviewer-access choice, and final `V112` review disposition remain pending. Optional frontend UI remains deferred.

---

## 1. VoxRelay AI Introduction

**VoxRelay AI** is a two-day AI/ML internship assessment project built for **Shramii**. It automates home appliance repair visit confirmation and scheduling using **hybrid deterministic control with bounded LLM intelligence** — running entirely on mock customer data and text simulation (not live telephony or a commercial production platform).

- **Scenario baseline**: 10 visits booked for tomorrow (`Asia/Kolkata`), 3 technicians, and 4 waiting-list customers (`03-implementation/fixtures/scenario.json`).
- **Key differentiator**: **TrustGuard**, a pure deterministic 8-control Python policy module (not a fourth autonomous AI agent).

---

## 2. Problem Statement

Home appliance repair operations lose technician capacity when unconfirmed visits end in locked doors or unavailable customers. Replacing that process with an unconstrained LLM agent introduces serious operational risk: hallucinations or prompt injections can double-book technicians, invent repair prices, ignore do-not-call (DNC) requests, or emit unsafe electrical repair advice.

---

## 3. Solution Overview

VoxRelay AI separates **language understanding** from **state mutation**:

- Deterministic Python and PostgreSQL constraints own consent enforcement, keypad routing, scheduling, double-booking prevention, waiting-list promotion, and safety escalation.
- LangChain + Google Gemini handle structured extraction from English, Hindi (Devanagari), and Hinglish free text, plus grounded FAQ/price retrieval via `InMemoryVectorStore`.
- Every decision produces a concise one-line reason and is audited to MongoDB alongside transcripts, extracted fields, RAG evidence, and human-escalation context.
- This repository demonstrates **text simulation** only — real PSTN/telephony calling (Twilio/Exotel), STT, and TTS are intentionally conceptual designs documented in the one-page integration design.

---

## 4. Architecture Diagram

An **11-node LangGraph `StateGraph`** persisted by `AsyncPostgresSaver` runs behind a thin FastAPI / CLI boundary with `Idempotency-Key` enforcement (no supervisor LLM):

```text
CLI / FastAPI (127.0.0.1:8000, Idempotency-Key)
  └── LangGraph StateGraph (11 compiled nodes, AsyncPostgresSaver)
        ├── ConsentPreCheck -> CallingAgent (Deterministic Python IVR) -> AwaitKey
        ├── CollectText -> PreLLMTextGuards (TrustGuard fast-path before LLM)
        ├── DetailAgent (LangChain + Gemini 12-field JSON + InMemoryVectorStore RAG)
        ├── TrustGuardPostCheck (8 pure deterministic policy controls)
        ├── PrepareEscalation (PG ticket + hold before interrupt) -> Audit -> HumanHandoffWait
        └── DecisionAgent (Deterministic Asia/Kolkata scheduler & waitlist) -> Audit
              ├── PostgreSQL 16 (Authoritative source of truth, btree_gist exclusions)
              └── MongoDB 8 (call_audit_records: transcripts, JSON, decisions, human cases)
```

For the full 11-node Mermaid workflow matching `03-implementation/voxrelay/graph.py:232–278`, see [05-submission/agent-flow-diagram.md](05-submission/agent-flow-diagram.md).

---

## 5. Three-Agent Workflow

1. **Calling Agent** (`03-implementation/voxrelay/calling.py`) — Deterministic Python IVR. Checks live `do_not_call` before contact and delivers the exact prompt (Unicode `U+2019` apostrophe):
   > “Press 1 to confirm tomorrow’s visit, 2 to cancel, 3 to reschedule.”
   Persists every outcome (`1`, `2`, `3`, invalid keypad such as `7`, no-answer silence, and DNC suppression) in `call_responses`. Preserves bookings when no valid cancellation or reschedule instruction exists.
2. **Detail Agent** (`03-implementation/voxrelay/detail.py`, `gemini.py`, `rag.py`) — Bounded intelligence layer invoked after keys `1` or `3` once `PreLLMTextGuards` clears safety and consent. Extracts the strict **12-field `DetailExtraction` JSON** (English, Hindi, Hinglish) via `ChatGoogleGenerativeAI.with_structured_output(..., method="json_schema")` (`temperature=0.0`, `timeout=10.0s`, `max_retries=0`) and retrieves from `InMemoryVectorStore` over 15 self-authored mock FAQ/price facts (`fixtures/knowledge.json`). Abstains and escalates when answers are missing (`TC07`). **Zero direct database write tools.**
3. **Decision Agent** (`03-implementation/voxrelay/decision.py`) — Deterministic scheduler in `Asia/Kolkata` with a controllable `Clock`. Confirms valid visits, cancels and releases slots, reschedules atomically without losing the original booking on conflict (`TC05`), offers freed slots to eligible non-DNC waitlisted customers requiring explicit mock acceptance before promotion, escalates ambiguous/urgent cases via LangGraph `interrupt()`/`Command(resume=...)`, and logs a one-line reason per decision.

---

## 6. Technology Stack

| Layer | Technology |
| --- | --- |
| Runtime & Packaging | Python 3.12 (`uv` locked via `uv.lock`) |
| Orchestration | LangGraph (`StateGraph`, `AsyncPostgresSaver`, `interrupt()` / `Command(resume=...)`) |
| LLM & RAG | LangChain (`langchain-google-genai`), Gemini (`gemini-3.5-flash-lite`, `gemini-embedding-001`), `InMemoryVectorStore` |
| Observability | LangSmith (redacted client & anonymizer; disabled by default) |
| API & CLI | FastAPI, Uvicorn (`127.0.0.1:8000`), `voxrelay.cli` |
| Operational DB | PostgreSQL 16 (`postgres:16-alpine`, `psycopg` v3, `btree_gist`) |
| Audit DB | MongoDB 8 (`mongo:8`, `pymongo >= 4.13` `AsyncMongoClient`) |
| Local Infra & Tests | Docker Compose, `pytest`, `pytest-asyncio`, `httpx` |

---

## 7. TrustGuard

`03-implementation/voxrelay/trustguard.py` implements **eight pure, synchronous, independently unit-tested policy controls** (no LLM calls):

| Control | Responsibility |
| --- | --- |
| `safety` | Detects appliance hazards (e.g., burning smell, smoke, sparks) before LLM inference and routes immediately to `critical` human escalation with zero DIY repair advice. |
| `consent` | Enforces persistent `do_not_call` across calling, waiting-list offers, and promotions. |
| `action` | Ensures proposed mutations match permitted keypad/booking transitions and never silently cancel DNC holds. |
| `conflict` | Flags contradictions between keypad intent and free-text details. |
| `slot` | Validates finite 1-hour slots inside `08:00–20:00` `Asia/Kolkata` and rejects overlapping bookings. |
| `uncertainty` | Routes vague, unparsed, or unsupported FAQ/price questions to human review. |
| `privacy` | Scrubs credentials, tokens, URIs, and sensitive headers from logs and audit snapshots. |
| `injection` | Enforces delimiter isolation and flags untrusted prompt-injection instructions in text, retrieved facts, and extracted fields. |

**Independent evaluation**: `safety` and `consent` run independently (logical OR). A combined burning-smell + *"do not call me again"* message atomically commits **both** `do_not_call=TRUE` and a `critical` escalation with no unsafe instructions and no automated callback promise — even when Gemini is offline. Human resolutions pass through the same TrustGuard and PostgreSQL constraints.

---

## 8. Repository Structure

This recruiter-facing snapshot contains only the source code, setup files, locked dependencies, required test fixtures, and curated submission evidence (internal multi-agent governance trackers, duplicate planning docs, and large video binaries are excluded from this snapshot):

```text
.
├── .env.example                 # 8 canonical blank app env keys (verified by test_smoke.py)
├── .gitignore                   # Excludes .env, caches, var/, recovery spools, media
├── .python-version              # 3.12
├── DECISIONS.md                 # Key architectural decisions incl. ADR-013 & ADR-014
├── README.md                    # This guide
├── docker-compose.yml           # Local ARM64/multi-arch postgres:16-alpine + mongo:8
├── pyproject.toml               # Package manifest & pytest config
├── uv.lock                      # Locked dependency graph (SHA-256 499a1935…)
├── 03-implementation/
│   ├── fixtures/                # Mock scenario, 15-fact KB, calibration, evaluation JSON
│   ├── sql/                     # 001_schema.sql (btree_gist, FKs) + tomorrow.sql
│   ├── tests/                   # 15 pytest suites (304 offline + 3 gated live tests)
│   └── voxrelay/                # Package: calling, detail, decision, graph, trustguard,
│                                #          db, audit, gemini, rag, tracing, api, cli, setup
├── 04-verification/evidence/    # Test fixture (codex-core-cases.json) + sanitized logs
│                                # (independent-8417ed9, offline-cases, r3/r4, cp10-traces)
└── 05-submission/               # Submission package: diagram, 1-page PDF, JSONL,
                                 # PG/Mongo/LangSmith evidence, test results, review prep
```

---

## 9. Installation and Setup

### Prerequisites
- Docker Desktop running (`docker info` and `docker compose version`)
- `uv` with managed Python 3.12 (`uv python install 3.12`)

### Step 1 — Install Locked Dependencies
```sh
uv sync --locked
```

### Step 2 — Create Local Gitignored `.env` (`0600`, Loopback Only)
`docker-compose.yml` requires `VOXRELAY_PG_*` and `VOXRELAY_MONGO_*` credentials alongside the application's `DATABASE_URL` and `MONGODB_URI`. Generate a local gitignored `.env` with placeholder-free random local passwords:

```sh
uv run --locked python -c '
import os, pathlib, secrets
p = pathlib.Path(".env")
if not p.exists():
    pg_p, mg_p = secrets.token_hex(16), secrets.token_hex(16)
    lines = [
        "GOOGLE_API_KEY=",
        "GEMINI_MODEL=gemini-3.5-flash-lite",
        "EMBEDDING_MODEL=gemini-embedding-001",
        "LANGSMITH_API_KEY=",
        "LANGSMITH_PROJECT=",
        "LANGSMITH_TRACING=false",
        f"DATABASE_URL=postgresql://voxrelay_app:{pg_p}@127.0.0.1:5439/voxrelay",
        f"MONGODB_URI=mongodb://voxrelay_mongo:{mg_p}@127.0.0.1:27019/voxrelay?authSource=admin",
        "VOXRELAY_PG_USER=voxrelay_app",
        f"VOXRELAY_PG_PASSWORD={pg_p}",
        "VOXRELAY_PG_DB=voxrelay",
        "VOXRELAY_PG_PORT=5439",
        "VOXRELAY_MONGO_USER=voxrelay_mongo",
        f"VOXRELAY_MONGO_PASSWORD={mg_p}",
        "VOXRELAY_MONGO_DB=voxrelay",
        "VOXRELAY_MONGO_PORT=27019",
    ]
    fd = os.open(p, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
'
```

### Step 3 — Start Local Databases & Initialize Schema
```sh
docker compose config -q
docker compose up -d --wait
uv run --locked python -m voxrelay.setup init
```

---

## 10. Environment Configuration

`.env.example` intentionally contains **exactly 8 canonical blank keys** because `03-implementation/tests/test_smoke.py:74–87` asserts that exact template structure. The full set of configuration variables used by `docker-compose.yml`, `voxrelay/config.py`, and optional shell runs is listed below (use safe local values only; never commit `.env`):

### Canonical Keys in `.env.example`
| Variable | Purpose | Default / Safe Offline Value |
| --- | --- | --- |
| `DATABASE_URL` | Loopback PostgreSQL URI (`postgresql://<user>:<pass>@127.0.0.1:5439/voxrelay`) | Required (loopback only enforced) |
| `MONGODB_URI` | Loopback MongoDB URI (`mongodb://<user>:<pass>@127.0.0.1:27019/voxrelay?authSource=admin`) | Required (loopback only enforced) |
| `GOOGLE_API_KEY` | Google AI Studio key for optional live Gemini calls (`GEMINI_API_KEY` alias supported) | Blank / unset offline |
| `GEMINI_MODEL` | Detail Agent chat model ID | `gemini-3.5-flash-lite` |
| `EMBEDDING_MODEL` | RAG embedding model ID | `gemini-embedding-001` |
| `LANGSMITH_API_KEY` | LangSmith API key (optional) | Blank / unset offline |
| `LANGSMITH_PROJECT` | LangSmith project name (e.g., `voxrelay-ai`) | Blank / unset offline |
| `LANGSMITH_TRACING` | Enable external LangSmith tracing (`true`/`false`) | `false` (fail-closed) |

### Additional Variables for Docker Compose, Isolation & Optional Live Runs
| Variable | Used By | Purpose / Default |
| --- | --- | --- |
| `VOXRELAY_PG_USER` | `docker-compose.yml` | Required Postgres bootstrap username (no default) |
| `VOXRELAY_PG_PASSWORD` | `docker-compose.yml` | Required Postgres bootstrap password (no default) |
| `VOXRELAY_PG_DB` | `docker-compose.yml` | Postgres database name (default: `voxrelay`) |
| `VOXRELAY_PG_PORT` | `docker-compose.yml` | Loopback host port (default: `5439`) |
| `VOXRELAY_PG_SCHEMA` | `voxrelay/config.py` | Schema namespace override for isolated runs (default: `voxrelay`) |
| `VOXRELAY_MONGO_USER` | `docker-compose.yml` | Required Mongo root username (no default) |
| `VOXRELAY_MONGO_PASSWORD` | `docker-compose.yml` | Required Mongo root password (no default) |
| `VOXRELAY_MONGO_DB` | `docker-compose.yml` / `config.py` | Mongo database name (default: `voxrelay`) |
| `VOXRELAY_MONGO_PORT` | `docker-compose.yml` | Loopback host port (default: `27019`) |
| `VOXRELAY_MODE` | `voxrelay/graph.py` | `offline` (deterministic adapters) or `live` |
| `VOXRELAY_LIVE_ENABLED` | `voxrelay/config.py`, `test_live.py` | Must be `true` (with key) to enable live Gemini tests (`false` default) |
| `LANGCHAIN_TRACING_V2` | LangChain SDK | Set `false` explicitly in offline runs to prevent accidental tracing |
| `LANGSMITH_ENDPOINT` | `langsmith.Client` (shell `os.environ`) | Regional API endpoint (e.g., AWS); **must be exported in shell**, not `.env` alone |
| `LANGSMITH_WORKSPACE_ID` | `langsmith.Client` (shell `os.environ`) | Optional workspace binding; **must be exported in shell**, not `.env` alone |

---

## 11. Offline Execution

All verification below runs with **zero cloud API calls** (`$0.00` spend) against real Docker PostgreSQL 16 and MongoDB 8 containers.

### Run the Full Offline Test Suite (`304 passed, 3 skipped, 0 failed`)
```sh
VOXRELAY_MODE=offline LANGSMITH_TRACING=false LANGCHAIN_TRACING_V2=false \
  uv run --locked --offline --no-sync pytest -q -p no:cacheprovider 03-implementation/tests
```
The 3 skipped tests are live Gemini tests in `03-implementation/tests/test_live.py` gated on both `VOXRELAY_LIVE_ENABLED` and `GOOGLE_API_KEY`.

### Start the Local Offline API
```sh
VOXRELAY_MODE=offline LANGSMITH_TRACING=false LANGCHAIN_TRACING_V2=false \
  uv run --locked --offline --no-sync uvicorn voxrelay.graph:create_application --factory \
  --host 127.0.0.1 --port 8000 --workers 1
```

### Run CLI Simulation Commands (Second Terminal)
```sh
uv run --locked python -m voxrelay.cli schedule
uv run --locked python -m voxrelay.cli call V1 --keypad 1 --text "My washer leaks. Near Lake Gate. Confirm tomorrow at 9 AM."
uv run --locked python -m voxrelay.cli call V2 --keypad 2
# V2 returns an offer_token when the freed slot is offered to W1:
uv run --locked python -m voxrelay.cli accept W1 "$OFFER_TOKEN"
# V6 burning-smell hazard triggers deterministic pre-LLM escalation and returns ticket_id (decision.version=2):
uv run --locked python -m voxrelay.cli call V6 --keypad 1 --text "There is a burning smell from the appliance."
uv run --locked python -m voxrelay.cli resolve "$TICKET_ID" RETAIN_UNCONFIRMED --expected-version 2 --notes "Reviewed" --evidence "Hazard log"
uv run --locked python -m voxrelay.cli human-cases
```
*(When calling the same visit twice with different keypad inputs while its version stays `1`, pass a distinct `--key` per call — otherwise `cli.py` deterministically derives the same `Idempotency-Key` and the API returns `HTTP 409 key_reused`.)*

---

## 12. Optional Live Gemini Execution

Live model calls are **strictly opt-in** and disabled by default:
1. Export `GOOGLE_API_KEY` (or `GEMINI_API_KEY`) into your **shell environment** (never commit keys; `03-implementation/tests/test_live.py` checks `os.environ` directly without loading `.env`).
2. Export `VOXRELAY_LIVE_ENABLED=true` only when ready to incur provider usage.
3. Run the 3 gated live tests explicitly:
   ```sh
   VOXRELAY_LIVE_ENABLED=true GOOGLE_API_KEY="$GOOGLE_API_KEY" \
     uv run --locked pytest -v 03-implementation/tests/test_live.py
   ```
*(Note: `test_live.py` gates its 3 live tests via `@pytest.mark.skipif(not _live_authorized())`, not `@pytest.mark.live_llm` — running `pytest -m live_llm` selects `0` tests.)*

Because `gemini-3.5-flash-lite` can exhibit transient upstream `HTTP 503` responses or timeouts, `GeminiExtractor` enforces `timeout=10.0s`, `max_retries=0` and fails closed into safe human escalation rather than corrupting booking state.

---

## 13. Official Scenario Results (`TC01`–`TC08`)

Full step-by-step records are in [05-submission/test-case-results.md](05-submission/test-case-results.md). Summary distinguishing offline, historical live, and frozen live runs:

| Evidence Run | Code Revision | Result | Notes |
| --- | --- | :---: | --- |
| Full offline regression suite | `8417ed9` | **304 passed, 3 skipped, 0 failed** | Real Docker PG 16 + Mongo 8 (`71.57s`, 15 warnings; [log](04-verification/evidence/independent-8417ed9.txt)). |
| Official 8 scenarios (offline) | `8417ed9` | **8/8 PASS** | Deterministic adapters; [offline-cases.json](04-verification/evidence/offline-cases.json). |
| RAG calibration | `8417ed9` | **12/12 PASS** | 6 exact citations, 6 abstentions (`fixtures/calibration.json`). |
| Historical live workflow (`r3`) | `17a4398` | **8/8 PASS** | Earlier revision; [cp7-live-workflow-r3.txt](04-verification/evidence/cp7-live-workflow-r3.txt). |
| Frozen live workflow (`r4`) | `8417ed9` | **5/8 PASS** | `TC01`, `TC02`, `TC04`, `TC05`, `TC06` passed; **`TC03` exact cause unconfirmed** (assertion without logged HTTP status); **`TC07` confirmed double upstream HTTP `503`**; **`TC08` `NOT_EXECUTED`** after hard stop; [cp7-live-workflow-r4.txt](04-verification/evidence/cp7-live-workflow-r4.txt). |

Also included: **10 valid bilingual JSONL examples** (`5 EN + 5 HI`, no model fine-tuning) at [05-submission/bilingual_extraction_10.jsonl](05-submission/bilingual_extraction_10.jsonl).

---

## 14. PostgreSQL and MongoDB Rationale

| Store | Role | Data Stored | Why This Store Fits |
| --- | --- | --- | --- |
| **PostgreSQL 16** (`postgres:16-alpine`, `psycopg` v3) | Authoritative operational source of truth | `customers`, `technicians`, `visits`, `waiting_list`, `call_responses`, `final_schedule`, `human_escalations`, `mutation_idempotency_records`, LangGraph checkpoint tables | ACID transactions, composite `(visit_id, customer_id)` foreign keys, reciprocal deferred 1:1 `visits`/`final_schedule` FKs, strict `08:00–20:00` IST finite half-open `tstzrange` checks, idempotency ledger, and dual `btree_gist` exclusion constraints preventing technician and customer double-booking at commit time. |
| **MongoDB 8** (`mongo:8`, `pymongo >= 4.13` `AsyncMongoClient`) | Semi-structured conversation & audit store | Unified `call_audit_records` collection (transcripts, extracted JSON, RAG evidence, TrustGuard checks, decision logs, human-case context, monotonic `audit_revision`) | Variable-length Hindi/English transcripts and nested evidence trees fit document storage without rigid migrations. Compound index `{ "agent_decision_log.sent_to_human": 1, "created_at": -1 }` serves `human_cases` via `IXSCAN`. |

**Cross-store failure boundary**: PostgreSQL commits first. MongoDB enforces a `3.0s` whole-operation deadline, `$literal`-safe `$replaceWith` monotonic upserts (preserving `sent_to_human=true`), and a redacted `0o600`, `fcntl.flock`-serialized recovery spool (`03-implementation/var/mongo_recovery.jsonl`) so a MongoDB outage never rolls back a valid committed booking. Evidence: [postgres-evidence.md](05-submission/postgres-evidence.md) · [mongo-evidence.md](05-submission/mongo-evidence.md).

---

## 15. LangSmith Evidence

Two **genuine synthetic offline application root spans** were captured against real local PostgreSQL 16 and MongoDB 8 in a private AWS LangSmith workspace (`voxrelay-ai`, `0` Gemini calls, `$0.00` extra spend). See [05-submission/langsmith-traces.md](05-submission/langsmith-traces.md) and [04-verification/evidence/cp10-traces.txt](04-verification/evidence/cp10-traces.txt):

| Trace | Run ID | Status | Duration | Verified Outcome |
| --- | --- | :---: | :---: | --- |
| `trace-success` | `01a2c7d1-9a83-7352-8591-a303ac4b680c` | `success` | `182.94 ms` | Visit `V1` committed `confirmed_dispatchable` (v2, 15 checkpoints, 1 Mongo doc). |
| `trace-failure` | `01a2c7d1-df95-733f-a6ad-6ad0c74863f9` | `error` | `36.03 ms` | Changed keypad payload under reused idempotency key raised genuine `IdempotencyConflictError`; original booking preserved (`pending_confirmation`, v1, 9 checkpoints, 1 Mongo doc). |

**Important disclosures**:
- Both runs are **root spans only** (`ls_run_depth=0`, `parent_run_id=None`) — no nested agent-level child spans or live Gemini latency are claimed.
- Both live inside a **private workspace** (`HTTP 401` unauthenticated, `shared_link=None`), subject to **14-day retention** (`shortlived` tier, expiring `~2027-01-13`).
- The private remote `trace-failure` traceback contains a local project directory path (no secrets or customer PII). Public sharing has **not** been enabled; reviewer access follows owner approval.

---

## 16. Integration Design

The verified single-page A4 integration design covers booking-platform REST APIs, conceptual Twilio/Exotel webhooks, database table mapping, failure handling/DLQ, and rollout considerations (no code):

- PDF: [05-submission/integration-design-1page.pdf](05-submission/integration-design-1page.pdf) (1 A4 page, SHA-256 `1d5b0d76…`)
- Source Markdown: [05-submission/integration-design-1page.md](05-submission/integration-design-1page.md)

---

## 17. Demo Video

Large media binaries are intentionally kept out of Git history.

- **3-minute demo video**: [Watch the 3-minute demonstration](https://drive.google.com/file/d/150MzB9j06YT3SjzUVT1_hr4KzWxDn7-Q/view?usp=share_link) (`demo-final.mp4`, `180 s`, `1920×1080`, `30 fps`, H.264 / AAC `48 kHz`, `-16.0 LUFS`, Siri Natural Riya voiceover, `35` updated captions, full decode with zero errors, SHA-256 `73986debcaa0b219c73ad9ea51c36e3f643dd14d1bcedc993ef915eb3ba51b22`). *Mock data and text simulation only.*
- **Storyboard & narration reference**: [05-submission/demo-video-notes.md](05-submission/demo-video-notes.md)
- **20-minute technical review prep**: [05-submission/review-prep-20min.md](05-submission/review-prep-20min.md)

---

## 18. Known Limitations

- **Simulation only**: Mock customer data and text simulation; no live PSTN telephony (Twilio/Exotel), STT/TTS, cloud deployment, or model fine-tuning.
- **External provider instability (`ADR-014`)**: Frozen live workflow `r4` (`8417ed9`) passed `5/8` (`TC03` exact cause unconfirmed; `TC07` double upstream HTTP `503`; `TC08` `NOT_EXECUTED`). Joint `CP8` closed `PASS_WITH_LIMITATIONS` based on `304/304` offline verification, `8/8` offline scenarios, and fault-injection evidence.
- **Partial internal extraction benchmark (`ADR-013`)**: Stopped at `E08` (`E01`–`E07` passed, `E08` double HTTP `503`, `E09`–`E15` `NOT_EXECUTED`). Devanagari time-with-minutes offline edge gap noted.
- **Residual PG-to-Mongo crash window**: Without a distributed transactional outbox/CDC service (out of 2-day scope), a hard `SIGKILL` between PostgreSQL `COMMIT` and recovery-spool `fsync` could drop that audit document while PostgreSQL state stays consistent.
- **Prompt-injection posture**: Delimiter isolation, zero LLM DB tools, and deterministic TrustGuard checks reduce blast radius, but complete prompt-injection immunity is **not** claimed.
- **LangSmith trace constraints**: Private authenticated root spans only, 14-day retention (`~2027-01-13`), local project path inside remote `trace-failure` traceback, and no live Gemini inference latency.
- **Licensing**: No software license has been granted yet; repository terms are pending owner authorization.

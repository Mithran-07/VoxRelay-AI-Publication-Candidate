# DECISIONS.md — VoxRelay AI Architecture Decision Records (ADRs)

This file records frozen architecture decisions made during CP0, alternatives rejected, rationale, consequences, and unresolved assumptions.

---

## ADR-001: Hybrid Deterministic Control with Bounded LLM Intelligence (3 Agents, No Supervisor LLM)
- **Status**: Frozen (CP0)
- **Decision**: Implement a 3-agent LangGraph `StateGraph`:
  1. **Calling Agent**: Deterministic Python IVR state/keypad handler.
  2. **Detail Agent**: LangChain + verified Gemini cloud model (structured JSON extraction + bilingual EN/HI understanding + grounded FAQ/price RAG). Zero direct database mutation capability.
  3. **Decision Agent**: Deterministic Python scheduler, waiting-list allocator, and escalation router.
- **Alternatives Rejected**: Supervisor LLM orchestrator; 4th autonomous TrustGuard LLM agent; LLM tool-calling with direct SQL/DB write access.
- **Rationale**: Maximizes deterministic testability for the 30-mark "Logic and test-case handling" rubric, prevents hallucinated bookings/prices, and minimizes Gemini token consumption.
- **Consequences**: All state transitions and DB mutations remain strictly deterministic and auditable; free-text nuance is bounded to validated Pydantic schemas from the Detail Agent.

## ADR-002: TrustGuard as a Lightweight Deterministic Python Policy Module
- **Status**: Frozen (CP0)
- **Decision**: Build TrustGuard as a single, independently testable Python policy package (`Action Validator`, `Conflict Guard`, `Slot Guard`, `Consent Guard`, `Safety Guard`, `Uncertainty Guard`, `Privacy Guard`, and untrusted-input prompt-injection boundaries).
- **Alternatives Rejected**: Separate microservice; LLM-based guardrail agent; importing/merging prior project codebases (VerityOps AI, Sentinel Vault, MergeFlow AI, Viveka AI).
- **Rationale**: Provides a clear, interview-defensible engineering differentiator within a 2-day budget without introducing distributed-system failure modes or unverified code reuse.
- **Consequences**: Safety fast-path (e.g., burning smell in EN/HI) works even if Gemini API is down; human resolution paths pass through the exact same TrustGuard + DB validation rules as automated actions.

## ADR-003: CLI Baseline First; Optional Browser UI Strictly Deferred to CP9
- **Status**: Frozen (CP0)
- **Decision**: Build a CLI text + simulated IVR interface (Hindi and English, mock data only) wrapped over a FastAPI boundary as the mandatory baseline. Defer any minimal browser UI to CP9 strictly after CP8 mandatory acceptance passes.
- **Alternatives Rejected**: React/Next.js frontend in early checkpoints; live Twilio/Exotel telephony; STT/TTS audio pipelines.
- **Rationale**: Official PDF page 1 explicitly states *"With only 2 days, a text simulation is enough"* and page 2 allows text simulation. Avoiding frontend/telephony scope creep protects all 100 rubric marks.
- **Consequences**: Live telephony is documented conceptually in the 1-page integration design (`CP10`) only.

## ADR-004: PostgreSQL as Authoritative Operational Store with `btree_gist` Exclusion Constraints
- **Status**: Frozen (CP0; hardened in CP0-R; DDL runtime verification in CP2)
- **Decision**: Use PostgreSQL (via `psycopg` v3 under `READ COMMITTED` with canonical lock ordering) for the 6 core PDF entities (`customers`, `technicians`, `visits`, `waiting_list`, `call_responses`, `final_schedule`), justified operational tables (`human_escalations` and lightweight `mutation_idempotency_records` ledger with `(operation_type, idempotency_key)` PK for durable replay outcomes), plus LangGraph framework-managed checkpoint tables documented separately. Enforce non-overlapping technician **and** customer slots via `btree_gist` partial exclusion constraints on finite IST half-open `tstzrange` (`'[)'`, `service_date + time '08:00'` to `service_date + time '20:00'` `Asia/Kolkata`), bidirectional 1:1 `visits`/`final_schedule` consistency via reciprocal deferred FKs + state-mapping CHECK, single active waitlist row per customer/day, and offer-token-bound mock acceptance. Distinguish `reserved`, `dispatchable`, and `released` states.
- **Alternatives Rejected**: SQLite substitution; application-only overlap checks without DB locking/constraints; single boolean `confirmed` flag.
- **Rationale**: Directly enforces PDF p.2 invariant (*"Make sure the same technician slot cannot be booked twice"*) even under concurrent requests, prevents cross-row divergence (`H02`), prevents duplicate customer promotions (`H03`), ensures durable idempotency (`H04`), and prevents unresolved contradictions (`TC03`) from dispatching technicians.
- **Consequences**: Requires PostgreSQL `btree_gist` extension (bundled in official `postgres:16-alpine` / `postgres:17-alpine` images; must be verified on startup in CP1/CP2).

## ADR-005: MongoDB via PyMongo `>=4.13` `AsyncMongoClient` + Bounded CSOT Timeout & Monotonic Local Recovery Replay
- **Status**: Frozen (CP0; hardened in CP0-R)
- **Decision**: Use MongoDB via `pymongo` `>=4.13` (`4.20.3` checked, GA `AsyncMongoClient`) to store call transcripts, extracted structured JSON (explicitly labeling deterministic fast-path vs LLM extraction), agent decision logs, monotonic `audit_revision`, and human escalation context linked by shared `correlation_id`. Keep PostgreSQL authoritative; apply whole-operation CSOT timeout (`timeoutMS=3000`) plus `asyncio.wait_for` alongside stage timeouts so MongoDB outages cannot roll back or corrupt a committed valid booking. Write handoff audit records **before** `interrupt()` (`H07`), preserve `sent_to_human=true` across resolution, and use monotonic `audit_revision` conditional upserts. On MongoDB failure, redact via Privacy Guard before writing `0o600` `fcntl.flock`-serialized `mongo_recovery.jsonl` for atomic-replace replay.
- **Alternatives Rejected**: Deprecated `motor` driver; pre-GA PyMongo async releases (`<4.13`); distributed transactional outbox/Kafka/Debezium service; faking MongoDB with JSON files during normal runs.
- **Rationale**: PyMongo `>=4.13` provides GA async support without deprecated Motor; whole-operation timeouts + locked monotonic replay achieve resilience within a 2-day internship scope.
- **Consequences**: Residual crash-consistency window (up to the ~3s bounded timeout between PG commit and recovery `fsync`) exists if the process crashes hard; disclosed explicitly in `DATABASE-DESIGN.md` and `README.md`.

## ADR-006: Genuine LangGraph Human Handoff via `interrupt()` + `Command(resume=...)` with Replay Safety
- **Status**: Frozen (CP0; hardened in CP0-R)
- **Decision**: Use LangGraph 1.x `StateGraph` with `AsyncPostgresSaver` (`langgraph-checkpoint-postgres`, dedicated `autocommit=True` + `dict_row` connection), dynamic `interrupt()`, and `Command(resume=...)` keyed by deterministic `thread_id`. Separate `prepare_escalation` (atomic PG ticket + hold + optional DNC + conflict `SELECT` lookup skipping repeat hold writes, followed by MongoDB handoff audit before waiting) from a pure zero-mutation `human_handoff_wait` node (`interrupt()`). Enforce single-consumption resolution under `SELECT ... FOR UPDATE` (`WHERE status IN ('open', 'in_review') AND resolution_idempotency_key IS NULL`) paired atomically with `mutation_idempotency_records`, TrustGuard, and PostgreSQL invariants.
- **Alternatives Rejected**: Fake string-flag "human handoff" without graph pause/resume; side-effect calls placed inside the `interrupt()` node; unguarded `ON CONFLICT DO NOTHING` without existing-row lookup.
- **Rationale**: LangGraph 1.x re-executes the interrupted node from the start upon resume; explicit upstream idempotency + pure wait node + single-consumption resolution prevent duplicate tickets, duplicate mutations, or stale hold reinstatement while delivering a genuine HITL workflow.
- **Consequences**: Every human escalation creation and resolution carries durable idempotency keys and canonical request fingerprints verified in `CP2`/`CP6`/`CP7`.

## ADR-007: Verified Current Gemini Cloud Models (Replacing Retired/Deprecated Models)
- **Status**: Candidate Frozen (CP0; live `models.list()` check pending `GOOGLE_API_KEY` in CP1/CP4)
- **Decision**:
  - Reject retired `text-embedding-004` (shut down Jan 14, 2026) and deprecated/auto-rerouted `gemini-2.5-flash` (Dec 1, 2026).
  - Select **`gemini-3.5-flash-lite`** (fallback candidate: `gemini-3.1-flash-lite`) via `langchain-google-genai` 4.x (`google-genai` SDK) for Detail Agent structured JSON extraction.
  - Select **`gemini-embedding-001`** (fallback candidate: `gemini-embedding-2`) for FAQ/price-list embeddings.
- **Alternatives Rejected**: Hardcoding unverified model strings from stale research reports; local open-weight models; multiple LLM providers.
- **Rationale**: Official Google AI documentation (`ai.google.dev`) confirms `text-embedding-004` returns 404 and `gemini-2.5-flash` is deprecated/rerouted. A single Flash-Lite model keeps cost minimal (~$0.05–$0.25 for the full assignment).
- **Consequences**: Final model IDs remain **Unverified Assumptions** against the owner's specific Google AI Studio account tier until `GOOGLE_API_KEY` is configured and zero-cost `client.models.list()` is run.

## ADR-008: Minimal Grounded RAG Using `InMemoryVectorStore` + Empirical Calibration
- **Status**: Frozen (CP0)
- **Decision**: Use a small, self-authored mock FAQ and appliance repair price list loaded as LangChain `Document` objects into `langchain_core.vectorstores.InMemoryVectorStore` with Gemini embeddings and `similarity_search_with_score`. Calibrate abstention behavior empirically in CP4 against a small answerable + unanswerable evaluation set rather than inventing an arbitrary universal cosine threshold.
- **Alternatives Rejected**: External vector databases (Pinecone/Qdrant/Chroma/pgvector), BM25/hybrid search, cross-encoder rerankers, hardcoded uncalibrated similarity thresholds.
- **Rationale**: Matches official PDF scope (*"short FAQ and price list that you write"*) and CP0-H constraints cleanly with minimal operational overhead.
- **Consequences**: If baseline retrieval fails empirical calibration on Hindi/English queries in CP4, escalation to owner is required before adding extra retrieval components.

## Resolved & Active Owner Decisions (Updated 2026-12-29 — Phase 1 Foundation Authorization)
1. **Missing Advisory Research Docs (`ACCEPTED_LIMITATION`)**: Technical Deep Research V1.0, Shramii Corporate Intelligence & Engineering Alignment Report, and Technical Deep Research V2.0 are absent from `01-research/`. **Owner Decision (2026-12-29)**: Formally recorded as **`ACCEPTED_LIMITATION`**; planning baseline frozen on the 3-page Official PDF + 20-chapter master specification, 48-page blueprint, implementation contracts, autonomous execution plan, and acceptance matrix without repeating general research.
2. **Host Prerequisites (`H01` — Resolved)**: Owner explicitly authorized launching Docker Desktop (`open -a Docker`), installing `uv` (`brew install uv`), and installing independent ARM64 Python 3.12 (`uv python install 3.12`). Verified `Docker 29.10.1 aarch64`, `Compose v5.8.1`, `uv 0.14.0`, and independent managed Python `3.12.16` (`<uv-managed-python-3.12.16-arm64>`) with zero changes to `VerityOps AI`.
3. **ADR-009 Parameters Accepted**: Owner accepted the 1-hour mock appointment duration and 15-minute waiting-list offer lifetime subject to implementation verification (implemented and author-tested in CP2 `D21`/`D22`; awaiting independent Codex verification at `V24`).
4. **Phase 1 Authorization, Ownership Boundaries & Stop Boundary**: Owner authorized `P01` reconciliation/closure, `CP1` (`I11`–`I13`), `CP2` (`D21`–`D23`), and independent Codex verification at `V24`. Owner explicitly confirmed the v2.0 boundaries: Codex owns the three agents, core business logic, scheduling policy, LangGraph, and official scenario tests; Antigravity must not overwrite Codex-owned files; Gemini remains primary and Sarvam API remains an inactive backup; zero billable API calls, external Git pushes, deployment, or publication. `CP3` and subsequent implementation tasks remain unauthorized until `V24` passes and Phase 2 is authorized.
5. **Remaining Future Prerequisites (Before CP4 / CP10)**:
   - **Gemini Account Tier & Exact Model Quotas**: Exact RPM/TPM and available model IDs depend on the owner's Google AI Studio billing tier once local gitignored `.env` receives `GOOGLE_API_KEY` and explicit cloud budget approval is granted before `A43`.
   - **LangSmith Tracing Authorization**: Remains disabled (`LANGSMITH_TRACING=false`) until CP10 `E102` authorization.

## ADR-009 — Versioned engineering reference and controlled continuation

2026-12-29 · CP0 planning. The master engineering specification v1.0 consolidates the assignment, existing decisions and CP0-R corrections. Its companion contracts, plan, JSON and acceptance matrix provide the implementation reference. The design retains the six core tables, human escalation table and CP0-R supporting mutation ledger. Checkpoint tables stay framework-managed.

The blueprint proposes a one-hour mock visit, a 15-minute offer lifetime, explicit non-null acceptance tokens and a unique active offer per technician and interval. These implementation details support deterministic tests and close null and stale-offer gaps. Verify them at CP2 and CP5. Preserve the 08:00–20:00 IST service window and reciprocal deferred constraints.

The owner may explicitly authorize a named phase in advance. That grant permits routine tasks only after prerequisites and review gates. It does not activate itself or authorize expenditure, deployment or submission. The mandatory path skips CP9 by default and preserves the CP0-R contingency. CP1 and autonomous execution are currently held.

## ADR-010 — CP0-M engineering ownership

2026-12-29 · Owner mandate. Supersedes the earlier division of engineering work. The v2.0 master, 14 component specifications, shared contracts and file ownership matrix govern future implementation. Codex owns agent behaviour, scheduling, LangGraph, handoff and core tests. Antigravity owns the supporting systems and submission work. The two tools review one another. No self-review qualifies as independent acceptance.

CP4-A and CP4-B may use typed doubles in parallel. CP6-A and CP6-B may do the same. Require integrated runtime evidence before the joins. Preserve the CP0-R database design, local text scope and authorization gates. Sarvam credits remain a backup resource outside active implementation. This decision changes responsibilities only. It does not release implementation.

## ADR-011 — Deferred CP9 Optional Frontend Design Amendment (ConformaIndic-Inspired)

- **Status**: Deferred Design Amendment (2026-12-29 · Owner instruction; **NOT implemented now**; strictly contingent on `CP8` `PASS` and optional `CP9` authorization)
- **Reference**:
  - Owner's previous ConformaIndic Figma design: `<deferred-cp9-figma-reference>`
  - Exported local visual reference archive referenced by owner: `VoxRelay AI frontend .zip` *(Verified Fact as of 2026-12-29: not yet present inside `<workspace-root>` or its parent directory; must be placed and inspected only when `CP9` specification authoring is authorized after `CP8` `PASS` — never fabricated or assumed).*
- **Design Intent for Deferred CP9 Specification**:
  - Preserve the copper-and-charcoal visual theme, premium translucent 3D orb, state-dependent colors, smooth transitions, responsive layouts, and `prefers-reduced-motion` accessibility support.
  - **Backend Truth Invariant**: The orb and all UI state indicators MUST reflect actual committed backend outcomes (real PostgreSQL, MongoDB, LangGraph, and TrustGuard states via the existing FastAPI endpoints — never simulated, fabricated, or client-side scheduling logic).
- **Strict Scope & Schedule Protection**:
  - **Do NOT implement any frontend code now.** Zero frontend files are added during `CP1`–`CP8`.
  - Prepare a separate detailed CP9 frontend specification only at `CP9` (`U91`), strictly **after** mandatory functional acceptance (`CP8` / `V81`) achieves joint `PASS` and the owner grants explicit optional CP9 authorization with surplus time beyond protected contingency.
  - `CP9` must never delay mandatory submission deliverables (`CP10`–`CP11`); `E101` depends directly on `V81` regardless of `U91`.
  - **Ownership Hygiene**: `02-architecture/component-specifications/13-OPTIONAL-FRONTEND.md` is Codex-owned per `02-architecture/FILE-OWNERSHIP-MATRIX.md` v2.0 and was intentionally NOT modified by Antigravity during Phase 1; this amendment is recorded in shared `DECISIONS.md` so Codex and Antigravity can align the separate CP9 specification if and when CP9 is authorized.

## ADR-012 — Temporary Reviewer Substitution for Blocking Gate `V24`

- **Status**: Active Temporary Governance Exception (2026-12-29 · Explicit owner authorization)
- **Context**: Codex exhausted its usage allowance while blocking gate `V24` (`CP2` database integrity review) remained pending on baseline commit `16d732d`, and Antigravity had ~21% of its five-hour allowance remaining.
- **Decision**:
  - Owner authorized a temporary substitution of the Codex `V24` reviewer with a fresh Antigravity review session executing full v2.0 conformance checks, the 31-test suite against real PostgreSQL and MongoDB, focused adversarial verification across 7 operational/recovery domains, and regression checks of the 13 previously remediated defects.
  - Record the provisional review verdict in `04-verification/CP2-ALTERNATE-REVIEW-RESULT.md`.
- **Mandatory Integrity Constraints**:
  - This provisional Antigravity review MUST NOT be represented as independent cross-model Codex certification.
  - Independent cross-model Codex certification (`04-verification/CP2-CODEX-RESULT.md`, Codex-owned per `FILE-OWNERSHIP-MATRIX.md` v2.0) remains explicitly **`PENDING`** until Codex allowance recovers.
  - `CP3` and all Phase 2 tasks remain unauthorized until the provisional review passes and the owner explicitly authorizes Phase 2.
  - Zero Codex-owned files are modified by this substitution.

## ADR-013 — Internal extraction benchmark disposition

**Owner-approved · 2026-12-30 UTC · Effective for the frozen candidate only**

The owner accepts incomplete coverage of the additional 15-case live extraction benchmark as a documented, nonblocking limitation. This supersedes the all-15 release condition in `02-architecture/component-specifications/10-GEMINI-LANGCHAIN.md#15-acceptance-criteria` *(internal archive)* for this candidate. The benchmark remains useful for evaluation. Its completion is no longer a prerequisite for V81 or submission. All official Shramii requirements remain mandatory.

- **Scope** · `8417ed96bc3eff5a35d64ccc7be182e37375dab5` · tree `d525c5a958eaae7bd8888051d65860efde8b5c9b` · independent certification `5fd6a6b`. V64 and V65 PASS. The clean offline run passed 304 tests with three live skips and zero failures. All eight official scenarios passed offline. RAG calibration remains 12/12 PASS on unchanged retrieval components.
- **A43** · PASS_WITH_LIMITATIONS for acceptance. E01–E07 PASS. E08 BLOCKED by two consecutive upstream HTTP 503 responses. E09–E15 NOT_EXECUTED. E11 passed offline and awaits live verification. The [original run](04-verification/evidence/cp4-eval-live-r4.txt) retains its exit status and partial results.
- **Separate workflow** · [8/8 live PASS](04-verification/evidence/cp7-live-workflow-r3.txt) belongs to `17a4398`. Live TC01–TC08 on `8417ed9` remain NOT_EXECUTED. Prioritize one bounded attempt after separate authorization. If provider availability prevents completion, preserve the partial evidence and obtain an explicit owner decision on this workflow before joint acceptance.
- **Authority** · This decision authorizes local tracking only. V81 requires both reviewer verdicts. E101, E102, F111 and V112 retain their delivery gates, including a verified one-page design, two genuine LangSmith traces and the three-minute demo. *(Joint V81 plan archived in internal `04-verification/CP8-CODEX-RESULT.md#joint-v81-plan-for-helium`.)*

## ADR-014 — Frozen Implementation Acceptance with External Provider Limitations

**Owner-approved · 2026-12-30 UTC · Independent Codex verification complete**

The owner accepts the combined evidence for `8417ed96bc3eff5a35d64ccc7be182e37375dab5` and tree `d525c5a958eaae7bd8888051d65860efde8b5c9b`. The official assignment permits text simulation. V24, V64 and V65 passed. Certification `5fd6a6b` records 304 offline tests passed, three live skips, zero failures and all eight official scenarios passed. RAG calibration remains 12/12. ADR-013 continues to govern the additional extraction benchmark.

- **Live evidence** · [Earlier 8/8](04-verification/evidence/cp7-live-workflow-r3.txt) belongs to `17a4398`. [Frozen r4](04-verification/evidence/cp7-live-workflow-r4.txt) remains 5/8, exit 1. TC01, TC02, TC04, TC05 and TC06 passed. TC03 and TC07 failed. TC08 was NOT_EXECUTED. TC03 timeout is plausible and unconfirmed. TC07 received two HTTP 503 responses and stopped after one retry.
- **Verification** · Local fault injection reproduced both failed assertions with reserved holds, one human ticket and one audit document per case after replay. No blocking implementation defect was identified. *(Independent V81 record archived in internal `04-verification/CP8-CODEX-RESULT.md`.)*
- **Release exception** · The original CP8 PASS-only rule remains the default. For this frozen tree only, the owner accepts **joint PASS_WITH_LIMITATIONS** as sufficient to enter mandatory submission preparation through E101. Codex records PASS_WITH_LIMITATIONS. Antigravity must independently reconcile its earlier BLOCKED verdict and record a compatible decision. Until both verdicts agree, the joint transition remains BLOCKED. Any unresolved defect or disagreement stops progression.
- **Boundaries** · The exception preserves every failed or unexecuted result. It authorizes no additional provider expenditure, model substitution, uploads, optional UI or publication. The verified one-page design, genuine trace pair, three-minute demo, review preparation and final joint acceptance retain their original requirements.

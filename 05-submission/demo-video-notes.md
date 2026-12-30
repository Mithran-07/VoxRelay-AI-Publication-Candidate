# VoxRelay AI — Three-Minute Demo Video Storyboard & Narration Script

> **Status**: Script & storyboard reference (`E102` LangSmith trace pair is **`PASS_WITH_LIMITATIONS`** — 2 private synthetic AWS root spans captured; final video [Watch the 3-minute demonstration](https://drive.google.com/file/d/150MzB9j06YT3SjzUVT1_hr4KzWxDn7-Q/view?usp=share_link) rendered & uploaded at `180.000 s`, `1920×1080`, `30 fps`, AAC `48 kHz`, `-16.0 LUFS`, `35` captions; owner listening confirmation & timed rehearsal remain pending). Joint `CP8` closed as **`PASS_WITH_LIMITATIONS`** under **ADR-014**; optional `CP9` remains deferred.
> **Target Runtime**: **<= 180 seconds (2:55 recommended buffer)** · Resolution: `1920x1080` · Audio: clear narration, zero secrets/`.env` values on screen.

---

## Storyboard & Timed Narration Script

| Time | Visual on Screen | Live Command / Artifact | Narration Script (Read Aloud) |
| --- | --- | --- | --- |
| **`0:00–0:20`** *(20s)* | Title card + Agent Flow Diagram (`05-submission/agent-flow-diagram.md`) + `schedule` output showing 10 visits, 3 techs, 4 waitlist | `uv run --locked python -m voxrelay.cli schedule` | *"Hi, this is VoxRelay AI — from conversation to coordinated action. Our scenario has 10 tomorrow visits, 3 technicians, and 4 waiting-list customers using mock data only. We use a 3-agent LangGraph architecture: deterministic Calling and Decision agents, a bounded Gemini Detail Agent with grounded RAG, and TrustGuard — an 8-control deterministic safety and policy module."* |
| **`0:20–0:55`** *(35s)* | CLI simulation showing exact `U+2019` IVR prompt, English confirm (`V1`), and Hindi detail text converted into exact 12-field JSON | `voxrelay call V1 --keypad 1 --text "..."` + Hindi example | *"First, the Calling Agent delivers the exact required IVR prompt and saves every keypad choice, wrong key, or unanswered call. When a customer confirms with 1 or reschedules with 3, the Detail Agent collects the problem, landmark, and time slot in English or Hindi and outputs a validated 12-field JSON schema — with zero direct database mutation access."* |
| **`0:55–1:25`** *(30s)* | Cancellation freeing slot (`V2`), explicit waiting-list acceptance (`W1`), and full-slot rejection preserving original booking (`TC05`) | `voxrelay call V2 --keypad 2`, `voxrelay accept W1 <token>`, `voxrelay call V5 --keypad 3 --text "Washer leaks. Near Lake Gate. Move to 10 AM."` | *"When a customer cancels, the Decision Agent frees the slot and offers it to the top eligible waiting-list customer — promoting only after recorded mock acceptance. The availability check finds all three technicians occupied at 10:00 and preserves the original booking. PostgreSQL also enforces non-overlap for competing writes."* |
| **`1:25–1:55`** *(30s)* | `TC07` unknown repair cost abstention, `TC06` burning-smell critical handoff (plus offline safety), and `TC08` DNC opt-out blocking a second call | `voxrelay call V7`, `V6`, `V8` (two sequential calls) | *"On edge cases: unknown repair cost triggers real `InMemoryVectorStore` retrieval, quotes zero invented prices, and escalates. A burning smell halts routine scheduling via TrustGuard’s deterministic fast-path — even if the LLM is offline — with zero DIY repair advice. And saying 'Do not call me again' persists DNC, holds the booking safely without silently cancelling, and suppresses future calls."* |
| **`1:55–2:20`** *(25s)* | PostgreSQL schema highlight (`btree_gist`, reciprocal 1:1 FKs) and live `tomorrow.sql` output grouped by technician | `03-implementation/sql/tomorrow.sql` | *"PostgreSQL is our authoritative operational store because scheduling demands ACID transactions and database-enforced non-overlap. Here is tomorrow’s schedule by technician in `Asia/Kolkata`, clearly separating `reserved` holds from `dispatchable` visits."* |
| **`2:20–2:42`** *(22s)* | MongoDB saved `call_audit_records` document + live `human-cases` query output | `voxrelay human-cases` | *"MongoDB stores rich bilingual transcripts, extracted JSON, RAG evidence, and decision logs linked by `correlation_id`. Outages fall back to a redacted `0600` local recovery spool so committed bookings never roll back. Here is the indexed query finding cases sent to a human."* |
| **`2:42–3:00`** *(18s)* | Quick scroll across `test-case-results.md`, `bilingual_extraction_10.jsonl` (10 lines), 2 LangSmith trace tabs (success + error), and `integration-design-1page.pdf` | `05-submission/` artifacts | *"To wrap up: all 8 official test cases, 10 valid bilingual JSONL examples with no model training, one successful and one genuine error-recorded LangSmith trace, and our one-page booking-platform integration design PDF are ready in the repository. Thanks for watching."* |

---

## Pre-Recording Safety Checklist
- [x] Joint `CP8` closed as `PASS_WITH_LIMITATIONS` under **ADR-014** (frozen `8417ed9`, zero blocking defects; `E101` written package finalized)
- [x] Authorized `E102` LangSmith traces captured (`PASS_WITH_LIMITATIONS`: 2 private synthetic AWS root spans — one genuine success + one genuine `IdempotencyConflictError`)
- [ ] Live `tomorrow.sql` & `human-cases` queries verified against clean seeded DB
- [ ] Browser tabs open to genuine redacted **success** and **error** LangSmith traces (no API keys visible)
- [ ] Terminal font `>= 16pt`, dark theme, clean screen, no `.env` contents displayed
- [ ] Final recording duration verified `<= 180s` and audio/video playback checked end-to-end

## Schedule protection

The project reserves 7.5h on Day 1, 7.0h on Day 2 and 1.5h of contingency for a total of **16.0h**. The recording limit is **180 seconds**.

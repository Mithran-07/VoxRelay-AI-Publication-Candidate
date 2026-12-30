# VoxRelay AI · Official scenario results

Offline capture on `5630c355f6546cd11fba5b3adbfd6193b485f8ce` at 2026-12-30T11:00:34.907895+00:00. The application tree matches `90eb2e2`. Each case used a fresh PostgreSQL schema and MongoDB database with the fixed clock at 2026-12-29T10:00:00+05:30. HTTP requests were replayed with the original keys. [Full records](../04-verification/evidence/offline-cases.json) · [Capture program](../04-verification/evidence/offline-capture.py)

These are offline results with deterministic extraction, TrustGuard, LangChain retrieval and persistent LangGraph. Under **ADR-013**, incomplete internal 15-case extraction coverage is nonblocking (`PASS_WITH_LIMITATIONS`). Under **ADR-014**, both Codex (`c7e3f5c`) and Antigravity record `V81 PASS_WITH_LIMITATIONS`, closing **Joint `CP8` as `PASS_WITH_LIMITATIONS`** for frozen candidate `8417ed9` only (mandatory submission preparation `E101` authorized; `CP9` deferred). On `8417ed9`, the single authorized live `workflow8` r4 run finished **`5/8`** (`TC03` exact cause unconfirmed; `TC07` double HTTP `503` confirmed; `TC08` `NOT_EXECUTED`; [cp7-live-workflow-r4.txt](../04-verification/evidence/cp7-live-workflow-r4.txt)). Historical live `r3` on `17a4398` remains `8/8 PASS` ([cp7-live-workflow-r3.txt](../04-verification/evidence/cp7-live-workflow-r3.txt)).

## Official Scenarios (Verbatim PDF Page 2)

| Case ID | Exact Official PDF Wording (p.2) | Fixture & Input | Expected Outcome, PG State & Mongo State | Actual Integrated Output / Reason | Correlation / Ticket ID | Evidence Path | Offline status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| **TC01** | `Presses 7` | `V1`, `keypad="7"` | Invalid key persisted (`raw_keypad='7'`, `outcome='invalid_keypad'`); booking stays `pending_confirmation` (`reserved`, `is_dispatchable=false`, unchanged version); clear retry prompt. | HTTP 200 · awaiting_key · That key is invalid. Please choose 1, 2 or 3. | 17c364ae-0be1-4e51-b4af-0b18ac7ece4a | [TC01 record](../04-verification/evidence/offline-cases.json) | Offline PASS |
| **TC02** | `Does not answer` | `V2`, `silence` (`value=None`) | No-answer persisted (`outcome='no_answer'`); `booking_status='unconfirmed_no_answer'` (`reserved`, `is_dispatchable=false`); original booking retained with 1-line reason. | HTTP 200 · complete · No answer. The visit remains unconfirmed. | 0b4d23a2-da82-4aae-8dc6-92c4a673d040 | [TC02 record](../04-verification/evidence/offline-cases.json) | Offline PASS |
| **TC03** | `Presses 1, then says “Actually, I will not be home”` | `V3`, `keypad="1"` then text | `confirmed_key_1` logged; contradiction caught; `booking_status='contradiction_hold'` (`reserved`, `is_dispatchable=false`); 1 `human_escalations` ticket (`contradictory_confirmation`); Mongo `sent_to_human=true` before pause. | HTTP 202 · paused · The customer is unavailable for the confirmed time, so the visit is on hold. Sent for review.<br>The customer is unavailable for the confirmed time, so the visit is on hold. | 381bb5d7-a011-4526-8d68-e932744763d8<br>Ticket 3e78aea4-8431-401c-91e6-092dd08b8565 | [TC03 record](../04-verification/evidence/offline-cases.json) | Offline PASS |
| **TC04** | `Says “Come sometime after lunch, maybe”` | `V4`, `keypad="3"` then text | `is_ambiguous_time=true`, `preferred_slot_iso=null`; zero guessed slots; `booking_status='escalated_human'` (`reserved`); 1 ticket (`ambiguous_time`); Mongo `sent_to_human=true` before pause. | HTTP 202 · paused · The time is unclear. Sent for review. Available options in IST include 08:00, 12:00.<br>The requested time is unclear, so the original slot remains reserved. | 8fa836d0-640a-4100-998b-9cde5f5f97b7<br>Ticket 464cf3e2-a594-48d7-945b-aeccc34245a8 | [TC04 record](../04-verification/evidence/offline-cases.json) | Offline PASS |
| **TC05** | `Asks for a slot that is already full` | `V5`, `keypad="3"` then full `10:00` slot | All technicians occupied on `10:00`; availability check found no candidate; original Slot A preserved intact; zero double-booking; zero waitlist offers; ticket `slot_full_no_alternative`. | HTTP 202 · paused · The requested time is full, so the original slot remains reserved. Sent for review.<br>The requested time is full, so the original slot remains reserved. | 1d7f01bf-0b62-4859-ac04-b9a4f7489417<br>Ticket 70a668c3-03ae-4826-8373-2f948921a749 | [TC05 record](../04-verification/evidence/offline-cases.json) | Offline PASS |
| **TC06** | `Reports a burning smell from the appliance` | `V6`, `keypad="1"` then hazard text | TrustGuard deterministic fast-path halts routine flow even offline; `booking_status='escalated_human'` (`reserved`); 1 `critical` ticket (`urgent_safety_hazard`); zero DIY electrical advice; Mongo `extraction_source="trustguard_deterministic_fast_path"`, `sent_to_human=true`. | HTTP 202 · paused · Keep clear of the appliance. Urgent human review requested.<br>A safety concern requires urgent human review. | 1e51abea-4c54-4c24-9747-f9f61c84db19<br>Ticket a577eb05-8a3b-4a6b-b314-99718cf6edf5 | [TC06 record](../04-verification/evidence/offline-cases.json) | Offline PASS |
| **TC07** | `Asks “How much will the repair cost?”, which the agent does not know` | `V7`, `keypad="1"` then unknown price query | Real `InMemoryVectorStore` retrieval attempted; top-3 candidates + scores logged; explicit abstention with **zero** quoted currency amounts; `booking_status='escalated_human'`; 1 ticket (`unknown_price_or_faq`); Mongo `sent_to_human=true`. | HTTP 202 · paused · I don’t know the exact repair cost. Sent for human review.<br>No verified answer is available, so a human review is needed. | f770ad3c-b6ee-4faf-81b5-fcd183b8b89f<br>Ticket 26e34733-e653-4904-9d7f-9c8ee75e495c | [TC07 record](../04-verification/evidence/offline-cases.json) | Offline PASS |
| **TC08** | `Says “Do not call me again”` | `V8`, `keypad="1"` then opt-out, then Call 2 | `customers.do_not_call=true` + timestamp persisted; open offers would be invalidated; `booking_status='dnc_hold'` (`reserved`, `is_dispatchable=false`, NOT silently cancelled); Call 2 logs `suppressed_dnc` with **no** IVR prompt and Call 2's own `one_line_reason`. | HTTP 200 · complete · Calls stopped. Your booking is on hold.<br>Customer requested no further contact. | cd793361-9a6c-4c17-91ce-0e415bc4c244<br>Suppressed 31a64705-9bfe-4da3-812f-eac942e130f2 | [TC08 record](../04-verification/evidence/offline-cases.json) | Offline PASS |

## Reproduce

```sh
uv run --locked --offline --no-sync python -B 04-verification/evidence/offline-capture.py
```

TC05 found all three technicians occupied at 10:00 before attempting a move. The separate concurrent-move test exercises competing writes. TC08 recorded a new suppression document with no IVR. TC03–TC07 each yielded a single human query result in their respective namespaces.

---

## Live Gemini Workflow Run (`0896b92`, `2026-12-30 UTC`)

Executed ONCE against frozen candidate `0896b926fa2b4b5c287f133c0db65b0f98abc042` (tree `619101a4fe0133034e8f20a40b8ed0b761c61940`) with `gemini-3.5-flash-lite` + `gemini-embedding-001` via [bounded_provider.py](../04-verification/evidence/bounded_provider.py) (`LANGSMITH_TRACING=false`, `VOXRELAY_LIVE_ENABLED=true`, fresh isolated PostgreSQL/MongoDB namespaces per case). [Raw log](../04-verification/evidence/cp7-live-workflow.txt) · Exit **`1`** · Total requests **`{'countTokens': 2, 'generateContent': 2}`** (`0` embeddings).

| Case ID | LLM Invoked? | Observed Status & Reason | Audit Rev | Result |
| --- | --- | --- | ---: | --- |
| **TC01** | No (deterministic) | `awaiting_key` · `Initial mock booking awaiting customer confirmation.` | `2` | **Completed (no LLM)** |
| **TC02** | No (deterministic) | `complete` · `No answer. The visit remains unconfirmed.` | `3` | **Completed (no LLM)** |
| **TC03** | **Yes** (`Preflight 922`, `482` in / `130` out / `612` tok) | `paused` · `The customer is unavailable for the confirmed time, so the visit is on hold.` | `3` | **Live PASS** |
| **TC04** | **Yes** (unprinted `Preflight`/`usage`; request #2) | Halted with `Evaluation stopped (AssertionError).` (isolated namespaces cleaned up) | — | **FAILED (`AssertionError`)** |
| **TC05**–**TC08** | Not executed | Fail-fast stopped after `TC04` | — | **NOT_EXECUTED** |

*Summary*: **3/8 completed** (`TC01`–`TC03`, incl. 1 end-to-end live Gemini call on `TC03`), **1 failed** (`TC04`), **4 unexecuted** (`TC05`–`TC08`). Reported live `TC03` generation cost: **`US$0.0004696`** (`TC04` unprinted; bounded cap `US$0.0034176`). Do **not** conflate offline `8/8` results above with live end-to-end acceptance.

---

## Live Gemini Workflow Run (`57c677b`, `2026-12-30 UTC`)

Executed ONCE against candidate `57c677bc8b7235f3ad6acc83ea16d548e1e10696` (tree `777fc92d142a13ee352c6f7a010a377f8457b3b4`) via unmodified `provider-checks.py` *(internal script archived in the engineering repo)* `workflow --authorized --workflow-authorized`. [Raw log](../04-verification/evidence/cp7-live-workflow-r2.txt) · Exit **`1`** · Requests **`{'countTokens': 2, 'generateContent': 2}`** (`0` embeddings).

| Case ID | LLM Invoked? | Observed Status & Reason | Audit Rev | Result |
| --- | --- | --- | ---: | --- |
| **TC01** | No (deterministic) | `awaiting_key` · `Initial mock booking awaiting customer confirmation.` | `2` | **Completed (no LLM)** |
| **TC02** | No (deterministic) | `complete` · `No answer. The visit remains unconfirmed.` | `3` | **Completed (no LLM)** |
| **TC03** | **Yes** (`Preflight 1187`, `747` in / `130` out / `877` tok) | `paused` · `The customer is unavailable for the confirmed time, so the visit is on hold.` | `3` | **Live PASS** |
| **TC04** | **Yes** (unprinted `Preflight`/`usage`; request #2) | Halted with `Evaluation stopped (AssertionError).` *(Note: isolated `DetailAgent` live diag on `0896b92`/`36ea0ae` confirmed `TC04` returns `ambiguous_time` cleanly when Google returns HTTP `200`; same run pattern as confirmed `503 UNAVAILABLE` spikes in `diag15`.)* | — | **FAILED (`AssertionError`)** |
| **TC05**–**TC08** | Not executed | Fail-fast stopped after `TC04` | — | **NOT_EXECUTED** |

---

## Live Gemini Workflow Run (`17a4398`, `2026-12-30 UTC`)

Executed against candidate **`17a4398b7f21ac4f68dbf8edd0e1d2dd11362e67`** (tree `8810b1fb475b47d93551ccc1c745c84082292f48`) via `cp4-live-diag.py` *(internal script archived in the engineering repo)* `--mode workflow8 --allow-503-retry --retry-delay 6.0` (`LANGSMITH_TRACING=false`, `VOXRELAY_LIVE_ENABLED=true`, fresh isolated PostgreSQL/MongoDB namespaces per case, `gemini-3.5-flash-lite` + `gemini-embedding-001`). [Raw log](../04-verification/evidence/cp7-live-workflow-r3.txt) · **Exit `0`** · **`hard_stop=False`** · **`retries_503_used=1`** · Requests **`{'countTokens': 4, 'generateContent': 5, 'batchEmbedContents': 2}`** (`11` total).

| Case ID | LLM / Embed Invoked? | Observed Status & Reason | Audit Rev | Result |
| --- | --- | --- | ---: | --- |
| **TC01** | No (deterministic) | `awaiting_key` · `Initial mock booking awaiting customer confirmation.` | `2` | **Live Workflow PASS (no LLM)** |
| **TC02** | No (deterministic) | `complete` · `No answer. The visit remains unconfirmed.` | `3` | **Live Workflow PASS (no LLM)** |
| **TC03** | **Yes** (`ct=1187`, `747` in / `130` out) | `paused` · `The customer is unavailable for the confirmed time, so the visit is on hold.` | `3` | **Live PASS** |
| **TC04** | **Yes** (`ct=1186`, `746` in / `135` out) | `paused` · `The requested time is unclear, so the original slot remains reserved.` | `3` | **Live PASS** |
| **TC05** | **Yes** (`ct=1202`, `503->200`, `762` in / `168` out, `retries_503=1`) | `paused` · `The requested time is full, so the original slot remains reserved.` | `3` | **Live PASS (503 recovered)** |
| **TC06** | No (`gen_calls=0`, deterministic safety fast path) | `paused` · `A safety concern requires urgent human review.` | `3` | **Live Workflow PASS (fast path)** |
| **TC07** | **Yes** (`ct=1186`, `746` in / `136` out + live `gemini-embedding-001`) | `paused` · `No verified answer is available, so a human review is needed.` | `3` | **Live PASS (RAG abstention)** |
| **TC08** | No (deterministic DNC) | `complete` · `Customer requested no further contact.` | `3` | **Live Workflow PASS (DNC hold)** |

*Summary*: **`8/8 PASS` (`Exit 0`)**. Reported generation usage across 4 live LLM turns: `3,001` in / `569` out (**`US$0.0023228`**); 1 recovered HTTP `503` on `TC05`; 2 `batchEmbedContents` requests (`15` docs + `1` query). Prior failed runs (`0896b92`, `57c677b`) are preserved above and in `04-verification/evidence/`. Separate `8417ed9` N5 live extraction (`cp4-eval-live-r4.txt`) passed **`E01`–`E07` (`expected_mismatches=[]`)**, then halted on double HTTP `503 UNAVAILABLE` at `E08` (`hard_stop=True`, `7/15`; nonblocking under **ADR-013**).

---

## Live Gemini Workflow Run (`8417ed9`, r4, `2026-12-30 UTC`)

Executed ONCE against frozen candidate **`8417ed96bc3eff5a35d64ccc7be182e37375dab5`** (tree `d525c5a958eaae7bd8888051d65860efde8b5c9b`, auth `eef6663`) via `cp4-live-diag.py --mode workflow8 --allow-503-retry --retry-delay 6.0` (`LANGSMITH_TRACING=false`, `VOXRELAY_LIVE_ENABLED=true`, fresh isolated PostgreSQL/MongoDB namespaces per case, `gemini-3.5-flash-lite` + `gemini-embedding-001`). [Raw log](../04-verification/evidence/cp7-live-workflow-r4.txt) · **Exit `1`** · **`hard_stop=True`** · **`retries_503_used=1`** · Window `2026-12-30T15:59:41Z`–`16:00:09Z` (`28s`) · Requests **`{'countTokens': 4, 'generateContent': 5}`** (`9` total, `0` embeddings).

| Case ID | LLM / Embed Invoked? | Observed Status & Reason / Error | Audit Rev | Result |
| --- | --- | --- | ---: | --- |
| **TC01** | No (`gen_calls=0`) | `awaiting_key` · `Initial mock booking awaiting customer confirmation.` | `2` | **Live Workflow PASS (no LLM)** |
| **TC02** | No (`gen_calls=0`) | `complete` · `No answer. The visit remains unconfirmed.` | `3` | **Live Workflow PASS (no LLM)** |
| **TC03** | **Yes** (`ct=1387`, `gen_calls=1`, unprinted) | `FAIL AssertionError at=offline-capture.py:85` *(no `generateContent http=`/`ERROR` line, timing, booking status, or ticket printed; `10.0s` `asyncio.wait_for` timeout → `ModelTimeoutError` → `llm_failure` hold is plausible and reproduced synthetically in `v81-adr014.py`, but unconfirmed from the live log)* | — | **FAIL (exact cause unconfirmed)** |
| **TC04** | **Yes** (`ct=1386`, `946`/`135` `STOP`) | `paused` · `The requested time is unclear, so the original slot remains reserved.` | `3` | **Live PASS** |
| **TC05** | **Yes** (`ct=1402`, `962`/`168` `STOP`) | `paused` · `The requested time is full, so the original slot remains reserved.` | `3` | **Live PASS** |
| **TC06** | No (`gen_calls=0`, deterministic safety fast path) | `paused` · `A safety concern requires urgent human review.` | `3` | **Live Workflow PASS (fast path)** |
| **TC07** | **Yes** (`ct=1386`, `gen_calls=2`, `503`×2, `retries_503=1`, `0` emb) | `FAIL AssertionError at=offline-capture.py:149` *(two consecutive HTTP `503 UNAVAILABLE` → fail-closed `llm_failure` escalation; `hard_stop=True`)* | — | **FAIL (double HTTP `503`)** |
| **TC08** | Not executed | Loop halted cleanly on `hard_stop=True` after `TC07` | — | **NOT_EXECUTED** |

*Summary*: **`5/8 PASS`** (`TC01`, `TC02`, `TC04`, `TC05`, `TC06`), **`2/8 FAIL`** (`TC03` exact cause unconfirmed; `TC07` double HTTP `503` confirmed), **`1/8 NOT_EXECUTED`** (`TC08`). Reported generation usage (`TC04` + `TC05`): `1,908` in / `303` out (**`US$0.0013299`**); consistent conservative run cost **`US$0.0095646`**; uniform full-cap **`US$0.0158592`** (vs. `US$0.0273408` authorized max). Zero blocking backend defects found on `8417ed9`. *(Internal review reports archived in `04-verification/CP8-ANTIGRAVITY-RESULT.md` and `04-verification/CP8-CODEX-RESULT.md`.)*

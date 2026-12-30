# VoxRelay AI — Compiled Three-Agent LangGraph Flow Diagram

> **Grounded Source**: Matches the exact **11 compiled nodes** and conditional edges in `03-implementation/voxrelay/graph.py` (`build_graph()` lines 232–278). No supervisor LLM and no fourth autonomous agent exist.

```mermaid
flowchart TD
    START(["START (thread_id = visit:{visit_id}:call:{call_id})"]) --> PRE["ConsentPreCheck<br/>(Live DNC check via TrustGuard)"]

    PRE -->|"status == suppressed (DNC=TRUE)"| AUD["Audit<br/>(MongoDB call_audit_records,<br/>bounded 3s + redacted spool fallback)"]
    PRE -->|"Consented (DNC=FALSE)"| A1["CallingAgent<br/>(Deterministic IVR: exact U+2019 prompt;<br/>persists 1 / 2 / 3 / invalid / silence)"]

    A1 -->|"Key=2 (Cancel) / No Answer /<br/>Retry Exhausted"| A3["DecisionAgent<br/>(Deterministic scheduler, waitlist,<br/>atomic savepoint, 1-line reason)"]
    A1 -->|"Key=1 / Key=3 / Invalid Key Retry"| AUD

    AUD -->|"awaiting_key"| WAIT_K["AwaitKey<br/>(LangGraph interrupt())"]
    WAIT_K -->|"Command(resume=keypad/silence)"| PRE

    AUD -->|"awaiting_details"| WAIT_T["CollectText<br/>(LangGraph interrupt())"]
    WAIT_T -->|"Command(resume=free text EN/HI)"| SCAN["PreLLMTextGuards<br/>(TrustGuard Safety + Consent OR,<br/>runs BEFORE LLM — works offline!)"]

    SCAN -->|"Deterministic Hazard / Opt-Out<br/>(bypasses LLM)"| POST["TrustGuardPostCheck<br/>(Action, Conflict, Slot, Uncertainty,<br/>Consent, Safety, Privacy, Injection)"]
    SCAN -->|"Safe & Consented"| A2["DetailAgent<br/>(LangChain + Gemini 12-field JSON<br/>+ InMemoryVectorStore FAQ/Price RAG)"]
    A2 --> POST

    POST -->|"Clear Intent / DNC Opt-Out Only"| A3
    POST -->|"Hazard / Hazard+DNC / Contradiction /<br/>Ambiguous Time / Unknown Price / LLM Error"| PREP["PrepareEscalation<br/>(Idempotent PG ticket + reserved hold<br/>+ DNC commit if opt-out present)"]
    POST -->|"Missing Details / Grounded FAQ Answer"| AUD

    PREP -->|"Write sent_to_human=true<br/>BEFORE pausing!"| AUD
    AUD -->|"paused (ticket open)"| HITL["HumanHandoffWait<br/>(Pure LangGraph interrupt();<br/>ZERO DB mutations in node)"]
    HITL -->|"Command(resume=human_resolution)"| A3

    A3 -->|"Resolution Rejected by TrustGuard"| HITL
    A3 -->|"Committed PG Outcome + audit_revision"| AUD
    AUD -->|"complete / suppressed / failed"| END_NODE(["END"])
```

## Compiled Node & Edge Reference (`graph.py`)

| Node | Owner / Type | Key Responsibility |
| --- | --- | --- |
| `ConsentPreCheck` | Calling / TrustGuard | Pre-call live `customers.do_not_call` gate; blocks outbound prompt if opted out (`TC08`). |
| `CallingAgent` | Agent 1 (Deterministic) | Emits exact U+2019 IVR prompt; persists keypad (`1`/`2`/`3`/`7`) or silence (`NO_ANSWER`). |
| `AwaitKey` | Pause (`interrupt()`) | Waits for keypad or silence turn on `awaiting_key` thread. |
| `CollectText` | Pause (`interrupt()`) | Waits for English, Hindi, or Hinglish free text on `awaiting_details` thread. |
| `PreLLMTextGuards` | TrustGuard (Deterministic) | Evaluates **Safety** and **Consent** independently before Gemini (guarantees `TC06` even offline). |
| `DetailAgent` | Agent 2 (LangChain + Gemini + RAG) | Extracts validated 12-field `DetailExtraction` JSON + runs `InMemoryVectorStore` RAG; **zero DB writes**. |
| `TrustGuardPostCheck` | TrustGuard (Deterministic) | Enforces conflict (`TC03`), uncertainty (`TC04`, `TC07`), action binding, and prompt-injection isolation. |
| `PrepareEscalation` | Decision / PG Write | Commits `human_escalations` ticket + `reserved` hold (+ `do_not_call=TRUE` if opt-out) before audit/pause. |
| `DecisionAgent` | Agent 3 (Deterministic) | Executes atomic confirm/cancel/reschedule/DNC/waitlist/human-resolution via `VisitRepository`. |
| `Audit` | Persistence (`AuditStore`) | Writes redacted monotonic `AuditSnapshot` to MongoDB (always writes `sent_to_human=true` before `HumanHandoffWait`). |
| `HumanHandoffWait` | Pure Pause (`interrupt()`) | Zero DB side effects; safe under LangGraph replay on `Command(resume=...)`. |

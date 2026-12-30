# VoxRelay AI — LangSmith Trace Capture Record (`E102`)

> **Status**: **`PASS_WITH_LIMITATIONS`** *(executed `2026-12-30T16:38Z–16:40Z UTC`; **exactly 2 private synthetic root traces** uploaded to AWS `Workspace 1` / `voxrelay-ai`; zero Gemini requests; `$0.00` additional expenditure; [sanitized evidence](../04-verification/evidence/cp10-traces.txt))*
> External tracing is restored to strictly disabled (`LANGSMITH_TRACING=false`, `LANGCHAIN_TRACING_V2=false`, `VOXRELAY_LIVE_ENABLED` unset). **All trace IDs and URLs below come directly from read-only AWS API verification.**

---

## 0. Read-Only Local Readiness Check (`2026-12-30 UTC`)

Verified locally without printing any secret value or making any network request:
- **`.env` permissions & key presence**: mode `0o600`; `LANGSMITH_API_KEY=SET`, `LANGSMITH_PROJECT=SET`, `LANGSMITH_TRACING=SET` (`false`). `LANGSMITH_ENDPOINT`, `LANGCHAIN_ENDPOINT`, and `LANGSMITH_WORKSPACE_ID` are **absent**.
- **Installed SDK**: `langsmith==0.18.3`.
- **Offline readiness command**: `LANGSMITH_TRACING=false LANGCHAIN_TRACING_V2=false PYTHONPATH=03-implementation uv run --locked --offline --no-sync python -B 04-verification/evidence/provider-checks.py readiness` exited `0`:
  - `Built-in trace self-check True`
  - `Privacy checks {'nested': True, 'list': True, 'split_header': True, 'exception': True}`
  - `Provider enabled False Tracing enabled False`
  - `Raw keypad preserved True` · `REL-08 direct guard untrusted_instruction`

### Critical Configuration Finding (`.env` vs. `os.environ`)
Inspected `03-implementation/voxrelay/config.py`, `03-implementation/voxrelay/tracing.py`, and `langsmith.client.Client.__init__`:
1. `Settings` (`config.py`) loads `.env` via `pydantic_settings` into model fields **only** — it does **not** export `.env` variables into `os.environ`.
2. `create_redacted_langsmith_client()` (`tracing.py:204–218`) calls `Client(api_key=..., anonymizer=...)` **without** explicitly passing `api_url` or `workspace_id`.
3. `langsmith.Client.__init__` (`langsmith==0.18.3`) resolves `ENDPOINT` and `WORKSPACE_ID` via `_get_langsmith_env_var_uncached("ENDPOINT")` / `_get_langsmith_env_var_uncached("WORKSPACE_ID")` and `ls_utils.get_workspace_id(...)` from **`os.environ`** (`LANGSMITH_*` / `LANGCHAIN_*` env vars) or a local CLI profile.
4. `create_application()` (`graph.py`) intentionally disables tracing internally (`langsmith_tracing=False`, `LANGCHAIN_TRACING_V2=false`), while `provider-checks.py:trace_case` instantiates its own `create_redacted_langsmith_client(...)` and re-enables tracing **only** for the outer root `trace(...)` span via `tracing_context(enabled=True, client=client, ...)`.

**Consequence**: Putting `LANGSMITH_ENDPOINT` or `LANGSMITH_WORKSPACE_ID` **only** inside `.env` would **silently fall back** to the default GCP US endpoint (`https://api.smith.langchain.com`). Because the owner previously used an **AWS-hosted workspace**, `LANGSMITH_ENDPOINT` (and `LANGSMITH_WORKSPACE_ID`, if required) **must be explicitly exported into the shell environment** before running `provider-checks.py` (no backend edit is required or authorized here).

---

## 1. Required Trace Pair (Official PDF pp. 1, 3 · `REQ-11`, `REQ-27`)

Uses `VOXRELAY_MODE=offline` with deterministic model adapters inside `provider-checks.py` (**zero Gemini API calls / zero token spend**).

| Scenario ID | Kind | Exact Application Execution (`provider-checks.py:trace_case`) | Expected Remote Status | Trace URL / ID |
| --- | --- | --- | --- | --- |
| `trace-success` | **Success** | Fresh `test_vr_trace_ok` namespace: `V1`, Key `1`, `"Washer leaks. Near Lake Gate. Confirm tomorrow at 9 AM."` → real PG (`confirmed_dispatchable`, v2, 15 checkpoints) + Mongo (`call_audit_records=1`) → `run.end(outputs={"status": "complete", "booking": "confirmed_dispatchable"})`. | **`success`** (`bool(actual.error) == False`, `actual.end_time is not None`) | `01a2c7d1-9a83-7352-8591-a303ac4b680c` · [private AWS trace](https://aws.smith.langchain.com/o/886a2dff-935c-4daa-a498-6348dc8d4420/projects/p/7aab7bc4-c219-4f73-b8bd-0306416abaf3/r/01a2c7d1-9a83-7352-8591-a303ac4b680c?poll=true) |
| `trace-failure` | **Failure** | Fresh `test_vr_trace_err` namespace: `V1`, Key `1` (`key + "-key"`), then submits a **changed keypad payload (`"2"`) under the same key** → genuine `IdempotencyConflictError` raised at `voxrelay/graph.py:660` → `633` (`V1` preserved `pending_confirmation` v1, 9 checkpoints, Mongo `call_audit_records=1`). | **`error`** (`bool(actual.error) == True`, sanitized, `actual.end_time is not None`) | `01a2c7d1-df95-733f-a6ad-6ad0c74863f9` · [private AWS trace](https://aws.smith.langchain.com/o/886a2dff-935c-4daa-a498-6348dc8d4420/projects/p/7aab7bc4-c219-4f73-b8bd-0306416abaf3/r/01a2c7d1-df95-733f-a6ad-6ad0c74863f9?poll=true) |

*Note on span shape*: `provider-checks.py:trace_case` wraps the inner `worker.submit(...)` call in `with tracing_context(enabled=False):`, so each command emits **one sanitized root run** (`trace-success` or `trace-failure`, `ls_run_depth=0`, `parent_run_id=None`, total runs in project = `2`) rather than nested auto-traced LangChain/LangGraph child spans. This keeps uploaded payloads minimal and fully bounded.

---

## 1A. Executed Results & Verified Metadata (`2026-12-30T16:38Z–16:40Z UTC`)

- **AWS endpoint & SDK**: `langsmith==0.18.3`, shell-exported `LANGSMITH_ENDPOINT=https://aws.api.smith.langchain.com` (resolved `api_url=https://aws.api.smith.langchain.com`, `_host_url=https://aws.smith.langchain.com`, `_web_url=None`; server `/info` `version=0.19.15`, `instance_flags.data_plane_cloud="aws"`, `instance_flags.shortlived=14d`).
- **Workspace & Project**: Org `Personal` (`free_10_2026`, `payment_method=None`), `Workspace 1` (`886a2dff-935c-4daa-a498-6348dc8d4420`, `max_workspaces=1`, explicit `LANGSMITH_WORKSPACE_ID` optional for single-workspace key and exported for binding), project `voxrelay-ai` (`7aab7bc4-c219-4f73-b8bd-0306416abaf3`, raw `/sessions/<id>` `trace_tier="shortlived"`, SDK `Project.trace_tier=None` & `share_token=None`; raw `/runs/<id>` `share_token=None` on both). Total runs in project: **`2`** (`is_root=True` also `2`).
- **Trace timings**:
  - `trace-success`: `2026-12-30T16:38:52.291838+00:00` → `16:38:52.474783+00:00` (`182.94 ms`), `status=success`, `outputs={"booking": "confirmed_dispatchable", "status": "complete"}`.
  - `trace-failure`: `2026-12-30T16:39:09.973398+00:00` → `16:39:10.009428+00:00` (`36.03 ms`), `status=error`, genuine `voxrelay.contracts.IdempotencyConflictError` traceback.
- **Privacy & access**: Zero secret leaks (`langsmith_api_key`, `google_api_key`, `database_url`, `mongodb_uri`: `False`), zero suspicious patterns (`[]`), `shared_link=None` on both runs, unauthenticated `GET https://aws.api.smith.langchain.com/runs/<id>` returned **`HTTP 401`** on both runs.
- **Usage & spend**: `2` new root traces (`2/5,000` against owner-verified dashboard baseline; `/orgs/current/usage` and `/billing/usage` returned `404`), `0` Gemini requests, `$0.00` additional spend.
- **Disclosed limitations**: (1) sanitized root spans only (not nested agent-level child spans); (2) both `provider-checks.py` *(internal capture script archived in the engineering repo)* runs exited `1` on immediate `client.read_run()` after `flush(timeout=10)` due to LangSmith ingestion eventual consistency (`404` before indexing; confirmed via read-only follow-up with zero reruns); (3) `extra.metadata` shows `LANGSMITH_TRACING="false"` because `create_application()` disables internal tracing while `trace(...)` uses explicit `tracing_context(enabled=True, ...)`, and `revision_id="bbfb5a0"` reflects doc HEAD at capture while implementation stayed frozen at `8417ed9`; (4) `shortlived` 14-day retention & private `HTTP 401` links (reviewers without owner login use [cp10-traces.txt](../04-verification/evidence/cp10-traces.txt) / approved demo video); (5) `trace-failure` traceback includes local project filesystem path with OS username (no secrets or customer PII); (6) reviewer-access option & Codex supporting review (`V112`) pending.
- **Cleanup**: Dropped `test_vr_trace_ok` and `test_vr_trace_err` from PG & Mongo (unrelated `voxrelay`, `v24_brk_c86bd35f`, and `ar_d14_dcfda36c` untouched); `LANGSMITH_TRACING=false`, `LANGCHAIN_TRACING_V2=false`, `VOXRELAY_LIVE_ENABLED` unset.

---

## 2. Reference Six-Step Execution Procedure (Executed — Do Not Rerun Without Approval)

### Step 1 — Verify the AWS-Hosted Workspace Endpoint
1. Sign in to the LangSmith dashboard used for this project and open **Settings → API Keys / Workspace Settings**.
2. Record the exact API endpoint URL shown by the dashboard (do **not** guess between GCP `https://api.smith.langchain.com`, EU, or AWS regional endpoints such as `https://aws.api.smith.langchain.com`).
3. Confirm whether the workspace requires a `LANGSMITH_WORKSPACE_ID` (required for org-scoped multi-workspace API keys).
4. Keep `LANGSMITH_TRACING=false` inside `.env` (`chmod 600`), and **export** `LANGSMITH_ENDPOINT=<verified>` (and `LANGSMITH_WORKSPACE_ID=<verified>` if applicable) directly into your shell environment — see §0 above (`.env` alone does not populate `os.environ` for `langsmith.Client`).

### Step 2 — Confirm Account Tier & Workspace Identity
1. Confirm the active account plan, seat count, project visibility (**keep `private`** unless public sharing is explicitly approved), and retention window in the LangSmith billing/settings page.
2. Verify `LANGSMITH_PROJECT=voxrelay-ai` targets the intended workspace and project (not a production or unrelated project).

### Step 3 — Confirm Privacy & Trace Usage Costs
1. Confirm remaining monthly trace allowance (published free developer tier baseline is 5,000 base traces/month with 14-day retention — verify against the actual account before upload).
2. Expected upload volume for `E102`: **2 traces total** (`trace-success` + `trace-failure`, 1 root run each; **0 Gemini tokens** because `VOXRELAY_MODE=offline`).
3. Confirm zero customer PII or credentials exist in the fixture inputs, and re-run local offline readiness before uploading:
   ```sh
   LANGSMITH_TRACING=false LANGCHAIN_TRACING_V2=false PYTHONPATH=03-implementation \
     uv run --locked --offline --no-sync python -B 04-verification/evidence/provider-checks.py readiness
   ```
   Require `Built-in trace self-check True` and all four `Privacy checks` `True`.
4. Grant explicit separate owner approval for the **2-trace upload** before Step 4.

### Step 4 — Capture One Genuine Successful Application Trace
In a shell where local Docker containers are healthy (`docker compose up -d --wait`) and `LANGSMITH_ENDPOINT` (and `LANGSMITH_WORKSPACE_ID` if required) are **exported directly from the environment** (never echoed to logs/chat):
```sh
export PYTHONPATH=03-implementation
export VOXRELAY_MODE=offline
export LANGSMITH_TRACING=true
export LANGSMITH_ENDPOINT="<verified-aws-endpoint>"
# export LANGSMITH_WORKSPACE_ID="<verified-workspace-id>"   # only if required
export VOXRELAY_PG_SCHEMA=test_vr_trace_ok
export VOXRELAY_MONGO_DB=test_vr_trace_ok
uv run --locked --offline --no-sync python -B -m voxrelay.setup init
uv run --locked --offline --no-sync python -B 04-verification/evidence/provider-checks.py trace-success --authorized
```
The runner enforces a `45s` timeout, verifies `client.flush(timeout=10)`, calls `client.read_run(run.id)`, asserts `bool(actual.error) is False` and `actual.end_time is not None`, and prints the verified trace URL.

### Step 5 — Capture One Genuine Failed Application Trace
Using a **separate fresh** `test_vr_*` namespace:
```sh
export VOXRELAY_PG_SCHEMA=test_vr_trace_err
export VOXRELAY_MONGO_DB=test_vr_trace_err
uv run --locked --offline --no-sync python -B -m voxrelay.setup init
uv run --locked --offline --no-sync python -B 04-verification/evidence/provider-checks.py trace-failure --authorized
```
The genuine `IdempotencyConflictError` raised by the application propagates out of `with trace(...)`, producing a genuine remote `error` status (`bool(actual.error) is True`, `actual.end_time is not None`).

### Step 6 — Verify Redaction, Accessibility & Clean Up
1. Immediately restore safe environment state in the shell:
   ```sh
   export LANGSMITH_TRACING=false
   unset LANGSMITH_ENDPOINT LANGSMITH_WORKSPACE_ID VOXRELAY_PG_SCHEMA VOXRELAY_MONGO_DB
   ```
2. Open both printed trace URLs in the LangSmith UI and visually inspect `inputs`, `outputs`, `metadata`, and `error` to confirm **zero** secrets, API keys, URIs, tokens, or real PII appear.
3. Verify `trace-success` shows green `success` (`confirmed_dispatchable`) and `trace-failure` shows red `error` (`IdempotencyConflictError`).
4. Confirm reviewers can access the sanitized evidence (private links, authorized viewer, or sanitized exported JSON/screenshots — do **not** make the project public without explicit owner consent).
5. Drop temporary `test_vr_trace_ok` and `test_vr_trace_err` PostgreSQL schemas and MongoDB databases.
6. Save sanitized command output and verified trace IDs/URLs to `04-verification/evidence/cp10-traces.txt` and update this file and `05-submission/README.md`.

---

## 3. E102 Readiness Checklist

- [x] Offline privacy/redaction gate verified (`Built-in trace self-check True`, 4/4 `Privacy checks` `True`).
- [x] `.env` `0o600` verified; `LANGSMITH_API_KEY`, `LANGSMITH_PROJECT`, `LANGSMITH_TRACING=false` present.
- [x] Identified `.env` → `os.environ` gap for `LANGSMITH_ENDPOINT` / `LANGSMITH_WORKSPACE_ID` (must export in shell).
- [x] Confirmed zero external uploads performed and `VOXRELAY_LIVE_ENABLED` unset.
- [x] Owner confirms exact AWS `LANGSMITH_ENDPOINT` (`https://aws.api.smith.langchain.com`; `LANGSMITH_WORKSPACE_ID=886a2dff-935c-4daa-a498-6348dc8d4420` optional & exported for binding).
- [x] Owner confirms account tier (`free_10_2026`), private project visibility, trace cost/quota (`0/5,000` baseline), and grants 2-trace upload approval.
- [x] Execute Step 4 (`trace-success`) and Step 5 (`trace-failure`) in fresh `test_vr_*` namespaces (single run each; zero reruns; eventual-consistency 404 disclosed).
- [x] Verify redaction & privacy (`HTTP 401` unauth, `shared_link=None`, 0 leaks), save `04-verification/evidence/cp10-traces.txt`, drop temp namespaces.
- [x] Authenticated owner browser check of both private URLs completed visually (`trace-success` and `trace-failure`).
- [ ] Reviewer-access decision (private walkthrough / single-run share links / sanitized exports before `~2027-01-13`) and final `V112` review disposition.

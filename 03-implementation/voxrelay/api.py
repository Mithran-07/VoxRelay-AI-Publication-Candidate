"""Local FastAPI boundary for VoxRelay AI (G63, 11-FASTAPI.md v2.0).

Loopback-only single-worker HTTP facade delegating all workflow logic to the injected
GraphService protocol and read-only repository/audit ports. Never chooses scheduling actions
and never leaks stack traces, credentials, or database URIs.
"""

from __future__ import annotations

import json
import re
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import date, datetime
from functools import lru_cache
from pathlib import Path
from typing import Annotated, Any, Literal, Protocol, Union
from uuid import UUID, uuid4

from fastapi import FastAPI, Header, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, field_validator

from voxrelay.clock import Clock, SystemClock
from voxrelay.config import Settings
from voxrelay.contracts import (
    Attempt,
    CallStatus,
    ContractError,
    DecisionResult,
    Error,
    IdempotencyConflictError,
    InvalidTransitionError,
    ModelOutputError,
    ModelTimeoutError,
    OfferExpiredError,
    OfferReply,
    PersistenceUnavailableError,
    QueueEntry,
    Resolution,
    ResolutionConsumedError,
    RetrievalError,
    ScheduleRow,
    Slot,
    SlotConflictError,
    StaleVersionError,
    Turn,
    TurnKind,
    TurnResult,
    UnknownTargetError,
    compute_request_fingerprint,
)
from voxrelay.tracing import TracingConfig, configure_tracing

_IDEMPOTENCY_KEY_RE = re.compile(r"^[\x21-\x7e]{1,128}$")
_SCENARIO_FIXTURE_PATH = Path(__file__).resolve().parents[1] / "fixtures" / "scenario.json"


@lru_cache(maxsize=1)
def _load_fixture_aliases() -> tuple[dict[str, str], dict[str, str]]:
    """Load read-only visit and waiting-list aliases from the mock scenario fixture."""
    if not _SCENARIO_FIXTURE_PATH.exists():
        return {}, {}
    try:
        data = json.loads(_SCENARIO_FIXTURE_PATH.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}, {}
    visits = {
        str(row["visit_id"]): str(row["alias"])
        for row in data.get("visits", [])
        if row.get("visit_id") and row.get("alias")
    }
    waitlist = {
        str(row["waitlist_id"]): str(row["alias"])
        for row in data.get("waiting_list", [])
        if row.get("waitlist_id") and row.get("alias")
    }
    return visits, waitlist


def _has_json_content_type(request: Request) -> bool:
    raw = request.headers.get("content-type", "")
    media_type = raw.split(";", 1)[0].strip().lower()
    return media_type == "application/json" or media_type.endswith("+json")


class GraphServicePort(Protocol):
    async def start(self, attempt: Attempt) -> TurnResult: ...
    async def submit(self, turn: Turn, key: str) -> TurnResult: ...
    async def resume(self, ticket: UUID, resolution: Resolution, key: str) -> TurnResult: ...
    async def accept(self, waitlist_id: UUID, reply: OfferReply, key: str) -> DecisionResult: ...


class ScheduleReadPort(Protocol):
    async def schedule(self, day: date) -> list[ScheduleRow]: ...


class ActiveOffersReadPort(Protocol):
    async def active_offers(self, day: date) -> list[QueueEntry]: ...


class _StrictBody(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", frozen=True)


class SimulateStartBody(_StrictBody):
    kind: Literal["start"]
    visit_id: UUID
    expected_version: int = Field(..., gt=0)


class SimulateKeypadBody(_StrictBody):
    kind: Literal["keypad"]
    call_id: UUID
    turn_id: UUID
    value: str = Field(..., min_length=1, max_length=32)

    @field_validator("value")
    @classmethod
    def _non_blank(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("keypad value must not be blank")
        return v


class SimulateSilenceBody(_StrictBody):
    kind: Literal["silence"]
    call_id: UUID
    turn_id: UUID
    value: None = None


SimulateRequest = Annotated[
    Union[SimulateStartBody, SimulateKeypadBody, SimulateSilenceBody],
    Field(discriminator="kind"),
]
_SIMULATE_ADAPTER: TypeAdapter[Any] = TypeAdapter(SimulateRequest)


class DetailTextBody(_StrictBody):
    turn_id: UUID
    text: str = Field(..., min_length=1, max_length=2000)

    @field_validator("text")
    @classmethod
    def _non_blank(cls, v: str) -> str:
        stripped = v.strip()
        if not stripped:
            raise ValueError("text must not be blank")
        return stripped


class ScheduleRowView(ScheduleRow):
    alias: str | None = None


class ActiveOfferView(QueueEntry):
    alias: str | None = None
    slot: Slot | None = None
    expiry: datetime | None = None


class ScheduleView(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", frozen=True)

    service_date: date
    counts: dict[str, int]
    rows: list[ScheduleRowView]
    offers: list[ActiveOfferView] = Field(default_factory=list)


class HealthView(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", frozen=True)

    status: Literal["ok", "degraded"]
    postgres_ready: bool
    mongodb_ready: bool
    migration_ready: bool
    graph_ready: bool
    tracing_enabled: bool


def _require_idempotency_key(raw_key: str | None) -> str:
    if raw_key is None:
        raise ContractError("Missing required Idempotency-Key header.")
    key = raw_key.strip()
    if not _IDEMPOTENCY_KEY_RE.fullmatch(key):
        raise ContractError("Invalid Idempotency-Key header (expected 1-128 printable ASCII chars).")
    return key


def _error_response(
    status_code: int,
    code: str,
    message: str,
    *,
    retryable: bool = False,
    correlation_id: UUID | None = None,
) -> JSONResponse:
    err = Error(
        code=code,
        message=message,
        retryable=retryable,
        correlation_id=correlation_id or uuid4(),
    )
    return JSONResponse(status_code=status_code, content=err.model_dump(mode="json"))


def _map_domain_exception(exc: Exception) -> JSONResponse:
    if isinstance(exc, ContractError):
        return _error_response(422, "invalid_input", "Request validation failed.")
    if isinstance(exc, UnknownTargetError):
        return _error_response(404, "not_found", "Requested resource was not found.")
    if isinstance(exc, StaleVersionError):
        return _error_response(409, "stale_version", "Resource version is stale; reload and retry.")
    if isinstance(exc, IdempotencyConflictError):
        return _error_response(409, "key_reused", "Idempotency-Key was reused with a different payload.")
    if isinstance(exc, OfferExpiredError):
        return _error_response(409, "stale_offer", "Waiting-list offer is expired or no longer active.")
    if isinstance(exc, ResolutionConsumedError):
        return _error_response(409, "already_resolved", "Escalation ticket has already been resolved.")
    if isinstance(exc, SlotConflictError):
        return _error_response(409, "slot_conflict", "Requested technician slot is not available.")
    if isinstance(exc, InvalidTransitionError):
        return _error_response(409, "invalid_transition", "Action is not permitted in the current state.")
    if isinstance(exc, (ModelTimeoutError, ModelOutputError)):
        return _error_response(503, "model_unavailable", "Extraction service failed safely; escalate.", retryable=True)
    if isinstance(exc, RetrievalError):
        return _error_response(503, "retrieval_unavailable", "Knowledge retrieval failed safely; escalate.", retryable=True)
    if isinstance(exc, PersistenceUnavailableError):
        return _error_response(503, "store_unavailable", "Operational store is temporarily unavailable.", retryable=True)
    return _error_response(500, "internal_error", "Unexpected internal error.")


def create_app(
    *,
    graph: GraphServicePort | None = None,
    schedule_reader: ScheduleReadPort | None = None,
    offers_reader: ActiveOffersReadPort | None = None,
    clock: Clock | None = None,
    settings: Settings | None = None,
    health_check: Callable[[], Awaitable[dict[str, bool]]] | None = None,
    tracing_config: TracingConfig | None = None,
) -> FastAPI:
    """Create the VoxRelay AI FastAPI app with strict validation & injected service ports."""
    active_clock = clock or SystemClock()
    active_tracing = tracing_config or (
        configure_tracing(settings, apply_env=False)
        if settings is not None
        else TracingConfig(enabled=False, project=None, redaction_verified=True, reason="default_offline")
    )
    # In-memory request-key fingerprint cache enforces parent-level reuse conflict detection
    seen_requests: dict[tuple[str, str], str] = {}

    @asynccontextmanager
    async def _lifespan(_app: FastAPI):
        yield

    app = FastAPI(
        title="VoxRelay AI",
        version="0.1.0",
        lifespan=_lifespan,
    )

    def _check_parent_key(method: str, route: str, target: str, key: str, body_dict: dict[str, Any]) -> None:
        fp = compute_request_fingerprint(f"{method}:{route}", target, body_dict)
        slot = (f"{method}:{route}:{target}", key)
        prev = seen_requests.get(slot)
        if prev is not None and prev != fp:
            raise IdempotencyConflictError("Idempotency-Key reused with a different request payload.")
        seen_requests[slot] = fp

    @app.exception_handler(RequestValidationError)
    async def _validation_exc_handler(_req: Request, exc: RequestValidationError) -> JSONResponse:
        fields = sorted({".".join(str(p) for p in err.get("loc", ()) if p != "body") for err in exc.errors()})
        safe_fields = ", ".join(f for f in fields if f) or "body"
        return _error_response(422, "invalid_input", f"Invalid request fields: {safe_fields}.")

    @app.exception_handler(Exception)
    async def _generic_exc_handler(_req: Request, exc: Exception) -> JSONResponse:
        return _map_domain_exception(exc)

    @app.get("/health", response_model=HealthView)
    async def health() -> Response:
        if health_check is None:
            pg_ok = schedule_reader is not None
            mg_ok = True
            mig_ok = schedule_reader is not None
            gr_ok = graph is not None
        else:
            checks = await health_check()
            pg_ok = bool(checks.get("postgres_ready", False))
            mg_ok = bool(checks.get("mongodb_ready", False))
            mig_ok = bool(checks.get("migration_ready", False))
            gr_ok = bool(checks.get("graph_ready", False))

        all_ok = pg_ok and mg_ok and mig_ok and gr_ok
        view = HealthView(
            status="ok" if all_ok else "degraded",
            postgres_ready=pg_ok,
            mongodb_ready=mg_ok,
            migration_ready=mig_ok,
            graph_ready=gr_ok,
            tracing_enabled=active_tracing.enabled,
        )
        return JSONResponse(status_code=200 if all_ok else 503, content=view.model_dump(mode="json"))

    @app.get("/api/v1/schedule/tomorrow", response_model=ScheduleView)
    async def get_tomorrow_schedule() -> Response:
        if schedule_reader is None:
            return _error_response(503, "store_unavailable", "Schedule repository is unavailable.", retryable=True)
        day = active_clock.tomorrow_date()
        try:
            rows = await schedule_reader.schedule(day)
            offers = await offers_reader.active_offers(day) if offers_reader is not None else []
        except Exception as exc:
            return _map_domain_exception(exc)
        counts: dict[str, int] = {
            "total": len(rows),
            "dispatchable": sum(1 for r in rows if r.is_dispatchable),
            "reserved": sum(1 for r in rows if r.slot_state.value == "reserved"),
            "released": sum(1 for r in rows if r.slot_state.value == "released"),
            "active_offers": len(offers),
        }
        visit_aliases, wl_aliases = _load_fixture_aliases()
        row_views = [
            ScheduleRowView(**r.model_dump(), alias=visit_aliases.get(str(r.visit_id)))
            for r in rows
        ]
        offer_views = [
            ActiveOfferView(
                **o.model_dump(),
                alias=wl_aliases.get(str(o.waitlist_id)),
                slot=o.offered_slot,
                expiry=o.expires_at,
            )
            for o in offers
        ]
        view = ScheduleView(service_date=day, counts=counts, rows=row_views, offers=offer_views)
        return JSONResponse(status_code=200, content=view.model_dump(mode="json"))

    @app.post("/api/v1/calls/simulate", response_model=TurnResult)
    async def simulate_call(
        request: Request,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ) -> Response:
        if graph is None:
            return _error_response(503, "store_unavailable", "Workflow service is unavailable.", retryable=True)
        if not _has_json_content_type(request):
            return _error_response(415, "unsupported_media_type", "Content-Type must be application/json.")
        try:
            key = _require_idempotency_key(idempotency_key)
            raw_bytes = await request.body()
            payload = json.loads(raw_bytes)
            body = _SIMULATE_ADAPTER.validate_json(json.dumps(payload))
        except Exception as exc:
            if isinstance(exc, json.JSONDecodeError):
                return _error_response(422, "invalid_input", "Request body must be valid JSON.")
            if isinstance(exc, ContractError):
                return _map_domain_exception(exc)
            return _error_response(422, "invalid_input", "Request validation failed.")

        try:
            if body.kind == "start":
                _check_parent_key("POST", "/api/v1/calls/simulate", str(body.visit_id), key, body.model_dump(mode="json"))
                attempt = Attempt(
                    visit_id=body.visit_id,
                    expected_version=body.expected_version,
                    request_key=key,
                )
                result = await graph.start(attempt)
            elif body.kind == "keypad":
                _check_parent_key("POST", "/api/v1/calls/simulate", str(body.call_id), key, body.model_dump(mode="json"))
                turn = Turn(call_id=body.call_id, turn_id=body.turn_id, kind=TurnKind.KEYPAD, value=body.value)
                result = await graph.submit(turn, key)
            else:
                _check_parent_key("POST", "/api/v1/calls/simulate", str(body.call_id), key, body.model_dump(mode="json"))
                turn = Turn(call_id=body.call_id, turn_id=body.turn_id, kind=TurnKind.SILENCE, value=None)
                result = await graph.submit(turn, key)
        except Exception as exc:
            return _map_domain_exception(exc)

        status_code = 202 if result.status == CallStatus.PAUSED else 200
        return JSONResponse(status_code=status_code, content=result.model_dump(mode="json"))

    @app.post("/api/v1/calls/{call_id}/details", response_model=TurnResult)
    async def submit_details(
        call_id: UUID,
        request: Request,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ) -> Response:
        if graph is None:
            return _error_response(503, "store_unavailable", "Workflow service is unavailable.", retryable=True)
        if not _has_json_content_type(request):
            return _error_response(415, "unsupported_media_type", "Content-Type must be application/json.")
        try:
            key = _require_idempotency_key(idempotency_key)
            body = DetailTextBody.model_validate_json(await request.body())
            _check_parent_key("POST", "/api/v1/calls/{call_id}/details", str(call_id), key, body.model_dump(mode="json"))
            turn = Turn(call_id=call_id, turn_id=body.turn_id, kind=TurnKind.TEXT, value=body.text)
            result = await graph.submit(turn, key)
        except Exception as exc:
            if isinstance(exc, ContractError):
                return _map_domain_exception(exc)
            if type(exc).__name__ == "ValidationError":
                return _error_response(422, "invalid_input", "Request validation failed.")
            return _map_domain_exception(exc)

        status_code = 202 if result.status == CallStatus.PAUSED else 200
        return JSONResponse(status_code=status_code, content=result.model_dump(mode="json"))

    @app.post("/api/v1/escalations/{escalation_id}/resolve", response_model=DecisionResult)
    async def resolve_escalation(
        escalation_id: UUID,
        request: Request,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ) -> Response:
        if graph is None:
            return _error_response(503, "store_unavailable", "Workflow service is unavailable.", retryable=True)
        if not _has_json_content_type(request):
            return _error_response(415, "unsupported_media_type", "Content-Type must be application/json.")
        try:
            key = _require_idempotency_key(idempotency_key)
            resolution = Resolution.model_validate_json(await request.body())
            _check_parent_key(
                "POST",
                "/api/v1/escalations/{escalation_id}/resolve",
                str(escalation_id),
                key,
                resolution.model_dump(mode="json"),
            )
            turn_res = await graph.resume(escalation_id, resolution, key)
            if turn_res.decision is None or turn_res.status == CallStatus.PAUSED:
                return _error_response(
                    409,
                    "invalid_transition",
                    "Resolution was not accepted; ticket remains paused for review.",
                    correlation_id=turn_res.correlation_id,
                )
        except Exception as exc:
            if type(exc).__name__ == "ValidationError":
                return _error_response(422, "invalid_input", "Request validation failed.")
            return _map_domain_exception(exc)

        return JSONResponse(status_code=200, content=turn_res.decision.model_dump(mode="json"))

    @app.post("/api/v1/waitlist/{waitlist_id}/accept", response_model=DecisionResult)
    async def accept_waitlist(
        waitlist_id: UUID,
        request: Request,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ) -> Response:
        if graph is None:
            return _error_response(503, "store_unavailable", "Workflow service is unavailable.", retryable=True)
        if not _has_json_content_type(request):
            return _error_response(415, "unsupported_media_type", "Content-Type must be application/json.")
        try:
            key = _require_idempotency_key(idempotency_key)
            reply = OfferReply.model_validate_json(await request.body())
            _check_parent_key(
                "POST",
                "/api/v1/waitlist/{waitlist_id}/accept",
                str(waitlist_id),
                key,
                reply.model_dump(mode="json"),
            )
            decision = await graph.accept(waitlist_id, reply, key)
        except Exception as exc:
            if type(exc).__name__ == "ValidationError":
                return _error_response(422, "invalid_input", "Request validation failed.")
            return _map_domain_exception(exc)

        return JSONResponse(status_code=200, content=decision.model_dump(mode="json"))

    return app

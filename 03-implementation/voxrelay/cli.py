"""Thin argparse + HTTPX CLI client for VoxRelay AI (G63, 11-FASTAPI.md v2.0).

Commands:
  schedule
  call <visit> [--expected-version N] [--key K] [--text T | --silence]
  accept <waitlist> <offer-token> [--decline] [--key K]
  resolve <ticket> <action> --expected-version N --notes TEXT --evidence TEXT [--key K]
  human-cases   (read-only local MongoDB audit helper)
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import pathlib
import sys
import uuid
from datetime import datetime
from typing import Any

import httpx
from pydantic import ValidationError

from voxrelay.contracts import Slot

DEFAULT_BASE_URL = "http://127.0.0.1:8000"
SCENARIO_PATH = pathlib.Path(__file__).resolve().parents[1] / "fixtures" / "scenario.json"


def load_aliases(path: pathlib.Path = SCENARIO_PATH) -> dict[str, str]:
    """Load mock visit/waitlist/technician aliases (e.g. V1 -> UUID) for local CLI convenience."""
    if not path.exists():
        return {}
    data = json.loads(path.read_text(encoding="utf-8"))
    aliases: dict[str, str] = {}
    for section in ("visits", "waitlist", "waiting_list", "technicians", "customers"):
        for item in data.get(section, []):
            alias = item.get("alias")
            for id_key in ("visit_id", "waitlist_id", "technician_id", "customer_id"):
                if alias and id_key in item:
                    aliases[str(alias).upper()] = str(item[id_key])
    return aliases


def resolve_id(raw: str, aliases: dict[str, str]) -> str:
    return aliases.get(raw.upper(), raw)


def derive_request_key(prefix: str, *parts: str) -> str:
    """Derive a deterministic printable-ASCII idempotency key safe for transport retries."""
    digest = hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()[:24]
    return f"{prefix}:{digest}"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="voxrelay-cli", description="VoxRelay AI local CLI simulator")
    parser.add_argument("--base-url", default=DEFAULT_BASE_URL, help="Local FastAPI loopback URL")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("schedule", help="Display tomorrow's schedule by technician")

    p_call = sub.add_parser("call", help="Simulate a visit confirmation call")
    p_call.add_argument("visit", help="Visit alias (e.g. V1) or UUID")
    p_call.add_argument("--expected-version", type=int, default=1)
    p_call.add_argument("--keypad", default=None, help="Simulated IVR digit (e.g. 1, 2, 3, 7)")
    p_call.add_argument("--silence", action="store_true", help="Simulate unanswered call")
    p_call.add_argument("--text", default=None, help="Optional follow-up customer detail text")
    p_call.add_argument("--key", default=None, help="Explicit Idempotency-Key for retry safety")

    p_acc = sub.add_parser("accept", help="Record mock waiting-list offer reply")
    p_acc.add_argument("waitlist", help="Waitlist alias (e.g. W1) or UUID")
    p_acc.add_argument("offer_token", help="Active offer token UUID")
    p_acc.add_argument("--decline", action="store_true", help="Decline instead of accept")
    p_acc.add_argument("--key", default=None)

    p_res = sub.add_parser("resolve", help="Resolve a paused human escalation ticket")
    p_res.add_argument("ticket", help="Escalation ticket UUID")
    p_res.add_argument(
        "action",
        choices=["RETAIN_UNCONFIRMED", "CONFIRM_VISIT", "CANCEL_VISIT", "RESCHEDULE_VISIT"],
    )
    p_res.add_argument("--expected-version", type=int, required=True)
    p_res.add_argument("--technician", default=None, help="Technician alias (e.g. T2) or UUID for RESCHEDULE_VISIT")
    p_res.add_argument("--start", default=None, help="Aware ISO-8601 slot start for RESCHEDULE_VISIT")
    p_res.add_argument("--end", default=None, help="Aware ISO-8601 slot end for RESCHEDULE_VISIT")
    p_res.add_argument("--notes", required=True)
    p_res.add_argument("--evidence", required=True)
    p_res.add_argument("--key", default=None)

    sub.add_parser("human-cases", help="List cases sent to a human (read-only local MongoDB query)")
    return parser


def _format_output(data: dict[str, Any]) -> str:
    return json.dumps(data, indent=2, ensure_ascii=False)


def run_cli(
    argv: list[str] | None = None,
    *,
    client: httpx.Client | None = None,
    human_cases_loader: Any | None = None,
) -> tuple[int, str]:
    args = build_parser().parse_args(argv)
    aliases = load_aliases()

    if args.command == "human-cases":
        if human_cases_loader is not None:
            cases = human_cases_loader()
        else:
            from voxrelay.audit import AuditStore
            from voxrelay.config import load_settings

            async def _fetch() -> list[dict[str, Any]]:
                store = AuditStore.from_settings(load_settings())
                try:
                    rows = await store.human_cases()
                    return [r.model_dump(mode="json") for r in rows]
                finally:
                    await store.close()

            cases = asyncio.run(_fetch())
        return 0, _format_output({"human_cases": cases})

    owns_client = client is None
    http = client or httpx.Client(base_url=args.base_url, timeout=15.0)
    try:
        if args.command == "schedule":
            resp = http.get("/api/v1/schedule/tomorrow")
            return (0 if resp.status_code == 200 else 1), _format_output(resp.json())

        if args.command == "call":
            visit_id = resolve_id(args.visit, aliases)
            base_key = args.key or derive_request_key("call", visit_id, str(args.expected_version))
            r_start = http.post(
                "/api/v1/calls/simulate",
                headers={"Idempotency-Key": f"{base_key}:start"},
                json={"kind": "start", "visit_id": visit_id, "expected_version": args.expected_version},
            )
            if r_start.status_code not in (200, 202):
                return 1, _format_output(r_start.json())
            payload = r_start.json()
            call_id = payload["call_id"]

            if payload.get("status") != "awaiting_key":
                return 0, _format_output(payload)

            if args.silence or args.keypad is not None:
                turn_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{base_key}:ivr"))
                ivr_body = (
                    {"kind": "silence", "call_id": call_id, "turn_id": turn_id, "value": None}
                    if args.silence
                    else {"kind": "keypad", "call_id": call_id, "turn_id": turn_id, "value": args.keypad}
                )
                r_ivr = http.post(
                    "/api/v1/calls/simulate",
                    headers={"Idempotency-Key": f"{base_key}:ivr"},
                    json=ivr_body,
                )
                if r_ivr.status_code not in (200, 202):
                    return 1, _format_output(r_ivr.json())
                payload = r_ivr.json()

            if args.text is not None:
                if payload.get("status") != "awaiting_details":
                    return 0, _format_output(payload)
                turn_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{base_key}:details"))
                r_det = http.post(
                    f"/api/v1/calls/{call_id}/details",
                    headers={"Idempotency-Key": f"{base_key}:details"},
                    json={"turn_id": turn_id, "text": args.text},
                )
                if r_det.status_code not in (200, 202):
                    return 1, _format_output(r_det.json())
                payload = r_det.json()

            return 0, _format_output(payload)

        if args.command == "accept":
            wl_id = resolve_id(args.waitlist, aliases)
            accepted = not args.decline
            key = args.key or derive_request_key("accept", wl_id, args.offer_token, str(accepted))
            resp = http.post(
                f"/api/v1/waitlist/{wl_id}/accept",
                headers={"Idempotency-Key": key},
                json={"offer_token": args.offer_token, "accepted": accepted},
            )
            return (0 if resp.status_code == 200 else 1), _format_output(resp.json())

        if args.command == "resolve":
            slot_payload: dict[str, Any] | None = None
            key_parts = [args.ticket, args.action, str(args.expected_version)]
            has_slot_flag = any(v is not None for v in (args.technician, args.start, args.end))
            if args.action == "RESCHEDULE_VISIT":
                if not all(v is not None for v in (args.technician, args.start, args.end)):
                    return 1, _format_output(
                        {
                            "code": "invalid_input",
                            "message": "RESCHEDULE_VISIT requires --technician, --start, and --end.",
                        }
                    )
                tech_id = resolve_id(args.technician, aliases)
                try:
                    validated_slot = Slot(
                        technician_id=uuid.UUID(tech_id),
                        start=datetime.fromisoformat(args.start),
                        end=datetime.fromisoformat(args.end),
                    )
                except (ValueError, ValidationError) as exc:
                    return 1, _format_output(
                        {"code": "invalid_input", "message": f"Invalid slot parameters: {exc}"}
                    )
                slot_payload = validated_slot.model_dump(mode="json")
                key_parts.extend((tech_id, args.start, args.end))
            elif has_slot_flag:
                return 1, _format_output(
                    {
                        "code": "invalid_input",
                        "message": "Slot flags (--technician, --start, --end) are only allowed for RESCHEDULE_VISIT.",
                    }
                )
            key = args.key or derive_request_key("resolve", *key_parts)
            resp = http.post(
                f"/api/v1/escalations/{args.ticket}/resolve",
                headers={"Idempotency-Key": key},
                json={
                    "expected_version": args.expected_version,
                    "action": args.action,
                    "slot": slot_payload,
                    "notes": args.notes,
                    "evidence": args.evidence,
                },
            )
            return (0 if resp.status_code == 200 else 1), _format_output(resp.json())

        return 1, _format_output({"error": "unknown_command"})
    finally:
        if owns_client:
            http.close()


def main() -> int:
    code, text = run_cli()
    print(text)
    return code


if __name__ == "__main__":
    sys.exit(main())

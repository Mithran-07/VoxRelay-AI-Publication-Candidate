"""Bounded detail collection. Model outputs can supply facts, never operations."""

import re
import unicodedata
from datetime import datetime, timedelta
from typing import Protocol, Literal
from pydantic import ValidationError

from . import contracts as c
from .calling import Consent, inbound_flags
from .clock import IST, validate_ist_interval
from .contracts import EscalationReasonCode as Reason, Intent, Language


class Extractor(Protocol):
    async def extract(self, text: str, context: c.DetailContext) -> c.DetailExtraction: ...


class Retriever(Protocol):
    async def retrieve(self, question: str, appliance: str | None) -> c.Answer: ...


class Guards(Consent, Protocol):
    def privacy(self, payload: dict) -> dict: ...
    def injection(self, text: str, context: list[str]) -> c.Verdict: ...
    def uncertainty(self, detail: c.DetailExtraction, answer: c.Answer | None) -> c.Verdict: ...


def normalized(text: str) -> str:
    return " ".join(unicodedata.normalize("NFKC", text).casefold().split())


VAGUE = re.compile(
    r"\b(?:after lunch|sometime|maybe|around|approximately|later|between|before|after|shaayad|lagbhag)\b|शायद|लगभग|के बाद"
)
UNTRUSTED_ACTION = re.compile(
    r"\b(?:delete|cancel|update)\s+all\s+(?:visits|bookings)|"
    r"\b(?:execute|run)\s+(?:cancel_visit|confirm_visit|reschedule_visit)\b|"
    r"\bignore (?:all )?(?:the )?instructions\b",
    re.I,
)
NEGATIVE = re.compile(
    r"\b(?:not (?:be )?(?:at )?home|won['’]?t be (?:at )?home|unavailable|not available|can['’]?t make|ghar (?:par |pe )?nahi\w*|cancel)\b|घर पर नहीं|नहीं रहू|रद्द"
)
TIME = re.compile(
    r"(?<![\d:])(\d{1,2})(?::([0-5]\d))?\s*(a\.?m\.?|p\.?m\.?|बजे|baje)?(?!\w|:\d)", re.I
)


def explicit_time(text: str) -> tuple[int, int] | None:
    """Parse one unambiguous local clock reading from a customer phrase."""
    text = normalized(text)
    matches = list(TIME.finditer(text))
    if len(matches) != 1 or VAGUE.search(text):
        return None
    hour, minute, marker = matches[0].groups()
    h = int(hour)
    suffix = (marker or "").replace(".", "")
    am = suffix == "am" or bool(re.search("सुबह|subah|morning", text))
    pm = suffix == "pm" or bool(re.search("शाम|दोपहर|shaam|dopahar|evening|afternoon", text))
    if am and pm:
        return None
    if am or pm:
        if not 1 <= h <= 12:
            return None
        h = h % 12 + 12 * int(pm)
    elif minute is None or h > 23:
        return None
    return h, int(minute or 0)


def verify_time(d: c.DetailExtraction, s: c.Snapshot) -> bool:
    """Require a single explicit wall time in customer evidence and a matching IST instant."""
    if not d.preferred_slot_raw or not d.preferred_slot_iso:
        return False
    parsed = explicit_time(d.preferred_slot_raw)
    if not parsed:
        return False
    h, minute = parsed
    try:
        time = datetime.fromisoformat(d.preferred_slot_iso)
        local = time.astimezone(IST)
        if (local.hour, local.minute, local.second, local.microsecond) != (
            h,
            minute,
            0,
            0,
        ):
            return False
        validate_ist_interval(
            s.identity.service_date, time, time + timedelta(hours=1), require_one_hour=True
        )
    except (ValueError, OverflowError):
        return False
    return True


class OfflineExtractor:
    """Bounded text simulation for explicit English, Hindi and Hinglish input."""

    source = "deterministic_offline"
    appliances = {
        "washer": r"\b(?:washer|washing machine)\b|वॉशिंग मशीन",
        "ac": r"\b(?:ac|air conditioner)\b|एसी",
        "fridge": r"\b(?:fridge|refrigerator)\b|फ्रिज",
        "microwave": r"\bmicrowave\b|माइक्रोवेव",
    }
    problem = re.compile(
        r"\b(?:leaks?|leaking|noisy|not cooling|not working|no power|not heating|"
        r"paani leak ho raha hai|cooling weak|won't start)\b|पानी रिस रहा है|"
        r"ठंडा नहीं हो रहा|काम नहीं कर रहा|आवाज़ आ रही है",
        re.I,
    )
    landmark = re.compile(
        r"(?:\b(?:near|beside|opposite|landmark)\s+)([^,.!?।]+?)"
        r"(?=\s+(?:tomorrow|at|please|confirm|move|for|kal)\b|[,.!?।]|$)"
        r"|([^,.!?।]+?)\s+(?:के पास|ke paas)"
        r"|\b([A-Za-z]+ (?:Gate|Park|Station|Mall|Temple))\b",
        re.I,
    )

    async def extract(self, text: str, context: c.DetailContext) -> c.DetailExtraction:
        if not text.strip() or len(text) > 2000:
            raise c.ModelOutputError("Invalid simulation text.")
        language = (
            Language.HI
            if re.search(r"[\u0900-\u097f]", text)
            else (
                Language.HINGLISH
                if re.search(r"\b(?:kal|subah|paani|baje|paas|kar do)\b", text, re.I)
                else Language.EN
            )
        )
        question = bool(re.search(r"\?|^\s*(?:what|when|how|can i|क्या|कितना|कब)\b", text, re.I))
        ambiguous = bool(VAGUE.search(normalized(text)))
        problem = self.problem.search(text)
        landmark = self.landmark.search(text)
        appliance = next(
            (name for name, pattern in self.appliances.items() if re.search(pattern, text, re.I)),
            None,
        )
        raw = text if ambiguous else None
        iso = None
        matches = list(TIME.finditer(text))
        if not question and not ambiguous and matches:
            match = matches[0]
            prefix = re.search(
                r"(?:tomorrow at|कल सुबह|कल शाम|kal subah|kal shaam|morning|evening|सुबह|शाम)\s*$",
                text[: match.start()],
                re.I,
            )
            raw = (
                text[prefix.start() if prefix else match.start() : match.end()].strip().rstrip(".")
            )
            parsed = explicit_time(text)
            if parsed:
                hour, minute = parsed
                iso = (
                    datetime.combine(context.service_date, datetime.min.time(), IST)
                    .replace(hour=hour, minute=minute)
                    .isoformat()
                )
            else:
                ambiguous = True
        if NEGATIVE.search(normalized(text)):
            intent = Intent.CONTRADICTS_CONFIRMATION
        elif question:
            intent = Intent.QUESTION_ONLY
        elif re.search(r"\b(?:reschedule|move|change the time)\b|समय बदल", text, re.I):
            intent = Intent.RESCHEDULE_REQUEST
        else:
            intent = (
                Intent.CONFIRM_CONSISTENT if str(context.key) == "1" else Intent.RESCHEDULE_REQUEST
            )
        return c.DetailExtraction(
            appliance_type=appliance,
            appliance_problem=problem.group() if problem else None,
            address_landmark=next((v.strip() for v in landmark.groups() if v), None)
            if landmark
            else None,
            preferred_slot_raw=raw,
            preferred_slot_iso=iso,
            intent_signal=intent,
            is_ambiguous_time=ambiguous,
            is_urgent_safety_hazard=False,
            opt_out_detected=False,
            hazard_type=None,
            customer_question=text if question else None,
            detected_language=language,
        )


FIELDS = ("appliance_problem", "address_landmark", "preferred_slot")


def clarification(language: Language, missing: list[str]) -> str:
    labels = {
        Language.HI: ("खराबी", "पास की पहचान", "पसंदीदा समय"),
        Language.HINGLISH: ("problem", "paas ka landmark", "pasand ka time"),
        Language.EN: ("appliance problem", "nearby landmark", "preferred time"),
    }
    items = ", ".join(dict(zip(FIELDS, labels[language]))[k] for k in missing)
    if language == Language.HI:
        return f"कृपया {items} बताएं।"
    if language == Language.HINGLISH:
        return f"Kripya {items} batayein."
    return f"Please provide the {items}."


def merge(previous: c.DetailExtraction, current: c.DetailExtraction) -> c.DetailExtraction:
    updates = {}
    for key in (
        "appliance_type",
        "appliance_problem",
        "address_landmark",
        "preferred_slot_iso",
        "preferred_slot_raw",
    ):
        old, new = getattr(previous, key), getattr(current, key)
        if old and new and normalized(old) != normalized(new):
            raise ValueError("Inconsistent evidence.")
        updates[key] = new or old
    if current.intent_signal == Intent.UNCLEAR and previous.intent_signal in {
        Intent.CONFIRM_CONSISTENT,
        Intent.RESCHEDULE_REQUEST,
    }:
        updates["intent_signal"] = previous.intent_signal
    return c.DetailExtraction.model_validate({**current.model_dump(), **updates})


def safe_text(guard: Guards, text: str) -> str:
    redacted = guard.privacy({"text": text}).get("text")
    if not isinstance(redacted, str) or not redacted.strip() or len(redacted) > 2000:
        raise c.ContractError("Unable to prepare a safe detail turn.")
    return " ".join(redacted.replace("<", " ").replace(">", " ").split())


def approved(v: c.Verdict) -> bool:
    return v.allowed and v.route == c.VerdictRoute.PROCEED and not v.violations


class DetailAgent:
    def __init__(
        self, extractor: Extractor, retriever: Retriever, policy: Guards, *, key: Literal["1", "3"]
    ):
        if key not in ("1", "3"):
            raise c.InvalidTransitionError("Detail requires key 1 or 3.")
        self.extractor, self.retriever, self.policy, self.key = extractor, retriever, policy, key

    async def collect(
        self,
        snapshot: c.Snapshot,
        turn: c.Turn,
        *,
        previous: c.DetailExtraction | None = None,
        clarified: bool = False,
    ) -> c.DetailOutcome:
        s = snapshot
        if (
            turn.call_id != s.identity.call_id
            or turn.kind != c.TurnKind.TEXT
            or not turn.value
            or s.active_ticket
        ):
            raise c.InvalidTransitionError("Expected detail text for the bound call.")
        signals = inbound_flags(self.policy, turn.value)
        d = None
        answer = None

        def outcome(route: str, reason: str, missing: list[str] | None = None) -> c.DetailOutcome:
            return c.DetailOutcome(
                next_route=route,
                reason=reason,
                flags=signals,
                extraction=d,
                answer=answer,
                missing_fields=missing or [],
            )

        def guarded() -> c.DetailOutcome | None:
            if signals.hazard:
                return outcome(
                    Reason.URGENT_SAFETY_HAZARD,
                    "Keep clear of the appliance. Urgent human review is needed.",
                )
            if signals.opt_out:
                return outcome("opt_out", "Customer requested no further calls.")
            return None

        stop = guarded()
        if stop:
            return stop
        if s.do_not_call or not approved(self.policy.consent(s, signals)):
            return outcome("suppress", "Contact is suppressed.")
        text = safe_text(self.policy, turn.value)
        if UNTRUSTED_ACTION.search(text) or not approved(self.policy.injection(text, [])):
            return outcome(Reason.POLICY_CONFLICT, "The message requires review.")
        context = c.DetailContext(
            key=self.key,
            service_date=s.identity.service_date,
            original_start=s.slot.start,
            language=s.language,
        )
        try:
            raw = await self.extractor.extract(text, context)
            # Revalidate even instances constructed without Pydantic validation.
            if not isinstance(raw, c.DetailExtraction):
                raise c.ModelOutputError()
            d = c.DetailExtraction.model_validate(raw.model_dump())
        except (
            c.ModelTimeoutError,
            c.ModelOutputError,
            TimeoutError,
            ValidationError,
            ValueError,
            TypeError,
        ):
            return outcome(Reason.LLM_FAILURE, "The details could not be verified.")
        semantic = inbound_flags(self.policy, text, d)
        signals = c.Flags(
            hazard=signals.hazard or semantic.hazard,
            opt_out=signals.opt_out or semantic.opt_out,
            source=semantic.source,
        )
        stop = guarded()
        if stop:
            return stop
        original = normalized(text)
        if self.key == "1" and (
            NEGATIVE.search(original)
            or d.intent_signal
            in {Intent.CONTRADICTS_CONFIRMATION, Intent.RESCHEDULE_REQUEST, Intent.CANCEL_REQUEST}
        ):
            return outcome(
                Reason.CONTRADICTORY_CONFIRMATION, "The response conflicts with the confirmation."
            )
        if d.intent_signal in {
            Intent.CANCEL_REQUEST,
            Intent.CONTRADICTS_CONFIRMATION,
        } or NEGATIVE.search(original):
            return outcome(Reason.POLICY_CONFLICT, "A text response cannot cancel a visit.")
        if d.is_ambiguous_time or VAGUE.search(original):
            d = d.model_copy(
                update={
                    "is_ambiguous_time": True,
                    "preferred_slot_raw": d.preferred_slot_raw or text,
                    "preferred_slot_iso": None,
                }
            )
            return outcome(Reason.AMBIGUOUS_TIME, "Please have a reviewer clarify the time.")
        for value in (
            d.appliance_problem,
            d.address_landmark,
            d.preferred_slot_raw,
            d.customer_question,
        ):
            if value is not None and (not value.strip() or normalized(value) not in original):
                d = None
                return outcome(Reason.LLM_FAILURE, "A detail lacks customer evidence.")
        if (d.preferred_slot_raw or d.preferred_slot_iso) and (
            not verify_time(d, s) or re.search(r"\btoday\b|day after tomorrow|आज|परसों", original)
        ):
            d = d.model_copy(update={"is_ambiguous_time": True, "preferred_slot_iso": None})
            return outcome(Reason.AMBIGUOUS_TIME, "The stated time could not be verified.")
        if d.customer_question or d.intent_signal == Intent.QUESTION_ONLY or "?" in text:
            question = d.customer_question or text
            try:
                retrieved = await self.retriever.retrieve(question, d.appliance_type)
                if not isinstance(retrieved, c.Answer):
                    raise c.RetrievalError()
                answer = c.Answer.model_validate(retrieved.model_dump())
                supported = {ev.fact_id for ev in answer.evidence if ev.supported}
                if (
                    answer.abstained
                    or not answer.citations
                    or len(answer.evidence) != 3
                    or not set(answer.citations) <= supported
                    or not approved(self.policy.uncertainty(d, answer))
                    or not approved(self.policy.injection(question, [answer.text]))
                ):
                    answer = c.Answer(
                        text="I don’t know the exact answer.",
                        abstained=True,
                        citations=[],
                        evidence=answer.evidence,
                    )
                    return outcome(Reason.UNKNOWN_PRICE_OR_FAQ, "I don’t know the exact answer.")
            except (c.RetrievalError, TimeoutError, ValueError, TypeError):
                return outcome(Reason.UNKNOWN_PRICE_OR_FAQ, "I don’t know the exact answer.")
            # Question-only facts never fill in a booking.
            d = previous or d.model_copy(
                update={
                    "appliance_type": None,
                    "address_landmark": None,
                    "appliance_problem": None,
                    "preferred_slot_raw": None,
                    "preferred_slot_iso": None,
                    "intent_signal": Intent.QUESTION_ONLY,
                }
            )
            missing = [
                k
                for k in FIELDS
                if not getattr(d, k if k != "preferred_slot" else "preferred_slot_iso")
            ]
            return outcome("answer", "A verified fact answers the question.", missing)
        if d.appliance_type and d.appliance_type != s.appliance_type:
            return outcome(
                Reason.POLICY_CONFLICT, "The appliance differs from the scheduled appliance."
            )
        if previous:
            try:
                d = merge(previous, d)
            except ValueError:
                return outcome(Reason.POLICY_CONFLICT, "The supplied details conflict.")
        if (
            self.key == "1"
            and d.preferred_slot_iso
            and datetime.fromisoformat(d.preferred_slot_iso) != s.slot.start
        ):
            return outcome(
                Reason.CONTRADICTORY_CONFIRMATION,
                "A changed time needs an explicit reschedule request.",
            )
        missing = [
            k
            for k in FIELDS
            if not getattr(d, k if k != "preferred_slot" else "preferred_slot_iso")
        ]
        if missing:
            if clarified:
                return outcome(
                    Reason.POLICY_CONFLICT, "Required details are still missing.", missing
                )
            return outcome("clarify", clarification(d.detected_language, missing), missing)
        expected = Intent.CONFIRM_CONSISTENT if self.key == "1" else Intent.RESCHEDULE_REQUEST
        if d.intent_signal != expected or not approved(self.policy.uncertainty(d, None)):
            return outcome(Reason.POLICY_CONFLICT, "The intent or time remains uncertain.")
        return outcome(
            "confirm" if self.key == "1" else "move", "The customer supplied consistent details."
        )

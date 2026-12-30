"""Controllable Asia/Kolkata (IST) clock abstraction for reproducible scheduling."""

from __future__ import annotations

from datetime import UTC, date, datetime, time, timedelta
from typing import Protocol
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")
OPERATING_START_IST = time(8, 0)
OPERATING_END_IST = time(20, 0)
MOCK_VISIT_DURATION = timedelta(hours=1)
DEFAULT_OFFER_LIFETIME = timedelta(minutes=15)


class Clock(Protocol):
    """Protocol for injectable IST clock."""

    def now_ist(self) -> datetime: ...

    def now_utc(self) -> datetime: ...

    def today_date(self) -> date: ...

    def tomorrow_date(self) -> date: ...

    def offer_expires_at(self, *, minutes: int = 15) -> datetime: ...


class SystemClock:
    """Wall-clock implementation bound to Asia/Kolkata."""

    def now_ist(self) -> datetime:
        return datetime.now(IST)

    def now_utc(self) -> datetime:
        return datetime.now(UTC)

    def today_date(self) -> date:
        return self.now_ist().date()

    def tomorrow_date(self) -> date:
        return self.today_date() + timedelta(days=1)

    def offer_expires_at(self, *, minutes: int = 15) -> datetime:
        if minutes <= 0:
            raise ValueError("Offer lifetime minutes must be positive")
        return self.now_utc() + timedelta(minutes=minutes)


class FixedClock:
    """Deterministic controllable clock for automated tests."""

    def __init__(self, instant: datetime) -> None:
        if instant.tzinfo is None or instant.utcoffset() is None:
            raise ValueError("FixedClock requires a timezone-aware datetime")
        self._instant_utc = instant.astimezone(UTC)

    def now_ist(self) -> datetime:
        return self._instant_utc.astimezone(IST)

    def now_utc(self) -> datetime:
        return self._instant_utc

    def today_date(self) -> date:
        return self.now_ist().date()

    def tomorrow_date(self) -> date:
        return self.today_date() + timedelta(days=1)

    def offer_expires_at(self, *, minutes: int = 15) -> datetime:
        if minutes <= 0:
            raise ValueError("Offer lifetime minutes must be positive")
        return self._instant_utc + timedelta(minutes=minutes)

    def advance(self, delta: timedelta) -> None:
        self._instant_utc = self._instant_utc + delta

    def set_instant(self, instant: datetime) -> None:
        if instant.tzinfo is None or instant.utcoffset() is None:
            raise ValueError("FixedClock requires a timezone-aware datetime")
        self._instant_utc = instant.astimezone(UTC)


def parse_ist_slot(
    service_date: date,
    start_hhmm: str,
    end_hhmm: str,
    *,
    require_one_hour: bool = True,
) -> tuple[datetime, datetime]:
    """Construct validated aware IST half-open slot endpoints within 08:00-20:00."""
    sh, sm = (int(part) for part in start_hhmm.split(":"))
    eh, em = (int(part) for part in end_hhmm.split(":"))
    start_dt = datetime.combine(service_date, time(sh, sm), tzinfo=IST)
    end_dt = datetime.combine(service_date, time(eh, em), tzinfo=IST)
    validate_ist_interval(service_date, start_dt, end_dt, require_one_hour=require_one_hour)
    return start_dt, end_dt


def validate_ist_interval(
    service_date: date,
    start: datetime,
    end: datetime,
    *,
    require_one_hour: bool = True,
) -> None:
    """Validate finite aware interval within single-day 08:00-20:00 Asia/Kolkata bounds."""
    if start.tzinfo is None or start.utcoffset() is None:
        raise ValueError("Slot start must be timezone-aware")
    if end.tzinfo is None or end.utcoffset() is None:
        raise ValueError("Slot end must be timezone-aware")
    if not (start < end):
        raise ValueError("Slot start must be strictly before slot end")

    start_ist = start.astimezone(IST)
    end_ist = end.astimezone(IST)
    min_bound = datetime.combine(service_date, OPERATING_START_IST, tzinfo=IST)
    max_bound = datetime.combine(service_date, OPERATING_END_IST, tzinfo=IST)

    if start_ist < min_bound or end_ist > max_bound:
        raise ValueError(
            f"Slot [{start_ist.isoformat()}, {end_ist.isoformat()}) outside 08:00-20:00 IST on {service_date}"
        )
    if require_one_hour and (end_ist - start_ist) != MOCK_VISIT_DURATION:
        raise ValueError(
            f"Mock appointment duration must be exactly 1 hour; got {end_ist - start_ist}"
        )

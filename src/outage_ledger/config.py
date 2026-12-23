"""Settings in one place. Everything can be overridden by environment variables."""

import os
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path

API_BASE = "https://data.elexon.co.uk/bmrs/api/v1"
USER_AGENT = "outage-ledger/0.1 (local study project)"
SECONDS_BETWEEN_REQUESTS = 1.0
UNITS_PER_REQUEST = 150
MESSAGES_PER_REQUEST = 50

LONDON = "Europe/London"
RUN_ORDER = ("II", "SF", "R1", "R2", "R3", "RF", "DF")
EVENT_STATUSES = ("Active", "Inactive", "Dismissed")
UNAVAILABILITY = "UnavailabilitiesOfElectricityFacilities"
PRODUCTION = "Production unavailability"

HALF_HOUR_SECONDS = 1800
TOLERANCE_MIN_MW = 1.0
TOLERANCE_SHARE = 0.01


def _day(name: str, default: str) -> date:
    return date.fromisoformat(os.environ.get(name, default))


@dataclass(frozen=True)
class Settings:
    """The study window: 12 months of output, and notices until seven weeks later.

    The extra notice weeks exist because October output was only published in November and
    December: an as-of question about that output needs a known time in December.
    """

    raw: Path = field(default_factory=lambda: Path(os.environ.get("LEDGER_RAW", "data/raw")))
    warehouse: Path = field(
        default_factory=lambda: Path(os.environ.get("LEDGER_WAREHOUSE", "data/warehouse"))
    )
    first_day: date = field(default_factory=lambda: _day("LEDGER_FIRST_DAY", "2025-11-01"))
    last_output_day: date = field(
        default_factory=lambda: _day("LEDGER_LAST_OUTPUT_DAY", "2026-10-31")
    )
    last_notice_day: date = field(
        default_factory=lambda: _day("LEDGER_LAST_NOTICE_DAY", "2026-12-21")
    )


def utc_now() -> datetime:
    return datetime.now(UTC)

"""Build small raw folders for tests. Same layout and same writer as the real download."""

import json
from collections import defaultdict
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from outage_ledger.raw_store import RawStore

FETCHED = datetime(2026, 12, 23, 8, 0, tzinfo=UTC)
LONDON = ZoneInfo("Europe/London")

UNITS = [
    {"elexonBmUnit": "T_ALPHA-1", "nationalGridBmUnit": "ALPHA-1", "bmUnitName": "Alpha 1"},
    {"elexonBmUnit": "T_ALPHA-2", "nationalGridBmUnit": "ALPHA-2", "bmUnitName": "Alpha 2"},
    {"elexonBmUnit": "T_BRAVO-1", "nationalGridBmUnit": "BRAVO-1", "bmUnitName": "Bravo"},
    {"elexonBmUnit": "T_TWIN-1", "nationalGridBmUnit": "TWIN", "bmUnitName": "Twin a"},
    {"elexonBmUnit": "T_TWIN-2", "nationalGridBmUnit": "TWIN", "bmUnitName": "Twin b"},
    {"elexonBmUnit": None, "nationalGridBmUnit": "GHOST", "bmUnitName": "No Elexon id"},
]


def z(instant: datetime) -> str:
    return instant.strftime("%Y-%m-%dT%H:%M:%SZ")


def at(text: str) -> datetime:
    """`at("10-24 06:30")`: a UTC time in 2026."""
    return datetime.strptime(f"2026-{text}", "%Y-%m-%d %H:%M").replace(tzinfo=UTC)


def notice(
    mrid: str, revision: Any, published: datetime | str, start: Any, end: Any, mw: Any, **other: Any
) -> dict[str, Any]:
    """A valid message; `other` overrides or adds API fields, None removes one."""
    record = {
        "dataset": "REMIT",
        "mrid": mrid,
        "revisionNumber": revision,
        "publishTime": published if isinstance(published, str) else z(published),
        "createdTime": published if isinstance(published, str) else z(published),
        "messageType": "UnavailabilitiesOfElectricityFacilities",
        "eventType": "Production unavailability",
        "unavailabilityType": "Unplanned",
        "participantId": "TEST",
        "assetId": "T_ALPHA-1",
        "affectedUnit": "ALPHA-1",
        "normalCapacity": 400.0,
        "availableCapacity": mw,
        "unavailableCapacity": 0.0,
        "eventStatus": "Active",
        "eventStartTime": z(start) if isinstance(start, datetime) else start,
        "eventEndTime": z(end) if isinstance(end, datetime) else end,
        "cause": "Test",
    } | other
    return {key: value for key, value in record.items() if value is not None}


def segment(start: datetime, end: datetime, mw: float) -> dict[str, Any]:
    return {"startTime": z(start), "endTime": z(end), "capacity": mw}


def period_bounds(day: date, period: int) -> tuple[datetime, datetime]:
    midnight = datetime(day.year, day.month, day.day, tzinfo=LONDON).astimezone(UTC)
    start = midnight + timedelta(minutes=30 * (period - 1))
    return start, start + timedelta(minutes=30)


def periods(day: date) -> int:
    following = day + timedelta(days=1)
    return int((period_bounds(following, 1)[0] - period_bounds(day, 1)[0]).total_seconds() // 1800)


def metered(unit: str, day: date, period: int, mwh: Any, **other: Any) -> dict[str, Any]:
    end = period_bounds(day, period)[1]
    record = {
        "dataset": "B1610",
        "bmUnit": unit,
        "settlementDate": str(day),
        "settlementPeriod": period,
        "halfHourEndTime": end.strftime("%Y-%m-%dT%H:%M:%S"),
        "settlementRunType": "R1",
        "publishTime": z(end + timedelta(days=35)),
        "quantity": mwh,
    } | other
    return record


class RawFolder:
    """Collects records and writes them the way the client would."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.store = RawStore(root)
        self._snapshot = 0
        self.put("bm_units", "all", UNITS, {})

    def put(self, dataset: str, key: str, records: list[Any], params: dict[str, Any]) -> str:
        self._snapshot += 1
        wrapped = {"metadata": {}, "data": records} if dataset == "remit_history" else records
        body = json.dumps(wrapped).encode()
        fetched = FETCHED + timedelta(seconds=self._snapshot)
        entry = self.store.put(dataset, key, "https://example.test", params, body, fetched)
        return entry.path.relative_to(self.root).as_posix()

    def notices(self, day: date, records: list[Any]) -> str:
        return self.put("remit_day", str(day), records, {})

    def history(self, records: list[Any]) -> str:
        return self.put("remit_history", "batch", records, {"messageId": []})

    def history_list(self, first: date, last: date, records: list[Any]) -> str:
        """The id list behind the history: notices about events from `first` to `last`."""
        return self.put("remit_by_event", f"{first}_{last}", records, {})

    def output(self, day: date, records: list[Any], batch: str = "a") -> str:
        params = {"settlementDateFrom": str(day), "bmUnit": sorted({r["bmUnit"] for r in records})}
        return self.put("b1610_day", f"{day}_{batch}", records, params)

    def notices_by_day(self, records: list[dict[str, Any]], first: date, last: date) -> None:
        """One file per publish day, empty days included, like the real download."""
        by_day: dict[date, list[Any]] = defaultdict(list)
        for record in records:
            by_day[date.fromisoformat(record["publishTime"][:10])].append(record)
        day = first
        while day <= last:
            self.notices(day, by_day[day])
            day += timedelta(days=1)

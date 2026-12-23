"""Reference implementation of RULES.md in plain Python (standard library only).

Written from RULES.md alone, without sight of the Spark code. It favours the direct reading of
each rule over speed. Numbers in comments ("section 4") refer to RULES.md.
"""

from __future__ import annotations

import gzip
import json
import math
import re
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from fractions import Fraction
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

LONDON = ZoneInfo("Europe/London")
HALF_HOUR = timedelta(minutes=30)
UNAVAILABILITY = "UnavailabilitiesOfElectricityFacilities"
PRODUCTION = "Production unavailability"
EVENT_STATUSES = ("Active", "Inactive", "Dismissed")
TRIMMED_FIELDS = ("mrid", "assetId", "affectedUnit")
NEVER = datetime.min.replace(tzinfo=UTC)  # sorts before every real instant
EQUAL_MW = Fraction(1, 1_000_000)  # section 8: a smaller difference counts as equal
RUN_RANK = {"II": 1, "SF": 2, "R1": 3, "R2": 4, "R3": 5, "RF": 6, "DF": 7}

Address = tuple[str, int]  # (source_file, source_row)
Step = tuple[datetime, datetime, float]  # [from, to) and MW

# Section 2: the fields that make up "identical content", by the way they are parsed.
REMIT_TIME_FIELDS = ("publishTime", "createdTime", "eventStartTime", "eventEndTime")
REMIT_NUMBER_FIELDS = ("normalCapacity", "availableCapacity", "unavailableCapacity")
REMIT_TEXT_FIELDS = (
    "mrid", "messageType", "messageHeading", "eventType", "unavailabilityType", "participantId",
    "registrationCode", "assetId", "assetType", "affectedUnit", "affectedUnitEIC", "affectedArea",
    "biddingZone", "fuelType", "eventStatus", "durationUncertainty", "cause", "relatedInformation",
)  # fmt: skip


# ---------------------------------------------------------------- parsing single values

_INSTANT = re.compile(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2})(?::(\d{2})(?:\.(\d+))?)?Z", re.ASCII)
_LOCAL_LOOKING = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2}(\.\d+)?)?", re.ASCII)
_DATE = re.compile(r"\d{4}-\d{2}-\d{2}", re.ASCII)
_DIGITS = re.compile(r"\d+", re.ASCII)


def parse_instant(value: Any) -> datetime | None:
    """An ISO-8601 instant that ends in Z, or None if it is not one."""
    match = _INSTANT.fullmatch(value) if isinstance(value, str) else None
    if match is None:
        return None
    minute, second, fraction = match.groups()
    micros = (fraction or "").ljust(6, "0")[:6]
    try:
        return datetime.fromisoformat(f"{minute}:{second or '00'}.{micros}+00:00")
    except ValueError:  # e.g. month 13
        return None


def parse_date(value: Any) -> date | None:
    """A calendar date written YYYY-MM-DD, or None."""
    if not isinstance(value, str) or _DATE.fullmatch(value) is None:
        return None
    try:
        return date.fromisoformat(value)
    except ValueError:
        return None


def parse_number(value: Any) -> float | None:
    """A finite JSON number, or None. Strings and booleans are not numbers."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        number = float(value)
    except OverflowError:
        return None
    return number if math.isfinite(number) else None


def parse_whole_number(value: Any) -> int | None:
    """A JSON number without a fractional part, or None."""
    number = parse_number(value)
    if number is None or not number.is_integer():
        return None
    return int(value)


def parse_revision(value: Any) -> int | None:
    """Section 3: a whole number of at least 1; a string of digits is fine too."""
    if isinstance(value, str) and _DIGITS.fullmatch(value):
        revision: int | None = int(value)
    else:
        revision = parse_whole_number(value)
    return revision if revision is not None and revision >= 1 else None


def is_blank(value: Any) -> bool:
    return value is None or (isinstance(value, str) and value.strip() == "")


def comparable(raw: Any, parsed: Any = None) -> Any:
    """A hashable value for the content comparison: the parsed value, else the raw one."""
    if parsed is not None:
        return parsed
    if raw is None or isinstance(raw, str):
        return raw
    return ("json", json.dumps(raw, sort_keys=True))


# ---------------------------------------------------------------- settlement calendar (section 7)


def local_midnight(d: date) -> datetime:
    """Midnight at the start of a London calendar day, as a UTC instant."""
    return datetime(d.year, d.month, d.day, tzinfo=LONDON).astimezone(UTC)


def periods_in_day(d: date) -> int:
    """46, 48 or 50."""
    return (local_midnight(d + timedelta(days=1)) - local_midnight(d)) // HALF_HOUR


def period_start(d: date, period: int) -> datetime:
    """The UTC instant at which a settlement period starts."""
    return local_midnight(d) + (period - 1) * HALF_HOUR


# ---------------------------------------------------------------- reading raw files (section 1)


@dataclass
class RawFile:
    source_file: str
    meta: dict[str, Any]
    records: list[Any]


def read_files(
    raw_root: Path, dataset: str, wanted: Callable[[dict[str, Any]], bool] = lambda meta: True
) -> list[RawFile]:
    """Every response of one dataset with a sidecar, in name order; `wanted` sees the sidecar."""
    files = []
    for sidecar in sorted((raw_root / dataset).glob("*/*.meta.json")):
        body = sidecar.with_name(sidecar.name.removesuffix(".meta.json") + ".json.gz")
        if not body.exists():
            continue
        meta = json.loads(sidecar.read_text(encoding="utf-8"))
        if not wanted(meta):
            continue
        content = json.loads(gzip.decompress(body.read_bytes()).decode("utf-8"))
        records = content["data"] if dataset == "remit_history" else content
        files.append(RawFile(body.relative_to(raw_root).as_posix(), meta, records))
    return files


# ---------------------------------------------------------------- REMIT records (sections 2, 3)


def parse_profile(raw: Any) -> list[Step] | None:
    """The segments of an outage profile; None if any of them is bad. No profile gives []."""
    if raw is None:
        return []
    if not isinstance(raw, list):
        return None
    segments = []
    for item in raw:
        if not isinstance(item, dict):
            return None
        start = parse_instant(item.get("startTime"))
        end = parse_instant(item.get("endTime"))
        capacity = parse_number(item.get("capacity"))
        if start is None or end is None or capacity is None or end < start:
            return None
        segments.append((start, end, capacity))
    return segments


def without_outer_spaces(record: Any) -> Any:
    """Section 2: spaces around these ids are removed before anything else is done."""
    if not isinstance(record, dict):
        return record
    trimmed = dict(record)
    for field in TRIMMED_FIELDS:
        if isinstance(trimmed.get(field), str):
            trimmed[field] = trimmed[field].strip(" ")
    return trimmed


def unit_name(record: dict[str, Any]) -> str:
    """Section 0: the half of the notice key that is not the mrid."""
    for field in ("assetId", "affectedUnit"):
        if not is_blank(record.get(field)):
            return str(record[field])
    return ""


def check_remit(record: Any, request_day: date | None) -> list[str]:
    """Every quarantine reason of section 3 that applies. request_day only for remit_day."""
    if not isinstance(record, dict):
        return ["not_an_object"]
    reasons = []
    if is_blank(record.get("mrid")):
        reasons.append("missing_mrid")
    if parse_revision(record.get("revisionNumber")) is None:
        reasons.append("bad_revision_number")
    published = parse_instant(record.get("publishTime"))
    if published is None:
        reasons.append("bad_publish_time")
    elif request_day is not None:
        first = datetime(request_day.year, request_day.month, request_day.day, tzinfo=UTC)
        if not first <= published <= first + timedelta(days=1):
            reasons.append("publish_time_outside_request")
    if record.get("eventStatus") not in EVENT_STATUSES:
        reasons.append("unknown_event_status")

    if record.get("messageType") == UNAVAILABILITY:
        start = parse_instant(record.get("eventStartTime"))
        end = parse_instant(record.get("eventEndTime"))
        if start is None or end is None:
            reasons.append("bad_event_time")
        elif end < start:
            reasons.append("event_end_before_start")
        if parse_number(record.get("availableCapacity")) is None:
            reasons.append("bad_capacity")
        if parse_profile(record.get("outageProfile")) is None:
            reasons.append("bad_outage_profile")
    return reasons


def remit_content(record: dict[str, Any]) -> tuple[Any, ...]:
    """The parsed fields that decide whether two REMIT records are identical."""
    values = [parse_revision(record.get("revisionNumber"))]
    values += [comparable(record.get(f), parse_instant(record.get(f))) for f in REMIT_TIME_FIELDS]
    values += [comparable(record.get(f), parse_number(record.get(f))) for f in REMIT_NUMBER_FIELDS]
    values += [comparable(record.get(f)) for f in REMIT_TEXT_FIELDS]
    raw_profile = record.get("outageProfile")
    profile = parse_profile(raw_profile) if raw_profile is not None else None
    values.append(comparable(raw_profile, None if profile is None else tuple(profile)))
    return tuple(values)


# ---------------------------------------------------------------- metered output (section 7)


@dataclass(frozen=True)
class Output:
    """One good B1610 record. Two of them are identical when all fields but the address agree."""

    bm_unit: str
    settlement_date: date
    period: int
    run: str
    publish_time: datetime | None
    quantity: float


def check_output(record: Any, requested: date | None) -> tuple[list[str], Output | None]:
    """The reasons of section 7 that one record shows by itself, and the parsed record if good."""
    if not isinstance(record, dict):
        return ["not_an_object"], None
    reasons = []
    unit = record.get("bmUnit")
    if is_blank(unit):
        reasons.append("missing_bm_unit")
    day = parse_date(record.get("settlementDate"))
    if day is None:
        reasons.append("bad_settlement_date")
    elif day != requested:
        reasons.append("settlement_date_outside_request")
    period = parse_whole_number(record.get("settlementPeriod"))
    if period is None:
        reasons.append("bad_settlement_period")
    if day is not None and period is not None and day != date.max:  # date.max has no next day
        if not 1 <= period <= periods_in_day(day):
            reasons.append("period_out_of_range")
        elif parse_half_hour_end(record.get("halfHourEndTime")) != period_start(day, period + 1):
            reasons.append("half_hour_end_mismatch")
    run = record.get("settlementRunType")
    if not isinstance(run, str) or run not in RUN_RANK:
        reasons.append("unknown_run_type")
    raw_publish = record.get("publishTime")
    publish_time = parse_instant(raw_publish)
    if raw_publish is not None and publish_time is None:
        reasons.append("bad_publish_time")
    quantity = parse_number(record.get("quantity"))
    if quantity is None:
        reasons.append("bad_quantity")
    if reasons:
        return reasons, None
    return [], Output(str(unit), day, period, run, publish_time, quantity)


def parse_half_hour_end(value: Any) -> datetime | None:
    """A time without a zone marker, read as UTC."""
    if isinstance(value, str) and _LOCAL_LOOKING.fullmatch(value):
        return parse_instant(value + "Z")
    return None


# ---------------------------------------------------------------- units and claims (section 5)


class UnitList:
    """The BM unit reference list, for the four lookups of section 5."""

    def __init__(self, rows: list[Any]) -> None:
        self.elexon: set[str] = set()
        self.by_grid: dict[str, set[str]] = defaultdict(set)
        for row in rows:
            elexon = row.get("elexonBmUnit")
            if is_blank(elexon):
                continue
            self.elexon.add(elexon)
            if not is_blank(row.get("nationalGridBmUnit")):
                self.by_grid[row["nationalGridBmUnit"]].add(elexon)

    def map(self, asset_id: Any, affected_unit: Any) -> tuple[str | None, str]:
        """(elexonBmUnit or None, how it was found)."""
        asset = asset_id if isinstance(asset_id, str) else ""
        affected = affected_unit if isinstance(affected_unit, str) else ""
        if asset in self.elexon:
            return asset, "asset_id"
        if affected in self.by_grid:
            return self._only(self.by_grid[affected], "affected_unit_grid")
        if affected in self.elexon:
            return affected, "affected_unit_elexon"
        if asset in self.by_grid:
            return self._only(self.by_grid[asset], "asset_id_grid")
        return None, "unmapped"

    @staticmethod
    def _only(found: set[str], how: str) -> tuple[str | None, str]:
        return (next(iter(found)), how) if len(found) == 1 else (None, "ambiguous")


def claim_use(record: dict[str, Any], bm_unit: str | None) -> str:
    """The first label of section 5 that matches."""
    if record.get("messageType") != UNAVAILABILITY:
        return "not_unavailability"
    if record.get("eventType") != PRODUCTION:
        return "not_production"
    if bm_unit is None:
        return "no_unit"
    if record["eventStatus"] == "Dismissed":
        return "dismissed"
    profile = parse_profile(record.get("outageProfile"))
    segment_mw = [mw for start, end, mw in profile if start < end]
    if min([parse_number(record["availableCapacity"]), *segment_mw]) < 0:
        return "negative_available"
    if parse_instant(record["eventStartTime"]) == parse_instant(record["eventEndTime"]):
        return "zero_length_event"
    return "declares"


def merge_equal(steps: list[tuple]) -> list[tuple]:
    """Join neighbours that touch and carry the same values. A step is (from, to, *values)."""
    merged: list[tuple] = []
    for step in steps:
        if merged and merged[-1][1] == step[0] and merged[-1][2:] == step[2:]:
            merged[-1] = (merged[-1][0], *step[1:])
        else:
            merged.append(step)
    return merged


def mw_steps(record: dict[str, Any]) -> list[Step]:
    """Available MW over the whole event of one declaring publication (section 5, MW)."""
    event_start = parse_instant(record["eventStartTime"])
    event_end = parse_instant(record["eventEndTime"])
    default = parse_number(record["availableCapacity"])
    # Cut to the event window. What is then empty (also a segment with start = end) is dropped.
    cut = []
    for start, end, capacity in parse_profile(record.get("outageProfile")):
        start, end = max(start, event_start), min(end, event_end)
        if start < end:
            cut.append((start, end, capacity))
    points = {event_start, event_end}
    for start, end, _ in cut:
        points |= {start, end}
    ordered = sorted(points)
    steps = []
    for left, right in zip(ordered, ordered[1:], strict=False):
        covering = [capacity for start, end, capacity in cut if start <= left and right <= end]
        steps.append((left, right, min(covering) if covering else default))
    return merge_equal(steps)


@dataclass
class Claim:
    """What one declaring publication says about its unit, and when it was in force."""

    mrid: str
    known_from: datetime
    known_to: datetime | None
    steps: list[Step]
    normal_capacity: float | None

    def in_force(self, known: datetime) -> bool:
        return self.known_from <= known and (self.known_to is None or known < self.known_to)


# ---------------------------------------------------------------- the ledger


class Ledger:
    """All tables of the project, held in memory and answered with plain loops."""

    def __init__(self, units: UnitList, remit: list[RawFile], output: list[RawFile]) -> None:
        self.dispositions: dict[Address, tuple[str, tuple[str, ...]]] = {}
        self.publications: list[dict[str, Any]] = []
        self._units = units
        self._record_counts = {f.source_file: f.meta["record_count"] for f in remit + output}
        self._records: dict[Address, dict[str, Any]] = {}  # accepted REMIT records
        self._steps: dict[Address, list[Step]] = {}  # only for `declares`
        self._claims: dict[str, list[Claim]] = defaultdict(list)  # by bm unit
        self._outputs: dict[tuple[str, date, int], list[tuple[Output, Address]]] = defaultdict(list)
        self._load_remit(remit)
        self._build_publications()
        self._load_output(output)

    # ---- accounting (section 2)

    def _load_remit(self, files: list[RawFile]) -> None:
        good: list[tuple[Address, dict[str, Any]]] = []
        for file in files:
            is_day_file = file.source_file.startswith("remit_day/")
            request_day = date.fromisoformat(file.meta["request_key"]) if is_day_file else None
            for row, raw_record in enumerate(file.records):
                record = without_outer_spaces(raw_record)
                address = (file.source_file, row)
                reasons = check_remit(record, request_day)
                if reasons:
                    self.dispositions[address] = ("quarantined", tuple(sorted(reasons)))
                else:
                    good.append((address, record))
        seen = set()
        for address, record in sorted(good, key=lambda item: item[0]):
            content = remit_content(record)
            if content in seen:
                self.dispositions[address] = ("duplicate", ())
            else:
                seen.add(content)
                self.dispositions[address] = ("accepted", ())
                self._records[address] = record

    def _load_output(self, files: list[RawFile]) -> None:
        good: list[tuple[Address, Output]] = []
        quantities: dict[tuple, set[float]] = defaultdict(set)
        for file in files:
            requested = requested_settlement_date(file)
            for row, record in enumerate(file.records):
                address = (file.source_file, row)
                reasons, output = check_output(record, requested)
                if output is None:
                    self.dispositions[address] = ("quarantined", tuple(sorted(reasons)))
                else:
                    good.append((address, output))
                    quantities[output_key(output)].add(output.quantity)
        seen = set()
        for address, output in sorted(good, key=lambda item: item[0]):
            if len(quantities[output_key(output)]) > 1:
                self.dispositions[address] = ("quarantined", ("conflicting_quantity",))
            elif output in seen:
                self.dispositions[address] = ("duplicate", ())
            else:
                seen.add(output)
                self.dispositions[address] = ("accepted", ())
                key = (output.bm_unit, output.settlement_date, output.period)
                self._outputs[key].append((output, address))

    def audit(self) -> dict[str, dict[str, int]]:
        """Per file: the sidecar's record_count and how many records got each disposition."""
        result = {
            name: {"record_count": count, "accepted": 0, "quarantined": 0, "duplicate": 0}
            for name, count in self._record_counts.items()
        }
        for (source_file, _), (disposition, _) in self.dispositions.items():
            result[source_file][disposition] += 1
        return result

    # ---- publications and claims (sections 4, 5)

    def _build_publications(self) -> None:
        by_notice: dict[tuple[str, str], list[tuple]] = defaultdict(list)
        for address, record in self._records.items():
            published = parse_instant(record["publishTime"])
            revision = parse_revision(record["revisionNumber"])
            created = parse_instant(record.get("createdTime")) or NEVER
            notice = (str(record["mrid"]), unit_name(record))
            by_notice[notice].append((published, revision, created, address))
        for notice in sorted(by_notice):
            ordered = sorted(by_notice[notice])
            for i, (published, revision, _, address) in enumerate(ordered):
                known_to = ordered[i + 1][0] if i + 1 < len(ordered) else None
                late = any(earlier[1] > revision for earlier in ordered[:i])
                self._add_publication(notice, revision, published, i + 1, known_to, late, address)

    def _add_publication(
        self,
        notice: tuple[str, str],
        revision: int,
        published: datetime,
        seq: int,
        known_to: datetime | None,
        out_of_order: bool,
        address: Address,
    ) -> None:
        record = self._records[address]
        bm_unit, mapping = self._units.map(record.get("assetId"), record.get("affectedUnit"))
        use = claim_use(record, bm_unit)
        self.publications.append(
            {
                "mrid": notice[0],
                "unit_name": notice[1],
                "revision_number": revision,
                "publish_time": published,
                "publication_seq": seq,
                "known_from": published,
                "known_to": known_to,
                "event_status": record["eventStatus"],
                "bm_unit": bm_unit,
                "unit_mapping": mapping,
                "claim_use": use,
                "revision_out_of_order": out_of_order,
                "source_file": address[0],
                "source_row": address[1],
            }
        )
        if use == "declares":
            self._steps[address] = mw_steps(record)
            normal = parse_number(record.get("normalCapacity"))
            claim = Claim(notice[0], published, known_to, self._steps[address], normal)
            self._claims[bm_unit].append(claim)

    def segments(self, source_file: str, source_row: int) -> list[Step]:
        """The MW steps of one `declares` publication. KeyError for any other record."""
        return list(self._steps[(source_file, source_row)])

    # ---- as of T (section 6)

    def _contributions(
        self, bm_unit: str, known: datetime, start: datetime, end: datetime
    ) -> list[tuple[datetime, datetime, float, tuple[Claim, ...]]]:
        """[start, end) cut wherever a claim changes: lowest MW and every contributing claim."""
        parts = []  # (from, to, MW, claim), cut to the asked interval
        for claim in self._claims.get(bm_unit, []):
            if not claim.in_force(known):
                continue
            if claim.steps[-1][1] <= start or end <= claim.steps[0][0]:
                continue
            for step_start, step_end, mw in claim.steps:
                left, right = max(step_start, start), min(step_end, end)
                if left < right:
                    parts.append((left, right, mw, claim))
        points = sorted({p for left, right, _, _ in parts for p in (left, right)})
        result = []
        for left, right in zip(points, points[1:], strict=False):
            covering = [(mw, claim) for a, b, mw, claim in parts if a <= left and right <= b]
            if covering:
                lowest = min(mw for mw, _ in covering)
                result.append((left, right, lowest, tuple(claim for _, claim in covering)))
        return result

    def as_of(
        self, bm_unit: str, known: datetime, start: datetime, end: datetime
    ) -> list[tuple[datetime, datetime, float, tuple[str, ...]]]:
        """Declared MW over [start, end) as the market could know it at `known`."""
        return merge_equal(
            [
                (left, right, mw, tuple(sorted({claim.mrid for claim in claims})))
                for left, right, mw, claims in self._contributions(bm_unit, known, start, end)
            ]
        )

    def newest_message(self, known: datetime) -> datetime | None:
        """The latest publishTime at or before `known`, over every accepted publication."""
        times = [p["publish_time"] for p in self.publications if p["publish_time"] <= known]
        return max(times, default=None)

    # ---- hindsight (section 6)

    def gaps(self) -> set[tuple[str, int, str, datetime | None, datetime]]:
        """(mrid, missing revision, kind, uncertain_from, uncertain_to). Per mrid, for all units."""
        times: dict[str, dict[int, list[datetime]]] = defaultdict(lambda: defaultdict(list))
        for p in self.publications:
            times[p["mrid"]][p["revision_number"]].append(p["publish_time"])
        result = set()
        for mrid, by_revision in times.items():
            below: int | None = None  # the highest seen revision under the one at hand
            for above in sorted(by_revision):
                kind = "leading" if below is None else "internal"
                uncertain_from = None if below is None else min(by_revision[below])
                uncertain_to = max(by_revision[above])
                for missing in range((below or 0) + 1, above):
                    result.add((mrid, missing, kind, uncertain_from, uncertain_to))
                below = above
        return result

    # ---- metered output (section 7)

    def best_output(
        self, bm_unit: str, settlement_date: date, period: int
    ) -> tuple[float, str, datetime | None] | None:
        """(MWh, run type, publish time) of the best value held now."""
        return best_of(self._outputs.get((bm_unit, settlement_date, period), []))

    def output_as_of(
        self, bm_unit: str, settlement_date: date, period: int, known: datetime
    ) -> tuple[float, str, datetime] | None:
        """The best value among rows whose publish time is known and not after `known`."""
        rows = self._outputs.get((bm_unit, settlement_date, period), [])
        return best_of(
            [r for r in rows if r[0].publish_time is not None and r[0].publish_time <= known]
        )

    # ---- notice against output (section 8)

    def compare(
        self, bm_unit: str, settlement_date: date, period: int, latest: datetime
    ) -> dict[str, Any] | None:
        """One row of section 8, or None if no view has a declaration."""
        start = period_start(settlement_date, period)
        day_ahead = self._view(bm_unit, start - timedelta(hours=24), start)
        at_start = self._view(bm_unit, start, start)
        last = self._view(bm_unit, latest, start)
        if day_ahead.seconds == at_start.seconds == last.seconds == 0:
            return None
        best = self.best_output(bm_unit, settlement_date, period)
        actual = None if best is None else exact(best[0]) * 2

        tolerance = None
        if at_start.mw is not None:
            tolerance = max([Fraction(1)] + [exact(n) / 100 for n in at_start.normal_capacities])

        if actual is None:
            comparison = "no_output"
        elif at_start.mw is None:
            comparison = "not_declared_at_start"
        elif at_start.seconds < 1800:
            comparison = "partly_covered"
        elif actual - (at_start.mw + tolerance) >= EQUAL_MW:
            comparison = "above_declared"
        else:
            comparison = "within_declared"
        return {
            "day_ahead_mw": as_float(day_ahead.mw),
            "day_ahead_seconds": as_seconds(day_ahead.seconds),
            "at_start_mw": as_float(at_start.mw),
            "at_start_seconds": as_seconds(at_start.seconds),
            "latest_mw": as_float(last.mw),
            "latest_seconds": as_seconds(last.seconds),
            "actual_mw": as_float(actual),
            "tolerance_mw": as_float(tolerance),
            "comparison": comparison,
        }

    def _view(self, bm_unit: str, known: datetime, start: datetime) -> View:
        """Time-weighted mean declared MW over the covered part of one half-hour."""
        seconds = Fraction(0)
        mw_seconds = Fraction(0)
        normals: list[float] = []
        for left, right, mw, claims in self._contributions(
            bm_unit, known, start, start + HALF_HOUR
        ):
            length = Fraction((right - left) // timedelta(microseconds=1), 1_000_000)
            seconds += length
            mw_seconds += exact(mw) * length
            normals += [c.normal_capacity for c in claims if c.normal_capacity is not None]
        return View(mw_seconds / seconds if seconds else None, seconds, normals)


@dataclass
class View:
    """Declared MW of one half-hour as of one known time."""

    mw: Fraction | None
    seconds: Fraction
    normal_capacities: list[float]


def exact(number: float) -> Fraction:
    """The decimal number as written in the source, so that "above" has no rounding noise."""
    return Fraction(repr(number))


def as_float(number: Fraction | None) -> float | None:
    return None if number is None else float(number)


def as_seconds(number: Fraction) -> int | float:
    return int(number) if number.denominator == 1 else float(number)


def output_key(output: Output) -> tuple:
    """Rows that agree on this must agree on the quantity (`conflicting_quantity`)."""
    return (
        output.bm_unit,
        output.settlement_date,
        output.period,
        output.run,
        output.publish_time,
    )


def best_of(rows: list[tuple[Output, Address]]) -> tuple[float, str, Any] | None:
    """Section 7, best value: highest run, then latest publish time (null first), then address."""
    if not rows:
        return None

    def rank(row: tuple[Output, Address]) -> tuple:
        output, address = row
        published = output.publish_time
        return (RUN_RANK[output.run], published or NEVER, address)

    best = max(rows, key=rank)[0]
    return best.quantity, best.run, best.publish_time


def requested_settlement_date(file: RawFile) -> date | None:
    return parse_date(file.meta["params"].get("settlementDateFrom"))


def load(
    raw_root: str | Path,
    remit_days: set[str] | None = None,
    output_days: set[str] | None = None,
    include_history: bool = True,
) -> Ledger:
    """Read the raw files and build the ledger. The day sets restrict the files that are used."""
    root = Path(raw_root)

    def remit_wanted(meta: dict[str, Any]) -> bool:
        return remit_days is None or meta["request_key"] in remit_days

    def output_wanted(meta: dict[str, Any]) -> bool:
        return output_days is None or meta["params"].get("settlementDateFrom") in output_days

    remit = read_files(root, "remit_day", remit_wanted)
    if include_history:
        remit += read_files(root, "remit_history")
    output = read_files(root, "b1610_day", output_wanted)
    unit_files = read_files(root, "bm_units")
    # RULES.md speaks of one list, "today's": if there are several, the one fetched last.
    newest = max(unit_files, key=lambda f: f.meta["fetched_at"]) if unit_files else None
    return Ledger(UnitList(newest.records if newest else []), remit, output)

"""Must be true 6: the plain-Python version, written from RULES.md alone, gives the same results.

`oracle/` was written without sight of `src/`. This file is the only place where they meet.
"""

import os
import random
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest
from oracle import ledger as oracle

from outage_ledger.asof import AsOf
from outage_ledger.config import Settings
from outage_ledger.pipeline import HISTORY, Ledger, open_ledger
from raw_files import at
from views import aware, declared, naive, rows

pytestmark = pytest.mark.spark

COMPARED = [
    "day_ahead_mw",
    "day_ahead_seconds",
    "at_start_mw",
    "at_start_seconds",
    "latest_mw",
    "latest_seconds",
    "actual_mw",
    "tolerance_mw",
    "comparison",
]


def spark_dispositions(spark_ledger: Ledger) -> dict:
    t = spark_ledger.tables
    address = ("source_file", "source_row")
    found = {}
    for table in ("notice_publication", "metered_output"):
        found |= {key: ("accepted", ()) for key in rows(t.read(table), *address)}
    found |= {key: ("duplicate", ()) for key in rows(t.read("duplicate_record"), *address)}
    for file, row, reasons in rows(t.read("quarantine"), *address, "reasons"):
        found[(file, row)] = ("quarantined", tuple(sorted(reasons)))
    return found


def check_records(spark_ledger: Ledger, other: oracle.Ledger) -> None:
    ours, theirs = spark_dispositions(spark_ledger), other.dispositions
    different = [k for k in ours.keys() | theirs.keys() if ours.get(k) != theirs.get(k)]
    assert different == []

    fields = [
        "source_file",
        "source_row",
        "mrid",
        "unit_name",
        "revision_number",
        "publication_seq",
        "known_from",
        "known_to",
        "event_status",
        "bm_unit",
        "unit_mapping",
        "claim_use",
        "revision_out_of_order",
    ]
    ours = rows(spark_ledger.tables.read("notice_publication"), *fields)
    assert ours == sorted((tuple(p[f] for f in fields) for p in other.publications), key=repr)

    gaps = set()
    for mrid, first, last, kind, begin, end in rows(
        spark_ledger.tables.read("revision_gap"),
        *("mrid", "first_missing", "last_missing", "kind", "uncertain_from", "uncertain_to"),
    ):
        gaps |= {(mrid, n, kind, begin, end) for n in range(first, last + 1)}
    assert gaps == other.gaps()


def check_as_of(
    spark_ledger: Ledger, other: oracle.Ledger, moments: list[datetime], days: int
) -> int:
    """Every unit at every moment, over an event range around it. Returns intervals compared."""
    units = {p["bm_unit"] for p in other.publications if p["bm_unit"]}
    compared = 0
    for known in moments:
        start, end = known - timedelta(days=days), known + timedelta(days=days)
        theirs = {u: other.as_of(u, known, start, end) for u in units}
        theirs = {u: steps for u, steps in theirs.items() if steps}
        assert declared(spark_ledger, known, start, end) == theirs, known
        query = AsOf(spark_ledger.tables, naive(known), naive(start), naive(end))
        assert aware(query.newest_message()) == other.newest_message(known)
        compared += sum(map(len, theirs.values()))
    return compared


def check_comparison(
    spark_ledger: Ledger, other: oracle.Ledger, units: set[str], days: list[date], latest: datetime
) -> int:
    frame = spark_ledger.tables.read("outage_vs_output")
    frame = frame.where(frame.bm_unit.isin(sorted(units)))
    columns = ("bm_unit", "settlement_date", "settlement_period", *COMPARED)
    ours = {row[:3]: dict(zip(COMPARED, row[3:], strict=True)) for row in rows(frame, *columns)}
    ours = {key: value for key, value in ours.items() if key[1] in days}
    theirs = {}
    for unit in units:
        for day in days:
            for period in range(1, oracle.periods_in_day(day) + 1):
                result = other.compare(unit, day, period, latest)
                if result is not None:
                    theirs[(unit, day, period)] = {name: result[name] for name in COMPARED}
    assert ours.keys() == theirs.keys()
    for key, mine in ours.items():
        for name, value in mine.items():
            expected = theirs[key][name]
            if isinstance(value, float) and expected is not None:
                assert value == pytest.approx(float(expected), abs=1e-6), (key, name)
            elif name.endswith("_seconds"):
                assert (value or 0) == (expected or 0), (key, name)
            else:
                assert value == expected, (key, name)
    return len(ours)


@pytest.mark.parametrize("world", ["handmade", "random_world"])
def test_small_worlds(world, request):
    spark_ledger = request.getfixturevalue(world)
    other = oracle.load(spark_ledger.settings.raw)
    check_records(spark_ledger, other)
    moments = [at(t) for t in ("10-23 11:30", "10-24 12:10", "10-25 23:59", "10-28 00:00")]
    assert check_as_of(spark_ledger, other, moments, days=6) > 20
    days = [date(2026, 10, d) for d in range(23, 28)]
    units = {"T_ALPHA-1", "T_ALPHA-2", "T_BRAVO-1"}
    assert check_comparison(spark_ledger, other, units, days, at("10-28 00:00")) > 100
    for unit in sorted(units):
        day, known = date(2026, 10, 23), at("10-26 12:00")
        start = oracle.period_start(day, 1)
        query = AsOf(spark_ledger.tables, *map(naive, (known, start, start + timedelta(days=1))))
        ours = [r["average_mw"] for r in query.output(unit).orderBy("start_utc").collect()]
        theirs = [other.output_as_of(unit, day, p, known) for p in range(1, 49)]
        assert ours == [None if v is None else pytest.approx(v[0] * 2) for v in theirs]


@pytest.mark.realdata
def test_real_october(tmp_path_factory):
    """All October 2026 notices and three days of output, including the 50-period day."""
    raw = Path(os.environ.get("LEDGER_RAW", "data/raw"))
    if not (raw / "remit_day" / "2026-10-31").exists():
        pytest.skip("October 2026 is not in data/raw")
    first, last = date(2026, 10, 1), date(2026, 10, 31)
    october = {str(first + timedelta(days=n)) for n in range(31)}
    output_days = [date(2026, 10, 18), date(2026, 10, 19), date(2026, 10, 25)]
    settings = Settings(raw, tmp_path_factory.mktemp("october"), first, last, last)
    spark_ledger = open_ledger(settings)
    spark_ledger.load_reference()
    spark_ledger.load_notices(october | {HISTORY})
    spark_ledger.load_output({str(d) for d in output_days})
    other = oracle.load(raw, october, {str(d) for d in output_days})

    check_records(spark_ledger, other)
    rng = random.Random(20261031)
    begin = datetime(2026, 10, 1, tzinfo=UTC)
    moments = [begin + timedelta(seconds=rng.randrange(31 * 86400)) for _ in range(5)]
    assert check_as_of(spark_ledger, other, moments, days=20) > 1000
    names = sorted({p["bm_unit"] for p in other.publications if p["claim_use"] == "declares"})
    units = set(rng.sample(names, 60)) | {"T_ROCK-1"}
    compared = check_comparison(
        spark_ledger, other, units, output_days, datetime(2026, 11, 1, tzinfo=UTC)
    )
    assert compared > 1000

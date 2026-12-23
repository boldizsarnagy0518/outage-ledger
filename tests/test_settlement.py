"""Must be true 4: days with 46 and 50 periods, and UTC everywhere."""

from datetime import date, timedelta

import pytest
from pyspark.sql import functions as F

from outage_ledger import settlement
from outage_ledger.session import get_spark
from raw_files import metered, period_bounds, periods
from scenario import ALPHA
from views import aware

pytestmark = pytest.mark.spark

SHORT, LONG = date(2026, 3, 29), date(2026, 10, 25)


def test_every_period_of_three_years_matches_python():
    """Spark's time zone rules against Python's zoneinfo, for all 52,608 half-hours."""
    days = (
        get_spark()
        .range(0, 1096)
        .select(F.date_add(F.lit(date(2025, 1, 1)), F.col("id").cast("int")).alias("day"))
    )
    rows = (
        days.withColumn("n", settlement.periods_in_day(F.col("day")))
        .withColumn("p", F.explode(F.sequence(F.lit(1), "n")))
        .withColumn("start", settlement.period_start(F.col("day"), F.col("p")))
        .withColumn("day_back", settlement.date_of(F.col("start")))
        .withColumn("p_back", settlement.period_of(F.col("start")))
        .collect()
    )
    assert len(rows) == 1096 * 48
    counts = {r["day"]: r["n"] for r in rows}
    assert counts[SHORT] == 46 and counts[LONG] == 50
    assert sorted(set(counts.values())) == [46, 48, 50]
    for r in rows:
        assert aware(r["start"]) == period_bounds(r["day"], r["p"])[0]
        assert (r["day_back"], r["p_back"]) == (r["day"], r["p"])
    assert all(counts[d] == periods(d) for d in counts)


def test_clock_change_days_through_the_pipeline(new_ledger):
    folder, ledger = new_ledger(SHORT, LONG)
    ordinary = LONG + timedelta(days=1)
    for day in (SHORT, LONG, ordinary):
        good = [metered(ALPHA, day, p, 10.0) for p in range(1, periods(day) + 1)]
        folder.output(day, [*good, metered(ALPHA, day, periods(day) + 1, 10.0)])
    ledger.load_output()
    accepted = ledger.tables.read("metered_output").orderBy("start_utc").collect()
    per_day = {day: [r for r in accepted if r["settlement_date"] == day] for day in (SHORT, LONG)}
    assert [len(per_day[SHORT]), len(per_day[LONG])] == [46, 50]
    for rows in per_day.values():
        steps = {b["start_utc"] - a["start_utc"] for a, b in zip(rows, rows[1:], strict=False)}
        assert steps == {timedelta(minutes=30)}, "no hole and no overlap at the clock change"
    assert str(per_day[SHORT][0]["start_utc"]) == "2026-03-29 00:00:00"
    assert str(per_day[SHORT][-1]["end_utc"]) == "2026-03-29 23:00:00"
    assert str(per_day[LONG][0]["start_utc"]) == "2026-10-24 23:00:00"
    assert str(per_day[LONG][-1]["end_utc"]) == "2026-10-26 00:00:00"
    # Period 47 of a short day, 51 of a long one and 49 of an ordinary one do not exist.
    bad = ledger.tables.read("quarantine").select("reasons").collect()
    assert [r["reasons"] for r in bad] == [["period_out_of_range"]] * 3

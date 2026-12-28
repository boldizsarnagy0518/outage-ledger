"""Ask the ledger. `AsOf` never looks past the known time; `Hindsight` does, and says so.

Keeping them apart is the point of this module. A label such as "a later revision is missing"
is useful, but nobody could have known it at T, so it must not appear in an as-of answer.
"""

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from .bronze import HISTORY_LIST
from .config import HALF_HOUR_SECONDS
from .output import run_rank
from .settlement import date_of, period_of
from .tables import Tables


class OutsideLoadedPeriod(ValueError):
    """The ledger cannot answer for this known time without guessing."""


class UnknownUnit(ValueError):
    """Not an Elexon unit id. An empty answer would look like "nothing was declared"."""


def check_unit(tables: Tables, unit: str) -> None:
    """Refuse a name that is no unit id; suggest the ids it may stand for."""
    names = F.array_union(F.array("bm_unit"), "grid_units")
    same = F.exists(names, lambda name: F.lower(name) == unit.strip().lower())
    meant = sorted(row[0] for row in tables.read("bm_unit").where(same).select("bm_unit").collect())
    if unit not in meant:
        hint = f"; did you mean {' or '.join(meant)}?" if meant else ""
        raise UnknownUnit(f"unknown unit '{unit}'{hint}")


@dataclass(frozen=True)
class LoadedPeriod:
    start: datetime
    end: datetime

    def check(self, known: datetime) -> None:
        if not self.start <= known <= self.end:
            raise OutsideLoadedPeriod(
                f"known time {known:%Y-%m-%d %H:%M}Z is outside the loaded period "
                f"{self.start:%Y-%m-%d %H:%M}Z to {self.end:%Y-%m-%d %H:%M}Z"
            )


def loaded_period(tables: Tables) -> LoadedPeriod:
    """From the first loaded publish day to the end of the unbroken run of days after it.

    Read from the audit, which is written last: a half-finished load does not count.
    """
    rows = tables.read("load_audit").where("dataset = 'remit_day' AND balanced")
    days = sorted(row[0] for row in rows.select("request_day").distinct().collect())
    if not days:
        raise OutsideLoadedPeriod("no notice days are loaded")
    last = days[0]
    for day in days[1:]:
        if day != last + timedelta(days=1):
            break
        last = day
    return LoadedPeriod(_midnight(days[0]), _midnight(last + timedelta(days=1)))


def _midnight(day: date) -> datetime:
    return datetime(day.year, day.month, day.day)  # noqa: DTZ001  Spark session time is UTC


@dataclass(frozen=True)
class AsOf:
    """What could be read at `known` about [start, end). All datetimes are naive UTC."""

    tables: Tables
    known: datetime
    start: datetime
    end: datetime

    def __post_init__(self) -> None:
        loaded_period(self.tables).check(self.known)
        if self.start >= self.end:
            raise ValueError("the event range is empty")

    def declared(self, unit: str | None = None) -> DataFrame:
        """Declared availability inside the range, with the publications it rests on."""
        known = F.lit(self.known)
        rows = self.tables.read("declared_availability").where(
            (F.col("known_from") <= known)
            & (F.col("known_to").isNull() | (F.col("known_to") > known))
            & (F.col("event_from") < F.lit(self.end))
            & (F.col("event_to") > F.lit(self.start))
        )
        if unit:
            rows = rows.where(F.col("bm_unit") == unit)
        # known_to stays behind here: it is the time of a later publication.
        rows = rows.select(
            "bm_unit",
            F.greatest("event_from", F.lit(self.start)).alias("event_from"),
            F.least("event_to", F.lit(self.end)).alias("event_to"),
            "declared_mw",
            "normal_mw",
            "notices",
            "publication_ids",
        )
        same = ["bm_unit", "declared_mw", "publication_ids"]
        along = Window.partitionBy(*same).orderBy("event_from")
        starts = F.coalesce(F.lag("event_to").over(along) != F.col("event_from"), F.lit(True))
        return (
            rows.withColumn("_starts", starts.cast("int"))
            .withColumn("_run", F.sum("_starts").over(along))
            .groupBy(*same, "_run")
            .agg(
                F.min("event_from").alias("event_from"),
                F.max("event_to").alias("event_to"),
                F.first("normal_mw").alias("normal_mw"),
                F.first("notices").alias("notices"),
            )
            .drop("_run")
        )

    def newest_message(self) -> datetime | None:
        """Publish time of the last message of any notice at or before T.

        A long silence before T means the source may have a hole, and T itself can show that.
        """
        rows = self.tables.read("notice_publication").where(
            F.col("known_from") <= F.lit(self.known)
        )
        return rows.agg(F.max("known_from")).first()[0]

    def history(self) -> dict[str, Any]:
        """Could a notice from before the first loaded day be missing from this answer?

        Such notices are fetched only for events in a range. This looks at the range that was
        asked for, never at what came back, so nothing published after T can show through.
        """
        before = loaded_period(self.tables).start
        lists = self.tables.read("raw_response").where(F.col("dataset") == HISTORY_LIST)
        ranges = []
        for (key,) in lists.select("request_key").distinct().collect():
            first, last = map(date.fromisoformat, key.split("_"))
            if _midnight(first) >= before:  # otherwise the days in between are missing
                ranges.append((_midnight(first), _midnight(last + timedelta(days=1))))
        fitting = [r for r in ranges if r[0] <= self.start and self.end <= r[1]]
        widest = max(fitting or ranges, key=lambda r: r[1] - r[0], default=(None, None))
        return {
            "covers": bool(fitting),
            "before": before,
            "event_from": widest[0],
            "event_to": widest[1],
        }

    def publications(self, unit: str) -> DataFrame:
        """The publications behind `declared`, with the raw record each one came from."""
        used = self.declared(unit).select(F.explode("publication_ids").alias("publication_id"))
        columns = [
            "publication_id",
            "mrid",
            "unit_name",
            "revision_number",
            F.col("known_from").alias("published_at"),
            "event_status",
            "event_start",
            "event_end",
            "available_mw",
            "cause",
            "source_file",
            "source_row",
        ]
        published = self.tables.read("notice_publication").select(*columns)
        return published.join(used.distinct(), "publication_id", "left_semi")

    def output(self, unit: str) -> DataFrame:
        """One row per half-hour. `average_mw` only where a value was provably public."""
        known = F.lit(self.known)
        rows = self.tables.read("metered_output").where(
            (F.col("bm_unit") == unit)
            & (F.col("publish_time") <= known)
            & (F.col("start_utc") < F.lit(self.end))
            & (F.col("end_utc") > F.lit(self.start))
        )
        best = Window.partitionBy("start_utc").orderBy(
            run_rank(F.col("run_type")).desc(), F.col("publish_time").desc()
        )
        values = (
            rows.withColumn("_n", F.row_number().over(best))
            .where("_n = 1")
            .select("start_utc", "average_mw", "run_type", "publish_time")
        )
        return (
            half_hours(self.tables, self.start, self.end)
            .join(values, "start_utc", "left")
            .withColumn(
                "status", F.when(F.col("average_mw").isNull(), "not_provable").otherwise("known")
            )
        )


@dataclass(frozen=True)
class Hindsight:
    """Why an as-of answer is thin, and what was published afterwards. Uses later data."""

    query: AsOf

    def why_no_output(self, unit: str) -> DataFrame:
        q = self.query
        known = F.lit(q.known)
        held = (
            q.tables.read("metered_output")
            .where((F.col("bm_unit") == unit) & F.col("is_best"))
            .select("start_utc", "run_type", "publish_time")
        )
        rows = half_hours(q.tables, q.start, q.end).join(held, "start_utc", "left")
        end = F.timestamp_seconds(F.unix_timestamp("start_utc") + HALF_HOUR_SECONDS)
        reason = (
            F.when(known < end, "not_yet_published")
            .when(F.col("run_type").isNull(), "no_record")
            .when(F.col("publish_time").isNull(), "publish_time_unknown")
            .when(F.col("publish_time") <= known, "known")
            .when(F.col("run_type") == "II", "not_yet_published")
            .otherwise("later_run_only")
        )
        return rows.withColumn("reason", reason)

    def source_gaps(self, unit: str) -> DataFrame:
        """Missing revisions that make the unit's picture at T uncertain."""
        q = self.query
        published = q.tables.read("notice_publication").where(
            (F.col("bm_unit") == unit)
            & (F.col("event_start") < F.lit(q.end))
            & (F.col("event_end") > F.lit(q.start))
        )
        return (
            q.tables.read("revision_gap")
            .where(
                (F.col("uncertain_from").isNull() | (F.col("uncertain_from") <= F.lit(q.known)))
                & (F.col("uncertain_to") > F.lit(q.known))
            )
            .join(published.select("mrid").distinct(), "mrid", "left_semi")
        )

    def later_changes(self, unit: str) -> DataFrame:
        """Everything published after T about the notices that were in force at T."""
        q = self.query
        in_force = q.publications(unit).select("mrid", "unit_name").distinct()
        return (
            q.tables.read("notice_change")
            .where(F.col("published_at") > F.lit(q.known))
            .join(in_force, ["mrid", "unit_name"], "left_semi")
        )


def half_hours(tables: Tables, start: datetime, end: datetime) -> DataFrame:
    """The settlement half-hours that touch [start, end)."""
    first = int(_epoch(start) // HALF_HOUR_SECONDS)
    last = int(-(-_epoch(end) // HALF_HOUR_SECONDS))
    begins = F.timestamp_seconds(F.col("id") * HALF_HOUR_SECONDS)
    return (
        tables.spark.range(first, last)
        .select(begins.alias("start_utc"))
        .withColumns(
            {
                "settlement_date": date_of(F.col("start_utc")),
                "settlement_period": period_of(F.col("start_utc")),
            }
        )
    )


def _epoch(instant: datetime) -> float:
    return (instant - datetime(1970, 1, 1)).total_seconds()  # noqa: DTZ001

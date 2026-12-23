"""Gold: what was declared for each moment, as known at each moment, and how output compares."""

from datetime import date

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from .config import HALF_HOUR_SECONDS, TOLERANCE_MIN_MW, TOLERANCE_SHARE
from .settlement import date_of, day_start, floor_half_hour, period_of

VIEWS = {"day_ahead": 24 * 3600, "at_start": 0, "latest": None}


def declared_availability(claims: DataFrame) -> DataFrame:
    """Rectangles of event time x known time in which the declaration of a unit is constant.

    1. Cut the event axis of each unit at every claim edge: a cell never holds half a claim.
    2. Inside each cell, cut the known axis wherever one of its claims appears or ends.
    3. In each piece take the lowest MW and list the publications behind it.
    4. Join neighbouring event cells that say the same thing for the same known time.

    Asking "as of T" is then a plain filter: known_from <= T < known_to.
    """
    live = claims.where("known_to IS NULL OR known_from < known_to")
    edges = live.select("bm_unit", F.col("event_from").alias("cell_from")).union(
        live.select("bm_unit", "event_to")
    )
    by_event = Window.partitionBy("bm_unit").orderBy("cell_from")
    cells = (
        edges.distinct()
        .withColumn("cell_to", F.lead("cell_from").over(by_event))
        .where("cell_to IS NOT NULL")
        .withColumnRenamed("bm_unit", "_unit")
    )
    inside = live.join(
        cells,
        (F.col("bm_unit") == F.col("_unit"))
        & (F.col("cell_from") >= F.col("event_from"))
        & (F.col("cell_from") < F.col("event_to")),
    ).select(
        "bm_unit",
        "cell_from",
        "cell_to",
        "known_from",
        "known_to",
        F.struct("available_mw", "normal_mw", "mrid", "publication_id").alias("claim"),
    )
    # Few claims share a cell, so the known axis is cut inside one row instead of by a second join.
    per_cell = inside.groupBy("bm_unit", "cell_from", "cell_to").agg(
        F.collect_list(F.struct("known_from", "known_to", "claim")).alias("claims")
    )
    known_edges = F.array_sort(
        F.array_distinct(
            F.array_compact(
                F.concat(
                    F.transform("claims", lambda c: c["known_from"]),
                    F.transform("claims", lambda c: c["known_to"]),
                )
            )
        )
    )
    in_force = F.filter(
        "claims",
        lambda c: (
            (c["known_from"] <= F.col("known_from"))
            & (c["known_to"].isNull() | (c["known_to"] > F.col("known_from")))
        ),
    )
    pieces = (
        per_cell.withColumn("_edges", known_edges)
        .select("*", F.posexplode("_edges").alias("_i", "known_from"))
        .withColumn("known_to", F.get("_edges", F.col("_i") + 1))
        .withColumn("_now", in_force)
        .where(F.size("_now") > 0)
        .select(
            "bm_unit",
            "cell_from",
            "cell_to",
            "known_from",
            "known_to",
            F.array_min(F.transform("_now", lambda c: c["claim"]["available_mw"])).alias(
                "declared_mw"
            ),
            F.array_max(F.transform("_now", lambda c: c["claim"]["normal_mw"])).alias("normal_mw"),
            F.array_sort(F.array_distinct(F.transform("_now", lambda c: c["claim"]["mrid"]))).alias(
                "notices"
            ),
            F.array_sort(
                F.array_distinct(F.transform("_now", lambda c: c["claim"]["publication_id"]))
            ).alias("publication_ids"),
        )
    )
    same = ["bm_unit", "known_from", "known_to", "declared_mw", "publication_ids"]
    along = Window.partitionBy(*same).orderBy("cell_from")
    new_run = F.coalesce(F.lag("cell_to").over(along) != F.col("cell_from"), F.lit(True))
    return (
        pieces.withColumn("_starts", new_run.cast("int"))
        .withColumn("_run", F.sum("_starts").over(along))
        .groupBy(*same, "_run")
        .agg(
            F.min("cell_from").alias("event_from"),
            F.max("cell_to").alias("event_to"),
            F.first("normal_mw").alias("normal_mw"),
            F.first("notices").alias("notices"),
        )
        .select(
            "bm_unit",
            "event_from",
            "event_to",
            "known_from",
            "known_to",
            "declared_mw",
            "normal_mw",
            "notices",
            "publication_ids",
        )
    )


def _seconds(instant: Column) -> Column:
    return F.unix_timestamp(instant)


def _view(declared: DataFrame, lead_seconds: int | None, first: Column, last: Column) -> DataFrame:
    """Declared MW per half-hour, seen `lead_seconds` before its start (None: seen today).

    Each rectangle yields only the half-hours whose viewing time falls inside its known
    interval, so nothing is exploded and then thrown away.
    """
    half = F.expr(f"INTERVAL {HALF_HOUR_SECONDS} SECONDS")
    begin = F.greatest(floor_half_hour(F.col("event_from")), first)
    end = F.least(F.col("event_to"), last)
    rows = declared
    if lead_seconds is None:
        rows = rows.where("known_to IS NULL")
    else:
        lead = F.expr(f"INTERVAL {lead_seconds} SECONDS")
        # The first half-hour that starts at or after known_from + lead.
        seen_from = F.col("known_from") + lead
        rounded = floor_half_hour(seen_from)
        begin = F.greatest(begin, F.when(rounded < seen_from, rounded + half).otherwise(rounded))
        end = F.least(end, F.coalesce(F.col("known_to") + lead, end))
    starts = F.sequence(F.col("_begin"), F.col("_end") - F.expr("INTERVAL 1 SECOND"), half)
    overlap = F.least(_seconds("event_to"), _seconds("start_utc") + HALF_HOUR_SECONDS) - F.greatest(
        _seconds("event_from"), _seconds("start_utc")
    )
    return (
        rows.withColumns({"_begin": begin, "_end": end})
        .where("_begin < _end")
        .withColumn("start_utc", F.explode(starts))
        .withColumn("_overlap", overlap)
        .where("_overlap > 0")
        .groupBy("bm_unit", "start_utc")
        .agg(
            (F.sum(F.col("declared_mw") * F.col("_overlap")) / F.sum("_overlap")).alias("mw"),
            F.sum("_overlap").alias("seconds"),
            F.max("normal_mw").alias("normal_mw"),
        )
    )


def outage_vs_output(
    declared: DataFrame, output: DataFrame, first_day: date, last_day: date
) -> DataFrame:
    """One row per unit and half-hour with a declaration in any view. RULES.md 8."""
    first = day_start(F.lit(first_day))
    last = day_start(F.date_add(F.lit(last_day), 1))
    joined: DataFrame | None = None
    for name, lead in VIEWS.items():
        view = _view(declared, lead, first, last).select(
            "bm_unit",
            "start_utc",
            F.col("mw").alias(f"{name}_mw"),
            F.col("seconds").cast("int").alias(f"{name}_seconds"),
            F.col("normal_mw").alias(f"{name}_normal_mw"),
        )
        joined = view if joined is None else joined.join(view, ["bm_unit", "start_utc"], "full")
    best = output.where("is_best").select(
        "bm_unit",
        "start_utc",
        F.col("average_mw").alias("actual_mw"),
        F.col("run_type").alias("actual_run"),
        F.col("publish_time").alias("actual_published"),
    )
    tolerance = F.when(
        F.col("at_start_mw").isNotNull(),
        F.greatest(F.lit(TOLERANCE_MIN_MW), F.col("at_start_normal_mw") * TOLERANCE_SHARE),
    )
    # Rounded, so that a value exactly on the limit does not depend on floating point.
    excess = F.round(F.col("actual_mw") - F.col("at_start_mw") - F.col("tolerance_mw"), 9)
    comparison = (
        F.when(F.col("actual_mw").isNull(), "no_output")
        .when(F.col("at_start_mw").isNull(), "not_declared_at_start")
        .when(F.col("at_start_seconds") < HALF_HOUR_SECONDS, "partly_covered")
        .when(excess >= 1e-6, "above_declared")
        .otherwise("within_declared")
    )
    return (
        joined.join(best, ["bm_unit", "start_utc"], "left")
        .withColumns(
            {
                "settlement_date": date_of(F.col("start_utc")),
                "settlement_period": period_of(F.col("start_utc")),
                "tolerance_mw": tolerance,
            }
        )
        .withColumn("comparison", comparison)
        .withColumn("actual_minus_declared_mw", F.col("actual_mw") - F.col("at_start_mw"))
        .drop("day_ahead_normal_mw", "at_start_normal_mw", "latest_normal_mw")
    )

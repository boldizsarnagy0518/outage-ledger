"""Silver, metered output: B1610 records per unit and settlement period. RULES.md 7."""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from .bronze import ADDRESS
from .config import HALF_HOUR_SECONDS, RUN_ORDER
from .notices import finite, utc_time
from .settlement import period_start, periods_in_day

_RAW_SCHEMA = """
    bmUnit string, settlementDate string, settlementPeriod double, halfHourEndTime string,
    settlementRunType string, publishTime string, quantity double
"""
SLOT = ["bm_unit", "settlement_date", "settlement_period", "run_type", "publish_time"]


def run_rank(run: Column) -> Column:
    return F.array_position(F.array(*[F.lit(r) for r in RUN_ORDER]), run).cast("int")


def parse(records: DataFrame) -> DataFrame:
    """Typed columns plus `reasons`. `conflicting_quantity` needs the other rows: see classify."""
    raw = F.from_json("record_json", _RAW_SCHEMA)
    date_text = F.col("_r.settlementDate")
    period = finite(F.col("_r.settlementPeriod"))
    typed = {
        "bm_unit": F.col("_r.bmUnit"),
        "settlement_date": F.when(
            date_text.rlike(r"^\d{4}-\d{2}-\d{2}$"), date_text.try_cast("date")
        ),
        "settlement_period": F.when(period == F.floor(period), period.cast("int")),
        "run_type": F.col("_r.settlementRunType"),
        "publish_time": utc_time(F.col("_r.publishTime")),
        "mwh": finite(F.col("_r.quantity")),
        # The source gives this time without a zone. By rule it is UTC, so the Z is added here.
        "_stated_end": utc_time(
            F.concat(F.regexp_replace(F.col("_r.halfHourEndTime"), "Z$", ""), F.lit("Z"))
        ),
        "_publish_text": F.col("_r.publishTime"),
    }
    rows = records.withColumn("_r", raw).withColumns(typed)
    in_range = F.col("settlement_period").between(1, periods_in_day(F.col("settlement_date")))
    rows = rows.withColumn(
        "start_utc",
        F.when(in_range, period_start(F.col("settlement_date"), F.col("settlement_period"))),
    ).withColumn("end_utc", F.timestamp_seconds(F.unix_timestamp("start_utc") + HALF_HOUR_SECONDS))
    checks = {
        "missing_bm_unit": F.coalesce(F.trim("bm_unit") == "", F.lit(True)),
        "bad_settlement_date": F.col("settlement_date").isNull(),
        "settlement_date_outside_request": F.col("settlement_date") != F.col("request_day"),
        "bad_settlement_period": F.col("settlement_period").isNull(),
        "period_out_of_range": ~in_range,
        "half_hour_end_mismatch": in_range & ~F.col("_stated_end").eqNullSafe(F.col("end_utc")),
        "unknown_run_type": ~F.coalesce(F.col("run_type").isin(list(RUN_ORDER)), F.lit(False)),
        "bad_publish_time": F.col("_publish_text").isNotNull() & F.col("publish_time").isNull(),
        "bad_quantity": F.col("mwh").isNull(),
    }
    is_object = F.coalesce(F.ltrim("record_json").startswith("{"), F.lit(False))
    found = F.array_compact(F.array(*[F.when(test, name) for name, test in checks.items()]))
    reasons = F.when(is_object, found).otherwise(F.array(F.lit("not_an_object")))
    return rows.withColumn("reasons", reasons).drop("_r", "_stated_end", "_publish_text")


def classify(parsed: DataFrame) -> DataFrame:
    """Adds `disposition`, the kept address of duplicates, and the conflict check."""
    good = F.size("reasons") == 0
    rows = parsed.withColumn("_good", good)
    slot = Window.partitionBy("_good", *SLOT)
    conflict = F.col("_good") & (F.min("mwh").over(slot) != F.max("mwh").over(slot))
    rows = rows.withColumn(
        "reasons",
        F.when(conflict, F.array(F.lit("conflicting_quantity"))).otherwise(F.col("reasons")),
    )
    copies = slot.orderBy(*ADDRESS)
    first = F.first(F.struct(*ADDRESS)).over(copies)
    return (
        rows.withColumns({"_copy": F.row_number().over(copies), "_kept": first})
        .withColumn(
            "disposition",
            F.when(F.size("reasons") > 0, "quarantined")
            .when(F.col("_copy") > 1, "duplicate")
            .otherwise("accepted"),
        )
        .withColumns(
            {
                "kept_source_file": F.col("_kept.source_file"),
                "kept_source_row": F.col("_kept.source_row"),
            }
        )
        .drop("_good", "_copy", "_kept")
    )


def half_hours(accepted: DataFrame) -> DataFrame:
    """Every run we hold. `is_best` marks the one value to use when time travel is not asked."""
    best_first = Window.partitionBy("bm_unit", "settlement_date", "settlement_period").orderBy(
        run_rank(F.col("run_type")).desc(),
        F.col("publish_time").desc_nulls_last(),
        F.col("source_file").desc(),
        F.col("source_row").desc(),
    )
    return accepted.select(
        *SLOT,
        "start_utc",
        "end_utc",
        "mwh",
        (F.col("mwh") * 2).alias("average_mw"),
        (F.row_number().over(best_first) == 1).alias("is_best"),
        *ADDRESS,
    )

"""Silver, notices: from raw REMIT records to publications, claims and gaps. RULES.md 2-6."""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from .bronze import ADDRESS
from .config import EVENT_STATUSES, PRODUCTION, UNAVAILABILITY

TEXT_FIELDS = {
    "messageType": "message_type",
    "messageHeading": "message_heading",
    "eventType": "event_type",
    "unavailabilityType": "unavailability_type",
    "participantId": "participant_id",
    "registrationCode": "registration_code",
    "assetId": "asset_id",
    "assetType": "asset_type",
    "affectedUnit": "affected_unit",
    "affectedUnitEIC": "affected_unit_eic",
    "affectedArea": "affected_area",
    "biddingZone": "bidding_zone",
    "fuelType": "fuel_type",
    "eventStatus": "event_status",
    "durationUncertainty": "duration_uncertainty",
    "cause": "cause",
    "relatedInformation": "related_information",
}
NUMBER_FIELDS = {
    "normalCapacity": "normal_mw",
    "availableCapacity": "available_mw",
    "unavailableCapacity": "unavailable_mw",
}
TIME_FIELDS = {
    "publishTime": "publish_time",
    "createdTime": "created_time",
    "eventStartTime": "event_start",
    "eventEndTime": "event_end",
}
CONTENT = [
    "mrid",
    "revision_number",
    *TIME_FIELDS.values(),
    *TEXT_FIELDS.values(),
    *NUMBER_FIELDS.values(),
    "outage_profile",
]

_SEGMENT = "struct<startTime:string,endTime:string,capacity:double>"
_RAW_SCHEMA = ", ".join(
    [f"{name} string" for name in ["mrid", "revisionNumber", *TEXT_FIELDS]]
    # Read as double, so a number written as text becomes null and fails its check.
    + [f"{name} double" for name in NUMBER_FIELDS]
    + [f"{name} string" for name in TIME_FIELDS]
    + [f"outageProfile array<{_SEGMENT}>"]
)
_CUT = "struct<start:timestamp,end:timestamp,mw:double>"
_UTC_TEXT = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2}(\.\d+)?)?Z$"


def utc_time(text: Column) -> Column:
    """ISO-8601 with an explicit Z, or null."""
    return F.when(text.rlike(_UTC_TEXT), text.try_cast("timestamp"))


def finite(value: Column) -> Column:
    """Spark reads the text "NaN" as a number; the rules do not."""
    return F.when(~F.isnan(value) & (F.abs(value) != float("inf")), value)


def unit_name(asset_id: Column, affected_unit: Column) -> Column:
    """The second half of a notice's identity: one mrid can be shared by many units."""
    return F.coalesce(F.nullif(asset_id, F.lit("")), F.nullif(affected_unit, F.lit("")), F.lit(""))


def parse(records: DataFrame) -> DataFrame:
    """Typed columns plus `reasons`, the list of failed checks (empty for a good record)."""
    raw = F.from_json("record_json", _RAW_SCHEMA)
    rows = records.withColumn("_r", raw).withColumn(
        "_has_profile", F.get_json_object("record_json", "$.outageProfile").isNotNull()
    )
    typed = {new: F.col(f"_r.{old}") for old, new in TEXT_FIELDS.items()}
    typed |= {new: finite(F.col(f"_r.{old}")) for old, new in NUMBER_FIELDS.items()}
    typed |= {name: F.trim(typed[name]) for name in ("asset_id", "affected_unit")}
    typed["mrid"] = F.trim(F.col("_r.mrid"))
    typed |= {new: utc_time(F.col(f"_r.{old}")) for old, new in TIME_FIELDS.items()}
    whole = F.when(F.col("_r.revisionNumber").rlike(r"^\d+(\.0+)?$"), F.col("_r.revisionNumber"))
    typed["revision_number"] = whole.try_cast("double").cast("int")
    typed["outage_profile"] = F.transform(
        "_r.outageProfile",
        lambda s: F.struct(
            utc_time(s["startTime"]).alias("start"),
            utc_time(s["endTime"]).alias("end"),
            finite(s["capacity"]).alias("mw"),
        ),
    )
    return rows.withColumns(typed).withColumn("reasons", _reasons()).drop("_r", "_has_profile")


def _reasons() -> Column:
    is_object = F.coalesce(F.ltrim("record_json").startswith("{"), F.lit(False))
    unavailability = F.col("message_type").eqNullSafe(UNAVAILABILITY)
    bad_segment = F.exists(
        "outage_profile",
        lambda s: (
            s["start"].isNull()
            | s["end"].isNull()
            | s["mw"].isNull()
            | F.coalesce(s["end"] < s["start"], F.lit(False))
        ),
    )
    requested = F.col("request_day").cast("timestamp")
    outside = (F.col("publish_time") < requested) | (
        F.col("publish_time") > F.date_add("request_day", 1).cast("timestamp")
    )
    known_status = F.coalesce(F.col("event_status").isin(list(EVENT_STATUSES)), F.lit(False))
    checks = {
        "missing_mrid": F.coalesce(F.col("mrid") == "", F.lit(True)),
        "bad_revision_number": F.coalesce(F.col("revision_number") < 1, F.lit(True)),
        "bad_publish_time": F.col("publish_time").isNull(),
        "publish_time_outside_request": outside,
        "unknown_event_status": ~known_status,
        "bad_event_time": unavailability
        & (F.col("event_start").isNull() | F.col("event_end").isNull()),
        "event_end_before_start": unavailability & (F.col("event_end") < F.col("event_start")),
        "bad_capacity": unavailability & F.col("available_mw").isNull(),
        "bad_outage_profile": unavailability
        & F.col("_has_profile")
        & (F.col("outage_profile").isNull() | bad_segment),
    }
    found = F.array_compact(F.array(*[F.when(test, name) for name, test in checks.items()]))
    return F.when(is_object, found).otherwise(F.array(F.lit("not_an_object")))


def classify(parsed: DataFrame) -> DataFrame:
    """Adds `publication_id`, `disposition` and, for duplicates, the address that was kept."""
    content = F.to_json(F.struct(*CONTENT), {"ignoreNullFields": "false"})
    rows = parsed.withColumns(
        {"publication_id": F.sha2(content, 256), "_bad": F.size("reasons") > 0}
    )
    same = Window.partitionBy("_bad", "publication_id").orderBy(*ADDRESS)
    first = F.first(F.struct(*ADDRESS)).over(same)
    return (
        rows.withColumns({"_copy": F.row_number().over(same), "_kept": first})
        .withColumn(
            "disposition",
            F.when(F.col("_bad"), "quarantined")
            .when(F.col("_copy") > 1, "duplicate")
            .otherwise("accepted"),
        )
        .withColumns(
            {
                "kept_source_file": F.col("_kept.source_file"),
                "kept_source_row": F.col("_kept.source_row"),
            }
        )
        .drop("_copy", "_kept", "_bad")
    )


def unit_reference(records: DataFrame) -> DataFrame:
    """One row per Elexon unit id. The list is today's; it has no history."""
    fields = [
        "elexonBmUnit",
        "nationalGridBmUnit",
        "bmUnitName",
        "fuelType",
        "bmUnitType",
        "leadPartyName",
        "generationCapacity",
    ]
    parsed = F.from_json("record_json", ", ".join(f"{f} string" for f in fields))
    rows = records.select(parsed.alias("r")).select("r.*").where("elexonBmUnit is not null")
    newest = Window.partitionBy("elexonBmUnit").orderBy(
        F.col("nationalGridBmUnit").asc_nulls_last()
    )
    return (
        rows.withColumn("n", F.row_number().over(newest))
        .withColumn(
            "grid_units",
            F.array_sort(
                F.collect_set("nationalGridBmUnit").over(Window.partitionBy("elexonBmUnit"))
            ),
        )
        .where("n = 1")
        .select(
            F.col("elexonBmUnit").alias("bm_unit"),
            "grid_units",
            F.col("bmUnitName").alias("unit_name"),
            F.col("fuelType").alias("fuel_type"),
            F.col("bmUnitType").alias("unit_type"),
            F.col("leadPartyName").alias("lead_party"),
            F.col("generationCapacity").try_cast("double").alias("generation_capacity_mw"),
        )
    )


def _map_units(publications: DataFrame, units: DataFrame) -> DataFrame:
    """RULES.md 5, unit. Four left joins against small lists, then first match wins."""
    elexon = units.select("bm_unit")
    grid = (
        units.select("bm_unit", F.explode("grid_units").alias("grid"))
        .groupBy("grid")
        .agg(F.min("bm_unit").alias("one"), F.count_distinct("bm_unit").alias("n"))
    )
    rows = publications
    for field, tag in (("asset_id", "a"), ("affected_unit", "u")):
        by_elexon = elexon.select(F.col("bm_unit").alias(f"_{tag}_elexon"))
        by_grid = grid.select(
            F.col("grid").alias(f"_{tag}_key"),
            F.struct("one", "n").alias(f"_{tag}_grid"),
        )
        rows = rows.join(
            F.broadcast(by_elexon), F.col(field) == F.col(f"_{tag}_elexon"), "left"
        ).join(F.broadcast(by_grid), F.col(field) == F.col(f"_{tag}_key"), "left")
    mapping = (
        F.when(F.col("_a_elexon").isNotNull(), "asset_id")
        .when(F.col("_u_grid.n") > 1, "ambiguous")
        .when(F.col("_u_grid.n") == 1, "affected_unit_grid")
        .when(F.col("_u_elexon").isNotNull(), "affected_unit_elexon")
        .when(F.col("_a_grid.n") > 1, "ambiguous")
        .when(F.col("_a_grid.n") == 1, "asset_id_grid")
        .otherwise("unmapped")
    )
    unit = (
        F.when(F.col("unit_mapping") == "asset_id", F.col("_a_elexon"))
        .when(F.col("unit_mapping") == "affected_unit_grid", F.col("_u_grid.one"))
        .when(F.col("unit_mapping") == "affected_unit_elexon", F.col("_u_elexon"))
        .when(F.col("unit_mapping") == "asset_id_grid", F.col("_a_grid.one"))
    )
    return (
        rows.withColumn("unit_mapping", mapping)
        .withColumn("bm_unit", unit)
        .drop("_a_elexon", "_a_key", "_a_grid", "_u_elexon", "_u_key", "_u_grid")
    )


def publications(accepted: DataFrame, units: DataFrame) -> DataFrame:
    """Accepted records in the order the market saw them, with the time each was in force."""
    order = Window.partitionBy("mrid", "unit_name").orderBy(
        "publish_time", "revision_number", F.col("created_time").asc_nulls_first(), *ADDRESS
    )
    before = order.rowsBetween(Window.unboundedPreceding, -1)
    negative = (F.col("available_mw") < 0) | F.exists(
        F.coalesce("outage_profile", F.array().cast(f"array<{_CUT}>")),
        lambda s: (s["start"] < s["end"]) & (s["mw"] < 0),
    )
    claim_use = (
        F.when(~F.col("message_type").eqNullSafe(UNAVAILABILITY), "not_unavailability")
        .when(~F.col("event_type").eqNullSafe(PRODUCTION), "not_production")
        .when(F.col("bm_unit").isNull(), "no_unit")
        .when(F.col("event_status") == "Dismissed", "dismissed")
        .when(negative, "negative_available")
        .when(F.col("event_start") == F.col("event_end"), "zero_length_event")
        .otherwise("declares")
    )
    empty_segments = F.size(F.filter("outage_profile", lambda s: s["start"] == s["end"]))
    named = accepted.withColumn("unit_name", unit_name(F.col("asset_id"), F.col("affected_unit")))
    return (
        _map_units(named.select("publication_id", "unit_name", *CONTENT, *ADDRESS), units)
        .withColumns(
            {
                "publication_seq": F.row_number().over(order),
                "known_from": F.col("publish_time"),
                "known_to": F.lead("publish_time").over(order),
                "revision_out_of_order": F.coalesce(
                    F.col("revision_number") < F.max("revision_number").over(before), F.lit(False)
                ),
                "claim_use": claim_use,
                "ignored_empty_segments": F.when(
                    F.col("outage_profile").isNotNull(), empty_segments
                ).otherwise(0),
            }
        )
        .drop("publish_time")
    )


def claim_segments(published: DataFrame) -> DataFrame:
    """The MW steps of every publication that declares something. RULES.md 5, MW."""
    start, end = F.col("event_start"), F.col("event_end")
    cut = F.transform(
        F.coalesce("outage_profile", F.array().cast(f"array<{_CUT}>")),
        lambda s: F.struct(
            F.greatest(s["start"], start).alias("start"),
            F.least(s["end"], end).alias("end"),
            s["mw"].alias("mw"),
        ),
    )
    edges = F.array_sort(
        F.array_distinct(
            F.concat(
                F.array(start, end),
                F.transform("_steps", lambda s: s["start"]),
                F.transform("_steps", lambda s: s["end"]),
            )
        )
    )
    pairs = F.transform(
        F.slice("_edges", 1, F.size("_edges") - 1),
        lambda edge, i: F.struct(
            edge.alias("from"), F.element_at(F.col("_edges"), i + 2).alias("to")
        ),
    )
    lowest = F.array_min(
        F.transform(
            F.filter(
                "_steps",
                lambda s: (s["start"] <= F.col("_pair.from")) & (s["end"] >= F.col("_pair.to")),
            ),
            lambda s: s["mw"],
        )
    )
    return (
        published.where("claim_use = 'declares'")
        .withColumn("_steps", F.filter(cut, lambda s: s["start"] < s["end"]))
        .withColumn("_edges", edges)
        .withColumn("_pair", F.explode(pairs))
        .select(
            "publication_id",
            "mrid",
            "unit_name",
            "bm_unit",
            F.col("_pair.from").alias("event_from"),
            F.col("_pair.to").alias("event_to"),
            F.coalesce(lowest, F.col("available_mw")).alias("available_mw"),
            F.when(lowest.isNotNull(), "profile").otherwise("headline").alias("mw_source"),
            "normal_mw",
            "known_from",
            "known_to",
        )
    )


def revision_gaps(published: DataFrame) -> DataFrame:
    """Revision numbers that must exist but are not in the source. One row per missing range.

    Counted per mrid, not per unit: when units share an mrid they also share its numbering.
    """
    seen = published.groupBy("mrid", "revision_number").agg(
        F.min("known_from").alias("first_published"), F.max("known_from").alias("last_published")
    )
    order = Window.partitionBy("mrid").orderBy("revision_number")
    return (
        seen.withColumns(
            {
                "below": F.lag("revision_number").over(order),
                "uncertain_from": F.lag("first_published").over(order),
            }
        )
        .where(F.col("revision_number") > F.coalesce("below", F.lit(0)) + 1)
        .select(
            "mrid",
            (F.coalesce("below", F.lit(0)) + 1).alias("first_missing"),
            (F.col("revision_number") - 1).alias("last_missing"),
            F.when(F.col("below").isNull(), "leading").otherwise("internal").alias("kind"),
            "uncertain_from",
            F.col("last_published").alias("uncertain_to"),
        )
    )


def changes(published: DataFrame) -> DataFrame:
    """What each publication changed compared with the one it replaced."""
    order = Window.partitionBy("mrid", "unit_name").orderBy("publication_seq")

    def before(column: str) -> Column:
        return F.lag(column).over(order)

    def minutes(column: str) -> Column:
        return (F.unix_timestamp(column) - F.unix_timestamp(before(column))) / 60

    differs = {
        "status": ~F.col("event_status").eqNullSafe(before("event_status")),
        "start": ~F.col("event_start").eqNullSafe(before("event_start")),
        "end": ~F.col("event_end").eqNullSafe(before("event_end")),
        "available_mw": ~F.col("available_mw").eqNullSafe(before("available_mw")),
        "profile": ~F.col("outage_profile").eqNullSafe(before("outage_profile")),
    }
    return (
        published.withColumns(
            {
                "replaces_publication_id": before("publication_id"),
                "changed": F.array_compact(
                    F.array(*[F.when(test, name) for name, test in differs.items()])
                ),
                "status_before": before("event_status"),
                "start_shift_minutes": minutes("event_start"),
                "end_shift_minutes": minutes("event_end"),
                "available_mw_change": F.col("available_mw") - before("available_mw"),
            }
        )
        .where("publication_seq > 1")
        .select(
            "publication_id",
            "replaces_publication_id",
            "mrid",
            "unit_name",
            "publication_seq",
            "bm_unit",
            F.col("known_from").alias("published_at"),
            "changed",
            "status_before",
            F.col("event_status").alias("status_after"),
            "start_shift_minutes",
            "end_shift_minutes",
            "available_mw_change",
        )
    )

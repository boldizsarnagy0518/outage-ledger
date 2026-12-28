"""Bronze: every raw record as one row, with its address. Nothing is judged here."""

from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from .raw_store import RawEntry, RawStore
from .tables import Changes, Scope, Tables

FAMILIES = {"remit": ("remit_day", "remit_history"), "b1610": ("b1610_day",)}
ADDRESS = ["source_file", "source_row"]

RESPONSE_SCHEMA = """
    source_file string, dataset string, request_key string, request_day date, url string,
    fetched_at timestamp, sha256 string, record_count int
"""


HISTORY = "history"  # stands for the files that belong to no single day
HISTORY_LIST = "remit_by_event"  # its request key says for which events history was fetched


def request_day(entry: RawEntry) -> str:
    """The day a file was asked for, or HISTORY."""
    if entry.dataset == "remit_day":
        return entry.request_key
    return entry.meta["params"].get("settlementDateFrom", HISTORY)


def entries_for(store: RawStore, family: str, days: set[str] | None) -> list[RawEntry]:
    """Stored files of a family, for some days (HISTORY counts as one) or for all."""
    found = [e for dataset in FAMILIES[family] for e in store.entries(dataset)]
    return [e for e in found if days is None or request_day(e) in days]


def selected(family: str, days: set[str] | None) -> Column:
    """The same selection as a condition on any table with `dataset` and `request_day`."""
    chosen = F.col("dataset").isin(list(FAMILIES[family]))
    if days is None:
        return chosen
    in_days = F.col("request_day").isin([F.lit(d).cast("date") for d in sorted(days - {HISTORY})])
    if HISTORY in days:
        in_days = in_days | F.col("request_day").isNull()
    return chosen & F.coalesce(in_days, F.lit(False))


def _source_file(entry: RawEntry, root: Path) -> str:
    return entry.path.relative_to(root).as_posix()


def responses(spark: SparkSession, entries: list[RawEntry], root: Path) -> DataFrame:
    rows = []
    for entry in entries:
        entry.body()  # raises if the stored file no longer matches its hash
        rows.append(
            (
                _source_file(entry, root),
                entry.dataset,
                entry.request_key,
                None if request_day(entry) == HISTORY else request_day(entry),
                entry.meta["url"],
                entry.meta["fetched_at"],
                entry.meta["sha256"],
                entry.meta["record_count"],
            )
        )
    text = RESPONSE_SCHEMA.replace("date,", "string,").replace("timestamp,", "string,")
    return spark.createDataFrame(rows, text).withColumns(
        {
            "request_day": F.col("request_day").cast("date"),
            "fetched_at": F.col("fetched_at").cast("timestamp"),
        }
    )


def records(spark: SparkSession, entries: list[RawEntry], root: Path) -> DataFrame:
    """One row per array element, keeping the element's own JSON text."""
    known = F.broadcast(
        responses(spark, entries, root).select("source_file", "dataset", "request_day")
    )
    body = F.col("value")
    elements = F.coalesce(
        F.from_json(body, "array<string>"),
        F.from_json(F.get_json_object(body, "$.data"), "array<string>"),
    )
    name = F.regexp_extract(F.col("_metadata.file_path"), r"([^/]+/[^/]+/[^/]+)$", 1)
    return (
        spark.read.text([str(e.path) for e in entries], wholetext=True)
        .select(name.alias("source_file"), elements.alias("elements"))
        .select("source_file", F.posexplode("elements").alias("source_row", "record_json"))
        .join(known, "source_file")
        .select("source_file", "source_row", "dataset", "request_day", "record_json")
    )


def load(
    tables: Tables, store: RawStore, family: str, entries: list[RawEntry], days: set[str] | None
) -> list[Changes]:
    """Make bronze equal to the files on disk, for the given days or for everything."""
    root, spark = store.root, tables.spark
    chosen = selected(family, days)
    scope = Scope(("dataset", "request_day"), lambda frame: frame.where(chosen))
    rows = records(spark, entries, root)
    if family == "remit":
        # Trimmed like everywhere else: this column decides which notices a load must refresh.
        rows = rows.withColumn("mrid", F.trim(F.get_json_object("record_json", "$.mrid")))
    partition = "request_day" if family == "b1610" else None
    changes = [
        tables.sync("raw_response", responses(spark, entries, root), ["source_file"], scope),
        tables.sync(f"bronze_{family}", rows, ADDRESS, scope, partition),
    ]
    if family == "remit" and (days is None or HISTORY in days):
        lists = responses(spark, list(store.entries(HISTORY_LIST)), root)
        of_lists = Scope(("dataset",), lambda frame: frame.where(F.col("dataset") == HISTORY_LIST))
        changes.append(tables.sync("raw_response", lists, ["source_file"], of_lists))
    return changes

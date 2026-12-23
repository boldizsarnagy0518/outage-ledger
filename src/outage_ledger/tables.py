"""Delta tables and the one write operation of the project.

`sync` makes a slice of a table equal to a freshly computed result. It first works out which
rows really differ and writes only those. A repeated load therefore commits nothing at all,
and a one-day backfill cannot touch rows that the day does not affect.
"""

import logging
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from functools import reduce

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Scope:
    """The slice of a table that a load is allowed to change."""

    columns: tuple[str, ...]
    keep: Callable[[DataFrame], DataFrame]

    def applies_to(self, frame: DataFrame) -> bool:
        return set(self.columns) <= set(frame.columns)


@dataclass(frozen=True)
class Changes:
    table: str
    inserted: int = 0
    updated: int = 0
    deleted: int = 0

    @property
    def total(self) -> int:
        return self.inserted + self.updated + self.deleted


class Tables:
    def __init__(self, spark: SparkSession, root: str) -> None:
        self.spark = spark
        self.root = str(root).rstrip("/")

    def path(self, name: str) -> str:
        return f"{self.root}/{name}"

    def exists(self, name: str) -> bool:
        return DeltaTable.isDeltaTable(self.spark, self.path(name))

    def read(self, name: str) -> DataFrame:
        return self.spark.read.format("delta").load(self.path(name))

    def version(self, name: str) -> int:
        history = DeltaTable.forPath(self.spark, self.path(name)).history(1)
        return history.select("version").first()[0]

    def sync(
        self,
        name: str,
        new: DataFrame,
        keys: list[str],
        scope: Scope | None = None,
        partition_by: str | None = None,
    ) -> Changes:
        """Make the rows of `name` inside `scope` equal to `new`. Keys may be null.

        No scope means the whole table. `new` must lie inside the scope.
        """
        started = time.monotonic()
        c = self._sync(name, new, keys, scope, partition_by)
        seconds = time.monotonic() - started
        log.info("%-22s +%d ~%d -%d  %.1f s", name, c.inserted, c.updated, c.deleted, seconds)
        return c

    def _sync(
        self,
        name: str,
        new: DataFrame,
        keys: list[str],
        scope: Scope | None,
        partition_by: str | None,
    ) -> Changes:
        new = new.withColumn("row_hash", _row_hash(new.columns))
        if not self.exists(name):
            writer = new
            if partition_by:
                writer = new.repartition(partition_by)
            save = writer.write.format("delta")
            if partition_by:
                save = save.partitionBy(partition_by)
            save.save(self.path(name))
            return Changes(name, inserted=self.read(name).count())

        current = self.read(name)
        if scope is not None:
            current = scope.keep(current)
        staged = self._stage_differences(name, new, current, keys)
        counts = {row["_op"]: row["count"] for row in staged.groupBy("_op").count().collect()}
        if not counts:
            return Changes(name)

        columns = {column: f"s.{_quoted(column)}" for column in new.columns}
        same_row = " AND ".join(f"t.{_quoted(k)} <=> s.{_quoted(k)}" for k in keys)
        (
            DeltaTable.forPath(self.spark, self.path(name))
            .alias("t")
            .merge(staged.alias("s"), same_row)
            .whenMatchedDelete("s._op = 'D'")
            .whenMatchedUpdate(set=columns)
            .whenNotMatchedInsert(values=columns)
            .execute()
        )
        return Changes(name, counts.get("I", 0), counts.get("U", 0), counts.get("D", 0))

    def _stage_differences(
        self, name: str, new: DataFrame, current: DataFrame, keys: list[str]
    ) -> DataFrame:
        """Rows to insert (I), update (U) or delete (D), stored before the merge reads them."""
        old = current.select(
            *[F.col(k).alias(f"_old_{k}") for k in keys],
            F.col("row_hash").alias("_old_hash"),
            F.lit(True).alias("_in_old"),
        )
        fresh = new.withColumn("_in_new", F.lit(True))
        matches = reduce(
            lambda a, b: a & b, [F.col(k).eqNullSafe(F.col(f"_old_{k}")) for k in keys]
        )
        operation = (
            F.when(F.col("_in_old").isNull(), "I")
            .when(F.col("_in_new").isNull(), "D")
            .when(F.col("row_hash") != F.col("_old_hash"), "U")
        )
        key_values = {k: F.coalesce(F.col(k), F.col(f"_old_{k}")) for k in keys}
        differences = (
            fresh.join(old, matches, "full_outer")
            .withColumn("_op", operation)
            .where(F.col("_op").isNotNull())
            .withColumns(key_values)
            .select(*new.columns, "_op")
        )
        return self.stage(name, differences)

    def stage(self, name: str, frame: DataFrame) -> DataFrame:
        """Write an intermediate result down once, so later steps do not compute it again.

        Plain Parquet: nobody asks for its history, and a Delta commit costs more than the data.
        """
        path = self.path(f"_staging/{name}")
        frame.write.mode("overwrite").parquet(path)
        return self.spark.read.schema(frame.schema).parquet(path)


def _quoted(column: str) -> str:
    return f"`{column}`"


def _row_hash(columns: list[str]) -> Column:
    """Change detection only, compared per key. Not an identity."""
    content = F.struct(*[F.col(c) for c in sorted(columns)])
    return F.xxhash64(F.to_json(content, {"ignoreNullFields": "false"}))


def in_values(spark: SparkSession, column: str, values: Iterable[str]) -> Scope:
    """Rows whose `column` is one of `values`."""
    wanted = sorted(values)
    if len(wanted) <= 500:
        return Scope((column,), lambda frame: frame.where(F.col(column).isin(wanted)))
    listed = spark.createDataFrame([(v,) for v in wanted], f"{column} string")
    return Scope((column,), lambda frame: frame.join(F.broadcast(listed), column, "left_semi"))

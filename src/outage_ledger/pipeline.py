"""The load, in order. Each step recomputes only the notices, units or days it touches."""

from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from . import bronze, gold, notices, output
from .bronze import HISTORY
from .config import Settings
from .raw_store import RawStore
from .session import get_spark
from .tables import Changes, Scope, Tables, in_values

__all__ = ["HISTORY", "AccountingError", "Ledger", "open_ledger"]

PROBLEM_COLUMNS = ["dataset", "source_file", "source_row", "request_day"]


class AccountingError(RuntimeError):
    """input = accepted + quarantined + duplicates does not hold for some file."""


class Ledger:
    def __init__(self, tables: Tables, settings: Settings) -> None:
        self.tables = tables
        self.settings = settings
        self.store = RawStore(settings.raw)

    # -- loads ---------------------------------------------------------------------------

    def load_reference(self) -> list[Changes]:
        entry = self.store.newest("bm_units", "all")
        if entry is None:
            raise RuntimeError("no BM unit reference on disk; run `fetch reference` first")
        records = bronze.records(self.tables.spark, [entry], self.store.root)
        change = self.tables.sync("bm_unit", notices.unit_reference(records), ["bm_unit"])
        changes = [change]
        if change.total and self.tables.exists("bronze_remit"):
            changes += self._refresh_notices(None, None)  # units may map differently now
        return changes

    def load_notices(self, days: set[str] | None = None) -> list[Changes]:
        """Load the raw notice files of some publish days (None: every file on disk)."""
        entries = bronze.entries_for(self.store, "remit", days)
        if not entries:
            return []
        mrids = None if days is None else self._mrids_in(days)
        changes = bronze.load(self.tables, self.store, "remit", entries, days)
        if mrids is not None:
            mrids |= self._mrids_in(days)
        return changes + self._refresh_notices(mrids, days)

    def load_output(self, days: set[str] | None = None) -> list[Changes]:
        """Load the raw metered output of some settlement dates (None: every file on disk)."""
        entries = bronze.entries_for(self.store, "b1610", days)
        if not entries:
            return []
        t = self.tables
        changes = bronze.load(t, self.store, "b1610", entries, days)
        chosen = bronze.selected("b1610", days)
        records = t.read("bronze_b1610").where(chosen)
        judged = t.stage("judged_b1610", output.classify(output.parse(records)))
        problems = Scope(("dataset", "request_day"), lambda frame: frame.where(chosen))
        changes += self._sync_problems(
            judged.withColumn("mrid", F.lit(None).cast("string")), problems
        )

        on_days: Scope | None = None
        if days is not None:
            on_date = F.col("settlement_date").isin([F.lit(d).cast("date") for d in sorted(days)])
            on_days = Scope(("settlement_date",), lambda frame: frame.where(on_date))
        accepted = judged.where("disposition = 'accepted'")
        changes.append(
            t.sync(
                "metered_output",
                output.half_hours(accepted),
                output.SLOT,
                on_days,
                partition_by="settlement_date",
            )
        )
        changes += self._audit("b1610", "metered_output")
        if t.exists("declared_availability"):
            changes.append(self._compare(on_days, days))
        return changes

    # -- steps ---------------------------------------------------------------------------

    def _mrids_in(self, days: set[str]) -> set[str]:
        if not self.tables.exists("bronze_remit"):
            return set()
        rows = self.tables.read("bronze_remit").where(bronze.selected("remit", days))
        return _values(rows, "mrid")

    def _refresh_notices(self, mrids: set[str] | None, days: set[str] | None) -> list[Changes]:
        """Recompute whole notices: one late revision changes the order of its neighbours."""
        t = self.tables
        of_notice = None if mrids is None else in_values(t.spark, "mrid", mrids)
        touched = self._records_of(mrids, days)
        records = touched.keep(t.read("bronze_remit"))
        judged = t.stage("judged_remit", notices.classify(notices.parse(records)))
        changes = self._sync_problems(judged, touched)

        units_before = self._units_of(of_notice)
        published = notices.publications(
            judged.where("disposition = 'accepted'"), t.read("bm_unit")
        )
        changes.append(t.sync("notice_publication", published, ["publication_id"], of_notice))
        published = t.read("notice_publication")
        if of_notice:
            published = of_notice.keep(published)
        for name, frame, keys in (
            ("notice_claim", notices.claim_segments(published), ["publication_id", "event_from"]),
            ("notice_change", notices.changes(published), ["publication_id"]),
            ("revision_gap", notices.revision_gaps(published), ["mrid", "first_missing"]),
        ):
            changes.append(t.sync(name, frame, keys, of_notice))

        of_unit: Scope | None = None
        claims = t.read("notice_claim")
        if of_notice is not None:
            of_unit = in_values(t.spark, "bm_unit", units_before | self._units_of(of_notice))
            claims = of_unit.keep(claims)
        declared = gold.declared_availability(claims)
        keys = ["bm_unit", "event_from", "known_from"]
        changes.append(t.sync("declared_availability", declared, keys, of_unit))
        changes += self._audit("remit", "notice_publication")
        if t.exists("metered_output"):
            changes.append(self._compare(of_unit))
        return changes

    def _units_of(self, of_notice: Scope | None) -> set[str]:
        if of_notice is None or not self.tables.exists("notice_publication"):
            return set()
        return _values(of_notice.keep(self.tables.read("notice_publication")), "bm_unit")

    def _records_of(self, mrids: set[str] | None, days: set[str] | None) -> Scope:
        """Records of the given notices, plus everything in the loaded files themselves.

        The second part matters for bad records, which may have no usable mrid.
        """
        chosen = bronze.selected("remit", days)
        if mrids is None:
            return Scope(("dataset", "request_day"), lambda frame: frame.where(chosen))
        marked = self.tables.spark.createDataFrame(
            [(m, True) for m in sorted(mrids)], "mrid string, _touched boolean"
        )

        def keep(frame: DataFrame) -> DataFrame:
            joined = frame.join(F.broadcast(marked), "mrid", "left")
            return joined.where(F.col("_touched").isNotNull() | chosen).select(frame.columns)

        return Scope(("mrid", "dataset", "request_day"), keep)

    def _sync_problems(self, judged: DataFrame, scope: Scope) -> list[Changes]:
        """Quarantine and duplicates keep their own rows, so nothing that came in is lost."""
        t = self.tables
        base = [*PROBLEM_COLUMNS, "mrid"]
        bad = judged.where("disposition = 'quarantined'").select(*base, "reasons", "record_json")
        copies = judged.where("disposition = 'duplicate'").select(
            *base, "kept_source_file", "kept_source_row"
        )
        return [
            t.sync("quarantine", bad, bronze.ADDRESS, scope),
            t.sync("duplicate_record", copies, bronze.ADDRESS, scope),
        ]

    def _audit(self, family: str, accepted_table: str) -> list[Changes]:
        """Count every file again, from the tables. `record_count` was counted at download."""
        t = self.tables
        of_family = F.col("dataset").isin(list(bronze.FAMILIES[family]))
        audit = t.read("raw_response").where(of_family)
        audit = audit.select("source_file", "dataset", "request_day", "record_count")
        for name, table in (
            ("bronze_rows", f"bronze_{family}"),
            ("accepted", accepted_table),
            ("quarantined", "quarantine"),
            ("duplicates", "duplicate_record"),
        ):
            counts = t.read(table).groupBy("source_file").agg(F.count("*").alias(name))
            audit = audit.join(counts, "source_file", "left").fillna(0, [name])
        total = F.col("accepted") + F.col("quarantined") + F.col("duplicates")
        audit = audit.withColumn(
            "balanced",
            (F.col("record_count") == total) & (F.col("record_count") == F.col("bronze_rows")),
        )
        family_scope = Scope(("dataset",), lambda frame: frame.where(of_family))
        change = t.sync("load_audit", audit, ["source_file"], family_scope)
        wrong = t.read("load_audit").where(of_family & ~F.col("balanced")).limit(5).collect()
        if wrong:
            raise AccountingError(f"records are missing or counted twice: {wrong}")
        return [change]

    def _compare(self, scope: Scope | None, days: set[str] | None = None) -> Changes:
        """Refresh the comparison for some units or some settlement dates."""
        t, s = self.tables, self.settings
        first, last = s.first_day, s.last_output_day
        if days:
            first = max(first, date.fromisoformat(min(days)))
            last = min(last, date.fromisoformat(max(days)))
        declared, metered = t.read("declared_availability"), t.read("metered_output")
        if scope is not None:
            declared = scope.keep(declared) if scope.applies_to(declared) else declared
            metered = scope.keep(metered) if scope.applies_to(metered) else metered
        rows = gold.outage_vs_output(declared, metered, first, last)
        if scope is not None:
            rows = scope.keep(rows)
        return t.sync("outage_vs_output", rows, ["bm_unit", "start_utc"], scope)


def open_ledger(settings: Settings | None = None) -> Ledger:
    settings = settings or Settings()
    return Ledger(Tables(get_spark(), str(settings.warehouse)), settings)


def _values(frame: DataFrame, column: str) -> set[str]:
    rows = frame.select(column).where(F.col(column).isNotNull()).distinct().collect()
    return {row[0] for row in rows}

"""Read tables and answers into plain Python values that are easy to compare."""

from datetime import UTC, datetime
from typing import Any

from outage_ledger.asof import AsOf
from outage_ledger.pipeline import Ledger

TABLES = [
    "raw_response",
    "bronze_remit",
    "bronze_b1610",
    "bm_unit",
    "quarantine",
    "duplicate_record",
    "load_audit",
    "notice_publication",
    "notice_claim",
    "notice_change",
    "revision_gap",
    "declared_availability",
    "metered_output",
    "outage_vs_output",
]


def aware(value: Any) -> Any:
    return value.replace(tzinfo=UTC) if isinstance(value, datetime) else value


def naive(value: datetime) -> datetime:
    return value.astimezone(UTC).replace(tzinfo=None) if value.tzinfo else value


def rows(frame, *columns: str) -> list[tuple]:
    """Selected columns of a frame, sorted, with timezone-aware times."""
    chosen = frame.select(*columns) if columns else frame
    return sorted((tuple(aware(v) for v in row) for row in chosen.collect()), key=repr)


def content(ledger: Ledger, table: str) -> dict[str, int]:
    """Every row as JSON text with its count, so tables compare as multisets."""
    found: dict[str, int] = {}
    for (text,) in ledger.tables.read(table).selectExpr("to_json(struct(*))").collect():
        found[text] = found.get(text, 0) + 1
    return found


def versions(ledger: Ledger) -> dict[str, int]:
    return {name: ledger.tables.version(name) for name in TABLES}


def declared(
    ledger: Ledger, known: datetime, start: datetime, end: datetime, unit: str | None = None
) -> dict[str, list[tuple[datetime, datetime, float, tuple[str, ...]]]]:
    """As-of answer per unit; neighbours with the same MW and notices are joined."""
    query = AsOf(ledger.tables, naive(known), naive(start), naive(end))
    answer: dict[str, list[tuple]] = {}
    fields = ("bm_unit", "event_from", "event_to", "declared_mw", "notices")
    found = sorted(query.declared(unit).select(*fields).collect(), key=lambda r: (r[0], r[1]))
    for name, begin, until, mw, notices in found:
        steps = answer.setdefault(name, [])
        begin, until, notices = aware(begin), aware(until), tuple(notices)
        if steps and steps[-1][1] == begin and steps[-1][2:] == (mw, notices):
            steps[-1] = (steps[-1][0], until, mw, notices)
        else:
            steps.append((begin, until, mw, notices))
    return answer

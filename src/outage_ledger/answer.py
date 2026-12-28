"""Turn query results into text or JSON for the command line."""

import json
from datetime import date, datetime, timedelta
from itertools import groupby
from typing import Any

from pyspark.sql import functions as F

from .asof import AsOf, Hindsight, check_unit
from .tables import Tables

SILENCE = timedelta(hours=6)


def collect(
    tables: Tables, unit: str, known: datetime, start: datetime, end: datetime, hindsight: bool
) -> dict[str, Any]:
    check_unit(tables, unit)
    query = AsOf(tables, known, start, end)

    def rows(frame, *order: str) -> list[dict[str, Any]]:
        return [row.asDict(recursive=True) for row in frame.orderBy(*order).collect()]

    answer: dict[str, Any] = {
        "unit": unit,
        "known": known,
        "start": start,
        "end": end,
        "newest_message": query.newest_message(),
        "history": query.history(),
        "declared": rows(query.declared(unit), "event_from"),
        "publications": rows(query.publications(unit), "mrid"),
        "output": rows(query.output(unit), "start_utc"),
    }
    if hindsight:
        later = Hindsight(query)
        answer["hindsight"] = {
            "why_no_output": rows(later.why_no_output(unit), "start_utc"),
            "source_gaps": rows(later.source_gaps(unit), "mrid", "first_missing"),
            "later_changes": rows(later.later_changes(unit), "published_at"),
        }
    return answer


def as_json(answer: dict[str, Any]) -> str:
    def encode(value: Any) -> str:
        if isinstance(value, datetime):
            return value.isoformat() + "Z"
        if isinstance(value, date):
            return value.isoformat()
        raise TypeError(type(value))

    return json.dumps(answer, default=encode, indent=1)


def _t(instant: datetime) -> str:
    return instant.strftime("%d %b %H:%M")


def as_text(answer: dict[str, Any]) -> str:
    unit, known = answer["unit"], answer["known"]
    lines = [
        f"{unit}, known at {known:%Y-%m-%d %H:%M}Z, "
        f"about {_t(answer['start'])}Z to {_t(answer['end'])}Z",
        "",
        "DECLARED AVAILABLE",
    ]
    for row in answer["declared"]:
        normal = "?" if row["normal_mw"] is None else f"{row['normal_mw']:g}"
        lines.append(
            f"  {_t(row['event_from'])} - {_t(row['event_to'])}  "
            f"{row['declared_mw']:g} of {normal} MW  ({len(row['notices'])} notice(s))"
        )
    if not answer["declared"]:
        lines.append("  no declaration in force (this does not mean full capacity)")
    for row in answer["publications"]:
        lines.append(
            f"  - {row['mrid']} rev {row['revision_number']}, published "
            f"{_t(row['published_at'])}Z, {row['cause'] or 'no cause given'}"
            f"\n    raw record: {row['source_file']} #{row['source_row']}"
        )
    newest = answer["newest_message"]
    if newest is None or known - newest > SILENCE:
        lines.append(
            f"  WARNING: the source holds no message at all since "
            f"{'the start' if newest is None else _t(newest) + 'Z'}; a notice may be missing"
        )
    history = answer["history"]
    if not history["covers"]:
        text = f"  WARNING: a notice published before {history['before']:%Y-%m-%d} may be missing"
        if history["event_to"]:
            first, last = (f"{history[k]:%Y-%m-%d %H:%M}Z" for k in ("event_from", "event_to"))
            text += f"; those were fetched only for events from {first} to {last}"
        lines.append(text)
    lines += ["", "METERED OUTPUT PROVABLY PUBLIC AT THAT TIME"]
    lines += _output_lines(answer["output"], "status", "known")
    if "hindsight" in answer:
        later = answer["hindsight"]
        lines += ["", "HINDSIGHT (uses data published after the known time)"]
        lines += _output_lines(later["why_no_output"], "reason", None)
        for gap in later["source_gaps"]:
            lines.append(
                f"  source gap: {gap['mrid']} revisions {gap['first_missing']}"
                f"-{gap['last_missing']} are not in the source"
            )
        for change in later["later_changes"]:
            shift = change["end_shift_minutes"]
            moved = f", end moved {shift:+.0f} min" if shift else ""
            what = ", ".join(change["changed"]) or "nothing"
            lines.append(
                f"  {_t(change['published_at'])}Z  {change['mrid']}  "
                f"{change['status_after']}{moved}  changed: {what}"
            )
    return "\n".join(lines)


def _output_lines(rows: list[dict[str, Any]], label: str, with_value: str | None) -> list[str]:
    """Neighbouring half-hours with the same label on one line."""
    lines = []
    for name, group in groupby(rows, key=lambda row: row[label]):
        block = list(group)
        text = f"  {_t(block[0]['start_utc'])} + {len(block)} half-hour(s): {name}"
        if name == with_value:
            text += "  " + " ".join(f"{row['average_mw']:.0f}" for row in block) + " MW"
        lines.append(text)
    return lines


def audit_text(tables: Tables) -> str:
    audit = tables.read("load_audit").groupBy("dataset")
    columns = ["record_count", "accepted", "quarantined", "duplicates"]
    totals = audit.agg(
        F.count("*").alias("files"),
        *[F.sum(c).alias(c) for c in columns],
        F.min("balanced").alias("balanced"),
    )
    lines = [
        f"{'dataset':<15}{'files':>7}{'records':>11}{'accepted':>11}{'quarant.':>10}{'dupl.':>8}"
    ]
    for row in totals.orderBy("dataset").collect():
        lines.append(
            f"{row['dataset']:<15}{row['files']:>7}{row['record_count']:>11}{row['accepted']:>11}"
            f"{row['quarantined']:>10}{row['duplicates']:>8}  "
            f"{'balanced' if row['balanced'] else 'NOT BALANCED'}"
        )
    reasons = tables.read("quarantine").select("dataset", F.explode("reasons").alias("reason"))
    for row in reasons.groupBy("dataset", "reason").count().orderBy("dataset", "reason").collect():
        lines.append(f"  quarantined in {row['dataset']}: {row['reason']} x {row['count']}")
    return "\n".join(lines)

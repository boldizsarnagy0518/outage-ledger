"""One static page that replays a unit's notices against what it generated.

The page gets rectangles straight from the tables: event time across, known time down. The
script in the page only picks the ones that contain the chosen known time. That is the same
condition as in `AsOf`, and tests/test_answers.py checks that both give the same answer.
tests/test_replay_page.mjs does the same for the sentence at the top of the page.
"""

import json
from datetime import date, datetime
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .asof import check_unit
from .tables import Tables

TEMPLATE = Path(__file__).with_name("replay.html")
PLACEHOLDER = "__LEDGER_DATA__"


def collect(tables: Tables, unit: str, start: datetime, end: datetime) -> dict[str, Any]:
    """Everything about `unit` that touches [start, end), known at any time up to `end`."""
    check_unit(tables, unit)
    about = tables.read("bm_unit").where(F.col("bm_unit") == unit)
    published = tables.read("notice_publication").where(
        (F.col("bm_unit") == unit)
        & (F.col("event_start") < F.lit(end))
        & (F.col("event_end") > F.lit(start))
        & (F.col("known_from") < F.lit(end))
        & F.col("claim_use").isin("declares", "dismissed")
    )
    changes = tables.read("notice_change").select("publication_id", "end_shift_minutes", "changed")
    published = published.join(changes, "publication_id", "left")
    declared = tables.read("declared_availability").where(
        (F.col("bm_unit") == unit)
        & (F.col("event_from") < F.lit(end))
        & (F.col("event_to") > F.lit(start))
        & (F.col("known_from") < F.lit(end))
    )
    metered = tables.read("metered_output").where(
        (F.col("bm_unit") == unit)
        & F.col("is_best")
        & (F.col("start_utc") < F.lit(end))
        & (F.col("end_utc") > F.lit(start))
    )
    return {
        "unit": _rows(about, ["bm_unit", "unit_name", "fuel_type"], "bm_unit")[0],
        "start": start,
        "end": end,
        "publications": _rows(
            published,
            [
                "publication_id",
                "mrid",
                "revision_number",
                "known_from",
                "known_to",
                "event_status",
                "claim_use",
                "event_start",
                "event_end",
                "available_mw",
                "normal_mw",
                "cause",
                "end_shift_minutes",
                "changed",
                "source_file",
                "source_row",
            ],
            *("known_from", "mrid", "publication_seq"),
        ),
        "declared": _rows(
            declared,
            [
                "event_from",
                "event_to",
                "known_from",
                "known_to",
                "declared_mw",
                "normal_mw",
                "publication_ids",
            ],
            *("known_from", "event_from"),
        ),
        "output": _rows(
            metered, ["start_utc", "end_utc", "average_mw", "run_type", "publish_time"], "start_utc"
        ),
    }


def _rows(frame: DataFrame, columns: list[str], *order: str) -> list[dict[str, Any]]:
    return [row.asDict(recursive=True) for row in frame.orderBy(*order).select(*columns).collect()]


def render(data: dict[str, Any]) -> str:
    """Put the data into the page. `<` is escaped, so a notice text cannot end the script tag."""

    def encode(value: Any) -> str:
        if isinstance(value, datetime):
            return value.isoformat() + "Z"
        if isinstance(value, date):
            return value.isoformat()
        raise TypeError(type(value))

    text = json.dumps(data, default=encode, separators=(",", ":")).replace("<", "\\u003c")
    page = TEMPLATE.read_text("utf-8")
    if page.count(PLACEHOLDER) != 1:
        raise RuntimeError("the page template must contain the data placeholder exactly once")
    return page.replace(PLACEHOLDER, text)

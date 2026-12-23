"""Must be true 2 and 3: order and repetition do not matter; a backfill stays in its lane."""

import json

import pytest

import scenario
from conftest import load_all
from raw_files import at, metered, notice
from scenario import ALPHA, ALPHA2, BRAVO
from views import TABLES, content, versions

pytestmark = pytest.mark.spark


def test_loading_twice_writes_nothing(handmade):
    before = versions(handmade)
    load_all(handmade)
    assert versions(handmade) == before, "a repeated load must not even commit"


def test_load_order_does_not_matter(handmade, new_ledger, all_days):
    """Output before notices, days backwards, history last: the same 14 tables."""
    folder, shuffled = new_ledger()
    scenario.handmade(folder)
    shuffled.load_output({all_days[3], all_days[0]})
    shuffled.load_reference()
    shuffled.load_notices({all_days[4]})
    shuffled.load_notices({all_days[2], all_days[0]})
    shuffled.load_output({all_days[1], all_days[2], all_days[4]})
    shuffled.load_notices({all_days[3]})
    shuffled.load_notices({all_days[1]})
    shuffled.load_notices({"history"})
    for table in TABLES:
        assert content(shuffled, table) == content(handmade, table), table


def changed_keys(before: dict[str, int], after: dict[str, int], field: str) -> set[str]:
    """The values of `field` in rows that were added, removed or altered."""
    different = {
        text for text in before.keys() | after.keys() if before.get(text) != after.get(text)
    }
    return {str(json.loads(text).get(field)) for text in different}


def test_backfill_of_one_day(new_ledger, all_days):
    """Late files for one day change that day's notices and units, and nothing else."""
    folder, ledger = new_ledger()
    scenario.handmade(folder)
    load_all(ledger)
    before = {name: content(ledger, name) for name in TABLES}

    # A notice file for 25 October arrives again, now with a revision that was missing before.
    alpha2 = {"assetId": ALPHA2, "affectedUnit": "ALPHA-2"}
    start, end = at("10-25 23:00"), at("10-26 00:40")
    late = notice("DONE", 1, at("10-25 22:00"), start, end, 7.0, **alpha2)
    day = scenario.FIRST.replace(day=25)
    folder.notices(day, [late])
    ledger.load_notices({str(day)})
    after = {name: content(ledger, name) for name in TABLES}

    for table in ("notice_publication", "notice_claim", "notice_change"):
        assert changed_keys(before[table], after[table], "mrid") == {"DONE"}, table
    for table in ("declared_availability", "outage_vs_output"):
        assert changed_keys(before[table], after[table], "bm_unit") == {ALPHA2}, table
    for table in ("metered_output", "bronze_b1610", "bm_unit", "quarantine", "revision_gap"):
        assert before[table] == after[table], table

    # A newer settlement run for 24 October arrives.
    before, versions_before = after, versions(ledger)
    day = scenario.FIRST.replace(day=24)
    newer = [metered(ALPHA, day, 20, 44.0, settlementRunType="R2")]
    folder.output(day, newer, batch="b")
    ledger.load_output({str(day)})
    after = {name: content(ledger, name) for name in TABLES}
    for table in ("metered_output", "outage_vs_output"):
        assert changed_keys(before[table], after[table], "settlement_date") == {str(day)}, table
        assert changed_keys(before[table], after[table], "bm_unit") == {ALPHA}, table
    untouched = {t for t, v in versions(ledger).items() if v == versions_before[t]}
    assert {"declared_availability", "notice_publication", "bronze_remit"} <= untouched

    # Step by step or all at once: the same tables.
    _, fresh = new_ledger(raw=ledger.settings.raw)
    load_all(fresh)
    for table in TABLES:
        assert content(fresh, table) == after[table], table


def test_one_revision_can_move_a_claim_to_another_unit(new_ledger, all_days):
    """The unit that loses the claim must be refreshed too."""
    folder, ledger = new_ledger()
    day = scenario.FIRST
    first = notice("MOVE", 1, at("10-23 09:00"), at("10-24 00:00"), at("10-24 06:00"), 5.0)
    moved = first | {"revisionNumber": 2, "publishTime": "2026-10-24T01:00:00Z"}
    moved |= {"assetId": "T_ALPHA-1", "affectedUnit": "ALPHA-1", "eventStatus": "Dismissed"}
    folder.notices(day, [first])
    ledger.load_reference()
    ledger.load_notices()
    folder.notices(day.replace(day=24), [moved])
    ledger.load_notices({"2026-10-24"})
    rows = ledger.tables.read("declared_availability").collect()
    assert [(r["bm_unit"], str(r["known_to"])) for r in rows] == [(ALPHA, "2026-10-24 01:00:00")]
    assert BRAVO not in {r["bm_unit"] for r in rows}

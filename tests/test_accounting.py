"""Must be true 5 and 7: nothing is dropped in silence, and every file adds up."""

import pytest
from pyspark.sql import functions as F

import scenario
from outage_ledger.pipeline import AccountingError
from raw_files import metered
from scenario import ALPHA, BRAVO, FIRST
from views import rows

pytestmark = pytest.mark.spark


def test_every_reason_is_reported(handmade):
    found = rows(handmade.tables.read("quarantine"), "reasons", "request_day")
    assert sorted(reasons[0] for reasons, _ in found) == sorted(scenario.bad_notices())
    assert all(len(reasons) == 1 for reasons, _ in found)
    assert {str(day) for _, day in found} == {"2026-10-24"}


def test_files_add_up(handmade):
    audit = handmade.tables.read("load_audit").collect()
    assert len(audit) == 11 and all(r["balanced"] for r in audit)
    for r in audit:
        assert r["record_count"] == r["accepted"] + r["quarantined"] + r["duplicates"]
    totals = {k: sum(r[k] for r in audit) for k in ("record_count", "quarantined", "duplicates")}
    in_files = sum(
        e.meta["record_count"]
        for dataset in ("remit_day", "remit_history", "b1610_day")
        for e in handmade.store.entries(dataset)
    )
    assert totals == {"record_count": in_files, "quarantined": 10, "duplicates": 2}
    kept = rows(handmade.tables.read("duplicate_record"), "source_file", "kept_source_file")
    assert ("2026-10-25" in kept[0][0], "2026-10-24" in kept[0][1]) == (True, True)


def test_every_accepted_notice_has_a_label(handmade):
    labels = dict(
        rows(handmade.tables.read("notice_publication"), "mrid", "claim_use"),
    )
    expected = {
        "INFO": "not_unavailability",
        "DEMAND": "not_production",
        "NOWHERE": "no_unit",
        "TWINS": "no_unit",
        "BELOW": "negative_available",
        "POINT": "zero_length_event",
        "SPACES": "declares",
        "GRIDNAME": "declares",
    }
    assert {k: labels[k] for k in expected} == expected
    mapped = {
        r[0]: r[1:]
        for r in rows(handmade.tables.read("notice_publication"), "mrid", "unit_mapping", "bm_unit")
    }
    assert mapped["TWINS"] == ("ambiguous", None)
    assert mapped["SPACES"] == ("asset_id", "T_ALPHA-2")
    assert mapped["GRIDNAME"] == ("affected_unit_grid", "T_ALPHA-2")


def test_bad_output_records(new_ledger):
    folder, ledger = new_ledger()
    good = metered(ALPHA, FIRST, 1, 10.0)
    broken = {
        "not_an_object": 7,
        "missing_bm_unit": good | {"bmUnit": " "},
        "bad_settlement_date": good | {"settlementDate": "23/10/2026"},
        "settlement_date_outside_request": metered(ALPHA, FIRST.replace(day=24), 1, 1.0),
        "bad_settlement_period": good | {"settlementPeriod": "1"},
        "period_out_of_range": good | {"settlementPeriod": 0},
        "half_hour_end_mismatch": good | {"halfHourEndTime": "2026-10-23T00:30:00"},
        "unknown_run_type": good | {"settlementRunType": "XX"},
        "bad_publish_time": good | {"publishTime": "yesterday"},
        "bad_quantity": good | {"quantity": None},
    }
    clash = [metered(BRAVO, FIRST, 2, 1.0), metered(BRAVO, FIRST, 2, 2.0)]
    params = {"settlementDateFrom": str(FIRST), "bmUnit": [ALPHA]}
    folder.put("b1610_day", f"{FIRST}_a", [good, *broken.values(), *clash, good], params)
    ledger.load_output()
    found = ledger.tables.read("quarantine").orderBy("source_row").collect()
    expected = [[name] for name in broken] + [["conflicting_quantity"]] * 2
    assert [r["reasons"] for r in found] == expected
    assert [r["source_row"] for r in found] == list(range(1, 13))
    assert ledger.tables.read("metered_output").count() == 1
    assert ledger.tables.read("duplicate_record").count() == 1


def test_a_lost_record_stops_the_load(new_ledger):
    """The count in the sidecar was made at download, so losing a row later is noticed."""
    folder, ledger = new_ledger()
    folder.output(FIRST, [metered(ALPHA, FIRST, p, 1.0) for p in (1, 2, 3)])
    ledger.load_output()
    bronze = ledger.tables.read("bronze_b1610").where(F.col("source_row") != 2)
    path = ledger.tables.path("bronze_b1610")
    bronze.write.format("delta").mode("overwrite").save(path)
    with pytest.raises(AccountingError):
        ledger._audit("b1610", "metered_output")

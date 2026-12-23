"""Small hand-written cases for the reference implementation. Expected values come from RULES.md."""

from __future__ import annotations

import gzip
import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest

from oracle.ledger import UNAVAILABILITY, load, period_start, periods_in_day

UNITS = [
    {"elexonBmUnit": "T_AAA-1", "nationalGridBmUnit": "AAA-1"},
    {"elexonBmUnit": "T_BBB-1", "nationalGridBmUnit": "BBB-1"},
    {"elexonBmUnit": "T_TWIN-1", "nationalGridBmUnit": "TWIN"},
    {"elexonBmUnit": "T_TWIN-2", "nationalGridBmUnit": "TWIN"},
    {"elexonBmUnit": None, "nationalGridBmUnit": "GRIDONLY"},
]


def at(text: str) -> datetime:
    """'10-01 06:30' in 2026, UTC."""
    return datetime.strptime("2026-" + text, "%Y-%m-%d %H:%M").replace(tzinfo=UTC)


def z(text: str) -> str:
    return at(text).strftime("%Y-%m-%dT%H:%M:%SZ")


class Raw:
    """Writes raw files the way section 1 describes them."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.write("bm_units", "all", UNITS)

    def write(self, dataset: str, key: str, records: list, params: dict | None = None) -> str:
        folder = self.root / dataset / key
        folder.mkdir(parents=True, exist_ok=True)
        stamp = f"20261223T0000{len(list(folder.glob('*.gz'))):02d}000000Z"
        body = {"data": records} if dataset == "remit_history" else records
        (folder / f"{stamp}.json.gz").write_bytes(gzip.compress(json.dumps(body).encode()))
        meta = {
            "dataset": dataset,
            "request_key": key,
            "params": params or {},
            "fetched_at": stamp,
            "record_count": len(records),
        }
        (folder / f"{stamp}.meta.json").write_text(json.dumps(meta), encoding="utf-8")
        return f"{dataset}/{key}/{stamp}.json.gz"

    def remit(self, day: str, *records: object) -> str:
        return self.write("remit_day", day, list(records))

    def output(self, day: str, *records: object, part: str = "a") -> str:
        return self.write("b1610_day", f"{day}-{part}", list(records), {"settlementDateFrom": day})


@pytest.fixture
def raw(tmp_path: Path) -> Raw:
    return Raw(tmp_path)


def notice(mrid: str = "N1", revision: object = 1, published: str = "10-01 06:00", **other) -> dict:
    record = {
        "mrid": mrid,
        "revisionNumber": revision,
        "publishTime": z(published),
        "messageType": UNAVAILABILITY,
        "eventType": "Production unavailability",
        "assetId": "T_AAA-1",
        "affectedUnit": "AAA-1",
        "normalCapacity": 400.0,
        "availableCapacity": 100.0,
        "eventStatus": "Active",
        "eventStartTime": z("10-01 08:00"),
        "eventEndTime": z("10-01 20:00"),
    }
    return record | other


def segment(start: str, end: str, capacity: object) -> dict:
    return {"startTime": z(start), "endTime": z(end), "capacity": capacity}


def metered(day: str = "2026-10-01", period: int = 20, quantity: object = 50.0, **other) -> dict:
    end = period_start(date.fromisoformat(day), period + 1)
    record = {
        "bmUnit": "T_AAA-1",
        "settlementDate": day,
        "settlementPeriod": period,
        "halfHourEndTime": end.strftime("%Y-%m-%dT%H:%M:%S"),
        "settlementRunType": "II",
        "publishTime": "2026-10-08T12:00:00Z",
        "quantity": quantity,
    }
    return record | other


# ---------------------------------------------------------------- settlement calendar


def test_days_with_46_48_and_50_periods() -> None:
    assert periods_in_day(date(2026, 3, 29)) == 46
    assert periods_in_day(date(2026, 10, 1)) == 48
    assert periods_in_day(date(2026, 10, 25)) == 50


def test_period_start_is_elapsed_time_from_local_midnight() -> None:
    assert period_start(date(2026, 10, 1), 1) == at("09-30 23:00")  # summer time
    assert period_start(date(2026, 1, 15), 1) == at("01-15 00:00")  # winter time
    assert period_start(date(2026, 3, 29), 3) == at("03-29 01:00")  # 02:00 local, 01:00 is skipped
    assert period_start(date(2026, 3, 29), 46) == at("03-29 22:30")
    assert period_start(date(2026, 10, 25), 5) == at("10-25 01:00")  # 01:00 local, second time
    assert period_start(date(2026, 10, 25), 50) == at("10-25 23:30")


# ---------------------------------------------------------------- accounting


def test_midnight_message_in_two_files_is_accepted_once(raw: Raw) -> None:
    midnight = notice(published="10-02 00:00")
    first = raw.remit("2026-10-01", midnight)
    second = raw.remit("2026-10-02", midnight | {"id": 7, "createdTime": None})
    ledger = load(raw.root)
    assert ledger.dispositions[(first, 0)] == ("accepted", ())
    assert ledger.dispositions[(second, 0)] == ("duplicate", ())
    assert len(ledger.publications) == 1
    assert ledger.audit()[second] == {
        "record_count": 1, "accepted": 0, "quarantined": 0, "duplicate": 1,
    }  # fmt: skip


def test_every_reason_is_given_and_counts_add_up(raw: Raw) -> None:
    name = raw.remit(
        "2026-10-01",
        "text",
        notice(mrid=" ", revision=0, published="10-03 00:00", eventStatus="Open"),
        notice(eventStartTime="2026-10-01T08:00:00", availableCapacity=None),
        notice(
            eventEndTime=z("10-01 07:00"),
            outageProfile=[segment("10-01 09:00", "10-01 08:00", 1)],
        ),
        notice(messageType="OtherMarketInformation", eventStartTime=None, availableCapacity=None),
        notice(revision="9"),
    )
    ledger = load(raw.root)
    assert [ledger.dispositions[(name, row)] for row in range(6)] == [
        ("quarantined", ("not_an_object",)),
        ("quarantined", ("bad_revision_number", "missing_mrid", "publish_time_outside_request",
                         "unknown_event_status")),
        ("quarantined", ("bad_capacity", "bad_event_time")),
        ("quarantined", ("bad_outage_profile", "event_end_before_start")),
        ("accepted", ()),
        ("accepted", ()),
    ]  # fmt: skip
    counts = ledger.audit()[name]
    assert counts == {"record_count": 6, "accepted": 2, "quarantined": 4, "duplicate": 0}


def test_history_is_one_family_with_the_day_files(raw: Raw) -> None:
    day = raw.remit("2026-10-01", notice())
    old = raw.write("remit_history", "x", [notice(), notice(revision=2, published="09-01 00:00")])
    ledger = load(raw.root)
    assert ledger.dispositions[(day, 0)] == ("accepted", ())
    assert ledger.dispositions[(old, 0)] == ("duplicate", ())
    assert ledger.dispositions[(old, 1)] == ("accepted", ())  # no request window for history
    assert len(load(raw.root, include_history=False).publications) == 1


# ---------------------------------------------------------------- order of publications


def test_dismissal_ends_the_claim_but_not_the_past(raw: Raw) -> None:
    raw.remit(
        "2026-10-01",
        notice(),
        notice(revision=2, published="10-01 12:00", eventStatus="Dismissed"),
    )
    ledger = load(raw.root)
    assert [p["claim_use"] for p in ledger.publications] == ["declares", "dismissed"]
    whole_event = [(at("10-01 08:00"), at("10-01 20:00"), 100.0, ("N1",))]
    day = (at("10-01 00:00"), at("10-02 00:00"))
    assert ledger.as_of("T_AAA-1", at("10-01 05:59"), *day) == []
    assert ledger.as_of("T_AAA-1", at("10-01 06:00"), *day) == whole_event
    assert ledger.as_of("T_AAA-1", at("10-01 11:59"), *day) == whole_event
    assert ledger.as_of("T_AAA-1", at("10-01 12:00"), *day) == []


def test_tie_in_publish_time_the_earlier_one_is_never_in_force(raw: Raw) -> None:
    raw.remit("2026-10-01", notice(revision=2, availableCapacity=20.0), notice(revision=1))
    ledger = load(raw.root)
    first, second = ledger.publications
    assert (first["revision_number"], second["revision_number"]) == (1, 2)
    assert first["known_from"] == first["known_to"] == second["known_from"]
    asked = (at("10-01 09:00"), at("10-01 10:00"))
    assert ledger.as_of("T_AAA-1", at("10-01 06:00"), *asked) == [(*asked, 20.0, ("N1",))]


def test_falling_revision_number_publish_order_wins(raw: Raw) -> None:
    raw.remit(
        "2026-10-01",
        notice(revision=5, published="10-01 07:00", availableCapacity=50.0),
        notice(revision=6, published="10-01 06:00", availableCapacity=60.0),
        notice(revision=9, published="10-01 07:30", availableCapacity=90.0),
    )
    ledger = load(raw.root)
    fields = ("revision_number", "publication_seq", "revision_out_of_order")
    found = [tuple(p[f] for f in fields) for p in ledger.publications]
    assert found == [(6, 1, False), (5, 2, True), (9, 3, False)]
    asked = (at("10-01 09:00"), at("10-01 10:00"))
    assert ledger.as_of("T_AAA-1", at("10-01 07:10"), *asked)[0][2] == 50.0
    # Known revisions are 5, 6 and 9: 1 to 4 lead, 7 and 8 lie between 6 and 9.
    gaps = ledger.gaps()
    assert {(g[1], g[2]) for g in gaps} == {
        (1, "leading"), (2, "leading"), (3, "leading"), (4, "leading"),
        (7, "internal"), (8, "internal"),
    }  # fmt: skip
    assert ("N1", 4, "leading", None, at("10-01 07:00")) in gaps
    assert ("N1", 7, "internal", at("10-01 06:00"), at("10-01 07:30")) in gaps


def test_one_mrid_for_two_units_is_two_notices(raw: Raw) -> None:
    raw.remit(
        "2026-10-01",
        notice(assetId="T_AAA-1", availableCapacity=10.0),
        notice(assetId="T_BBB-1", availableCapacity=20.0),
        notice(revision=3, assetId="T_BBB-1", published="10-01 07:00", eventStatus="Dismissed"),
        notice(revision=2, assetId=" ", affectedUnit="AAA-1", published="10-01 07:00"),
    )
    ledger = load(raw.root)
    rows = [(p["unit_name"], p["publication_seq"], p["revision_number"], p["known_to"])
            for p in ledger.publications]  # fmt: skip
    assert rows == [
        ("AAA-1", 1, 2, None),
        ("T_AAA-1", 1, 1, None),
        ("T_BBB-1", 1, 1, at("10-01 07:00")),
        ("T_BBB-1", 2, 3, None),
    ]
    asked = (at("10-01 09:00"), at("10-01 10:00"))
    assert ledger.as_of("T_AAA-1", at("10-01 06:00"), *asked) == [(*asked, 10.0, ("N1",))]
    assert ledger.as_of("T_BBB-1", at("10-01 06:00"), *asked) == [(*asked, 20.0, ("N1",))]
    # Dismissed for one unit only; the other unit has two notices with one mrid, named once.
    assert ledger.as_of("T_AAA-1", at("10-01 07:00"), *asked) == [(*asked, 10.0, ("N1",))]
    assert ledger.as_of("T_BBB-1", at("10-01 07:00"), *asked) == []
    assert ledger.gaps() == set()  # revisions 1, 2 and 3 are all seen, though not for each unit


def test_spaces_around_ids_do_not_matter(raw: Raw) -> None:
    name = raw.remit(
        "2026-10-01",
        notice(assetId=" T_AAA-1 "),
        notice(mrid="N1 ", affectedUnit=" AAA-1"),
        notice(revision=2, published="10-01 07:00", eventStatus="Dismissed"),
    )
    ledger = load(raw.root)
    assert [ledger.dispositions[(name, row)][0] for row in range(3)] == [
        "accepted", "duplicate", "accepted",
    ]  # fmt: skip
    assert [(p["mrid"], p["unit_name"], p["bm_unit"], p["publication_seq"])
            for p in ledger.publications] == [("N1", "T_AAA-1", "T_AAA-1", 1),
                                              ("N1", "T_AAA-1", "T_AAA-1", 2)]  # fmt: skip


def test_created_time_breaks_a_tie_before_the_file_position(raw: Raw) -> None:
    raw.remit(
        "2026-10-01",
        notice(createdTime=z("10-01 05:59"), availableCapacity=3.0),
        notice(createdTime=z("10-01 05:58"), availableCapacity=2.0),
        notice(createdTime=None, availableCapacity=1.0),
    )
    ledger = load(raw.root)
    assert [p["source_row"] for p in ledger.publications] == [2, 1, 0]
    asked = (at("10-01 09:00"), at("10-01 10:00"))
    assert ledger.as_of("T_AAA-1", at("10-01 06:00"), *asked)[0][2] == 3.0


def test_newest_message_is_of_any_notice_at_or_before_t(raw: Raw) -> None:
    raw.remit(
        "2026-10-01",
        notice(),
        notice("N2", published="10-01 07:00", messageType="OtherMarketInformation"),
        notice("N3", published="10-01 08:00", eventStatus="?"),  # quarantined: not a publication
    )
    ledger = load(raw.root)
    assert ledger.newest_message(at("10-01 05:59")) is None
    assert ledger.newest_message(at("10-01 06:59")) == at("10-01 06:00")
    assert ledger.newest_message(at("10-01 07:00")) == at("10-01 07:00")
    assert ledger.newest_message(at("10-02 00:00")) == at("10-01 07:00")


# ---------------------------------------------------------------- claims


def test_unit_mapping_and_claim_use(raw: Raw) -> None:
    raw.remit(
        "2026-10-01",
        notice("a", assetId="T_BBB-1", affectedUnit="AAA-1"),
        notice("b", assetId="?", affectedUnit="AAA-1"),
        notice("c", assetId="?", affectedUnit="T_AAA-1"),
        notice("d", assetId="AAA-1", affectedUnit="?"),
        notice("e", assetId="AAA-1", affectedUnit="TWIN"),
        notice("f", assetId=None, affectedUnit="GRIDONLY"),
        notice("g", availableCapacity=-1.0),
        notice("h", eventEndTime=z("10-01 08:00")),
        notice("i", eventType="Consumption unavailability"),
        notice("j", messageType="OtherMarketInformation"),
        notice("k", outageProfile=[segment("10-01 09:00", "10-01 10:00", -1.0)]),
        notice("l", outageProfile=[segment("10-01 09:00", "10-01 09:00", -1.0)]),
    )
    found = {p["mrid"]: (p["bm_unit"], p["unit_mapping"], p["claim_use"])
             for p in load(raw.root).publications}  # fmt: skip
    assert found == {
        "a": ("T_BBB-1", "asset_id", "declares"),
        "b": ("T_AAA-1", "affected_unit_grid", "declares"),
        "c": ("T_AAA-1", "affected_unit_elexon", "declares"),
        "d": ("T_AAA-1", "asset_id_grid", "declares"),
        "e": (None, "ambiguous", "no_unit"),
        "f": (None, "unmapped", "no_unit"),
        "g": ("T_AAA-1", "asset_id", "negative_available"),
        "h": ("T_AAA-1", "asset_id", "zero_length_event"),
        "i": ("T_AAA-1", "asset_id", "not_production"),
        "j": ("T_AAA-1", "asset_id", "not_unavailability"),
        "k": ("T_AAA-1", "asset_id", "negative_available"),
        "l": ("T_AAA-1", "asset_id", "declares"),  # a segment with start = end is ignored
    }


def test_overlapping_profile_segments_take_the_lowest(raw: Raw) -> None:
    profile = [
        segment("10-01 06:00", "10-01 10:00", 300.0),  # starts before the event: cut to 08:00
        segment("10-01 09:00", "10-01 12:00", 200.0),  # overlaps the first from 09:00 to 10:00
        segment("10-01 12:00", "10-01 13:00", 200.0),  # touches, equal MW: merged
        segment("10-01 14:00", "10-01 14:00", 0.0),  # start = end: ignored
        segment("10-01 21:00", "10-01 22:00", 0.0),  # after the event: gone
    ]
    name = raw.remit("2026-10-01", notice(outageProfile=profile))
    assert load(raw.root).segments(name, 0) == [
        (at("10-01 08:00"), at("10-01 09:00"), 300.0),
        (at("10-01 09:00"), at("10-01 13:00"), 200.0),
        (at("10-01 13:00"), at("10-01 20:00"), 100.0),  # not covered: availableCapacity
    ]


def test_overlapping_notices_lowest_mw_and_all_names(raw: Raw) -> None:
    raw.remit(
        "2026-10-01",
        notice("N1"),
        notice("N2", availableCapacity=30.0, eventStartTime=z("10-01 10:00"),
               eventEndTime=z("10-01 12:00")),
        notice("N3", availableCapacity=100.0, eventStartTime=z("10-01 20:00"),
               eventEndTime=z("10-01 21:00")),
    )  # fmt: skip
    ledger = load(raw.root)
    assert ledger.as_of("T_AAA-1", at("10-01 06:00"), at("10-01 09:00"), at("10-01 20:30")) == [
        (at("10-01 09:00"), at("10-01 10:00"), 100.0, ("N1",)),
        (at("10-01 10:00"), at("10-01 12:00"), 30.0, ("N1", "N2")),
        (at("10-01 12:00"), at("10-01 20:00"), 100.0, ("N1",)),
        (at("10-01 20:00"), at("10-01 20:30"), 100.0, ("N3",)),
    ]
    assert ledger.as_of("T_BBB-1", at("10-01 06:00"), at("10-01 09:00"), at("10-01 20:30")) == []


# ---------------------------------------------------------------- metered output


def test_output_checks(raw: Raw) -> None:
    name = raw.output(
        "2026-10-01",
        metered(),
        metered(period=49),
        metered(halfHourEndTime="2026-10-01T10:00:00"),  # local time instead of UTC
        metered(day="2026-10-02"),
        metered(settlementRunType="XX", publishTime="yesterday", quantity="5"),
        metered(settlementDate="01/10/2026", settlementPeriod=1.5, bmUnit=""),
        metered(publishTime=None),
    )
    ledger = load(raw.root)
    assert [ledger.dispositions[(name, row)][1] for row in range(7)] == [
        (),
        ("period_out_of_range",),
        ("half_hour_end_mismatch",),
        ("settlement_date_outside_request",),
        ("bad_publish_time", "bad_quantity", "unknown_run_type"),
        ("bad_settlement_date", "bad_settlement_period", "missing_bm_unit"),
        (),
    ]


def test_periods_47_to_50_are_good_only_on_the_long_day(raw: Raw) -> None:
    long_day = raw.output("2026-10-25", metered("2026-10-25", 50), metered("2026-10-25", 51))
    short_day = raw.output("2026-03-29", metered("2026-03-29", 46), metered("2026-03-29", 47))
    ledger = load(raw.root)
    for name in (long_day, short_day):
        assert ledger.dispositions[(name, 0)] == ("accepted", ())
        assert ledger.dispositions[(name, 1)] == ("quarantined", ("period_out_of_range",))


def test_conflicting_quantities_are_all_quarantined(raw: Raw) -> None:
    first = raw.output("2026-10-01", metered(quantity=50.0), metered(period=21), metered(period=21))
    second = raw.output("2026-10-01", metered(quantity=51.0), metered(quantity=50.0), part="b")
    ledger = load(raw.root)
    conflict = ("quarantined", ("conflicting_quantity",))
    assert ledger.dispositions == {
        (first, 0): conflict,
        (first, 1): ("accepted", ()),
        (first, 2): ("duplicate", ()),
        (second, 0): conflict,
        (second, 1): conflict,
    }
    assert ledger.best_output("T_AAA-1", date(2026, 10, 1), 20) is None


def test_best_value_and_value_as_of(raw: Raw) -> None:
    raw.output(
        "2026-10-01",
        metered(quantity=1.0),
        metered(quantity=2.0, settlementRunType="SF", publishTime="2026-10-27T12:00:00Z"),
        metered(quantity=3.0, settlementRunType="SF", publishTime=None),
        metered(quantity=4.0, settlementRunType="R1", publishTime=None),
    )
    ledger = load(raw.root)
    key = ("T_AAA-1", date(2026, 10, 1), 20)
    assert ledger.best_output(*key) == (4.0, "R1", None)
    assert ledger.output_as_of(*key, at("10-08 11:59")) is None
    assert ledger.output_as_of(*key, at("10-08 12:00")) == (1.0, "II", at("10-08 12:00"))
    assert ledger.output_as_of(*key, at("11-30 00:00")) == (2.0, "SF", at("10-27 12:00"))


# ---------------------------------------------------------------- notice against output


def test_compare_views_and_labels(raw: Raw) -> None:
    raw.remit(
        "2026-10-01",
        notice(published="10-01 08:10", eventStartTime=z("10-01 08:00"),
               eventEndTime=z("10-01 10:15"), availableCapacity=100.0),
        notice(revision=2, published="10-01 09:10", eventStartTime=z("10-01 08:00"),
               eventEndTime=z("10-01 10:15"), availableCapacity=60.0),
    )  # fmt: skip
    # 1 October is summer time: period p starts at 23:00 UTC + (p - 1) half-hours.
    raw.output(
        "2026-10-01",
        metered(period=19, quantity=40.0),  # 08:00, notice came at 08:10
        metered(period=20, quantity=52.0),  # 08:30, 104 MW = 100 + 1% of 400
        metered(period=21, quantity=52.1),  # 09:00, 104.2 MW
        metered(period=23, quantity=99.0),  # 10:00, covered for 15 minutes
    )
    ledger = load(raw.root)
    latest = at("10-02 00:00")
    rows = {p: ledger.compare("T_AAA-1", date(2026, 10, 1), p, latest) for p in range(18, 25)}
    assert rows[18] is None and rows[24] is None
    assert {p: rows[p]["comparison"] for p in range(19, 24)} == {
        19: "not_declared_at_start",
        20: "within_declared",
        21: "above_declared",
        22: "no_output",
        23: "partly_covered",
    }
    assert rows[21] == {
        "day_ahead_mw": None, "day_ahead_seconds": 0,
        "at_start_mw": 100.0, "at_start_seconds": 1800,
        "latest_mw": 60.0, "latest_seconds": 1800,
        "actual_mw": 104.2, "tolerance_mw": 4.0, "comparison": "above_declared",
    }  # fmt: skip
    assert rows[23]["at_start_seconds"] == 900 and rows[23]["at_start_mw"] == 60.0


def test_compare_difference_below_a_millionth_is_equal(raw: Raw) -> None:
    raw.remit("2026-10-01", notice(normalCapacity=None))
    raw.output(
        "2026-10-01",
        metered(period=21, quantity=50.5000004),  # 101.0000008 MW against 100 + 1
        metered(period=22, quantity=50.5000005),  # 101.000001 MW
    )
    ledger = load(raw.root)
    rows = [ledger.compare("T_AAA-1", date(2026, 10, 1), p, at("10-02 00:00")) for p in (21, 22)]
    assert [r["comparison"] for r in rows] == ["within_declared", "above_declared"]
    assert rows[0]["tolerance_mw"] == 1.0


def test_compare_mean_is_weighted_by_covered_seconds(raw: Raw) -> None:
    profile = [
        segment("10-01 09:00", "10-01 09:10", 40.0),
        segment("10-01 09:10", "10-01 09:30", 10.0),
    ]
    raw.remit("2026-10-01", notice(outageProfile=profile))
    row = load(raw.root).compare("T_AAA-1", date(2026, 10, 1), 21, at("10-02 00:00"))
    assert row["at_start_mw"] == 20.0  # (40 x 10 min + 10 x 20 min) / 30 min
    assert row["at_start_seconds"] == 1800


def test_nothing_published_after_t_changes_the_answer(raw: Raw) -> None:
    raw.remit("2026-10-01", notice(), notice("N2", published="10-01 07:00", availableCapacity=70.0))
    asked = (at("10-01 00:00"), at("10-03 00:00"))
    known = at("10-01 07:30")
    before = load(raw.root).as_of("T_AAA-1", known, *asked)
    raw.remit(
        "2026-10-02",
        notice(revision=2, published="10-02 01:00", eventStatus="Dismissed"),
        notice("N2", revision=2, published="10-02 01:00", availableCapacity=0.0),
        notice("N3", published="10-02 02:00", availableCapacity=0.0),
    )
    ledger = load(raw.root)
    assert ledger.as_of("T_AAA-1", known, *asked) == before
    assert ledger.as_of("T_AAA-1", known + timedelta(days=1), *asked) != before

"""Must be true 1: a query as of T never uses anything published after T."""

import json

import pytest

import scenario
from conftest import load_all
from outage_ledger.asof import AsOf, Hindsight, OutsideLoadedPeriod
from outage_ledger.raw_store import RawStore
from raw_files import RawFolder, at, z
from scenario import ALPHA, ALPHA2, BRAVO
from views import declared, naive

pytestmark = pytest.mark.spark


def copy_without_the_future(source: RawStore, target: RawFolder, known: str) -> int:
    """The same files, as if nothing published after `known` had ever been written."""
    removed = 0
    for dataset in ("remit_day", "remit_history", "remit_by_event", "b1610_day"):
        for entry in source.entries(dataset):
            kept = [
                r
                for r in entry.records()
                if not isinstance(r, dict) or (r.get("publishTime") or "") <= known
            ]
            removed += len(entry.records()) - len(kept)
            target.put(dataset, entry.request_key, kept, entry.meta["params"])
    return removed


@pytest.mark.parametrize("known", ["10-24 07:13", "10-26 13:00"])
def test_answers_do_not_change_when_the_future_is_deleted(random_world, new_ledger, known):
    folder, past = new_ledger()
    moment = at(known)
    assert copy_without_the_future(random_world.store, folder, z(moment)) > 50
    load_all(past)

    span = (at("10-22 00:00"), at("10-31 00:00"))
    full, cut = declared(random_world, moment, *span), declared(past, moment, *span)
    assert full == cut
    assert len(full) == 3, "the comparison should not be about nothing"

    window = (naive(at("10-23 00:00")), naive(at("10-25 00:00")))
    for unit in (ALPHA, BRAVO):
        answers = [
            [
                json.dumps(r.asDict(), default=str)
                for r in q.output(unit).orderBy("start_utc").collect()
            ]
            for q in (
                AsOf(random_world.tables, naive(moment), *window),
                AsOf(past.tables, naive(moment), *window),
            )
        ]
        assert answers[0] == answers[1]
    messages = [
        AsOf(w.tables, naive(moment), *window).newest_message() for w in (random_world, past)
    ]
    assert messages[0] == messages[1] <= naive(moment)
    beyond = (naive(at("10-27 00:00")), naive(at("10-29 00:00")))
    history = [AsOf(w.tables, naive(moment), *beyond).history() for w in (random_world, past)]
    assert history[0] == history[1] and not history[0]["covers"]


def test_a_moving_outage_seen_at_each_revision(handmade):
    """MW and the notices behind it. Two steps with the same MW but other notices stay apart."""
    moving, both, overlap = ("MOVING",), ("MOVING", "OVERLAP"), ("OVERLAP",)

    def seen(known: str):
        answer = declared(handmade, at(known), at("10-24 05:00"), at("10-24 22:00"), ALPHA)
        steps = answer.get(ALPHA, [])
        return [(f"{a:%H:%M}", f"{b:%H:%M}", mw, notices) for a, b, mw, notices in steps]

    assert seen("10-23 08:59") == []
    assert seen("10-23 09:00") == [("06:00", "18:00", 100.0, moving)], "public from that second on"
    assert seen("10-24 04:59") == [
        ("06:00", "10:00", 100.0, moving),
        ("10:00", "18:00", 80.0, both),
        ("18:00", "22:00", 80.0, overlap),
    ]
    assert seen("10-24 05:00")[1:] == [
        ("10:00", "20:00", 80.0, both),
        ("20:00", "22:00", 80.0, overlap),
    ]
    assert seen("10-24 12:30") == [
        ("06:00", "10:00", 50.0, moving),
        ("10:00", "14:15", 50.0, both),
        ("14:15", "22:00", 80.0, overlap),
    ]
    # Dismissed at 15:00: gone from then on, and only from then on.
    assert seen("10-24 14:59") == seen("10-24 12:30")
    assert seen("10-24 15:00") == [("10:00", "22:00", 80.0, overlap)]


def test_as_of_answers_carry_no_trace_of_later_publications(handmade):
    # Half an hour before the next revision, so even a small leak would show.
    query = AsOf(
        handmade.tables, *map(naive, (at("10-24 04:30"), at("10-24 06:00"), at("10-24 09:00")))
    )
    published = [row["published_at"] for row in query.publications(ALPHA).collect()]
    assert published == [naive(at("10-23 09:00"))]
    names = set(query.declared(ALPHA).columns) | set(query.publications(ALPHA).columns)
    names |= set(query.output(ALPHA).columns)
    assert not names & {"known_to", "is_best", "publication_seq", "revision_out_of_order"}
    # The same question in hindsight does see what came next.
    later = Hindsight(query).later_changes(ALPHA).orderBy("published_at").collect()
    assert [row["status_after"] for row in later] == ["Active", "Active", "Dismissed"]
    assert [row["end_shift_minutes"] for row in later] == [120, -345, 0]


def test_output_counts_only_when_provably_public(handmade):
    times = [naive(at(t)) for t in ("10-26 11:00", "10-23 10:00", "10-23 12:30")]
    query = AsOf(handmade.tables, *times)
    found = query.output(ALPHA).orderBy("start_utc").collect()
    assert [r["average_mw"] for r in found] == [60.0, None, None, None, None]
    assert [r["status"] for r in found] == ["known"] + ["not_provable"] * 4
    # Why the others are missing is hindsight: at T nobody could tell these cases apart.
    why = Hindsight(query).why_no_output(ALPHA).orderBy("start_utc").collect()
    assert [r["reason"] for r in why] == [
        "known",
        "later_run_only",
        "publish_time_unknown",
        "not_yet_published",
        "no_record",
    ]


def test_missing_revision_is_visible_only_in_hindsight(handmade):
    ask = [naive(at(t)) for t in ("10-24 07:00", "10-25 00:00", "10-26 00:00")]
    query = AsOf(handmade.tables, *ask)
    assert [r["declared_mw"] for r in query.declared(BRAVO).collect()] == [300.0]
    gaps = Hindsight(query).source_gaps(BRAVO).collect()
    assert [(g["mrid"], g["first_missing"], g["last_missing"]) for g in gaps] == [("GAP", 2, 2)]


def test_refuses_times_it_cannot_answer_for(handmade, new_ledger):
    span = (naive(at("10-24 00:00")), naive(at("10-25 00:00")))
    for outside in ("10-22 23:59", "10-28 00:01"):
        with pytest.raises(OutsideLoadedPeriod):
            AsOf(handmade.tables, naive(at(outside)), *span)
    # A missing day ends the loaded period, even if later days are there.
    folder, holed = new_ledger()
    scenario.handmade(folder)
    holed.load_reference()
    holed.load_notices({"2026-10-23", "2026-10-24", "2026-10-26"})
    AsOf(holed.tables, naive(at("10-24 23:00")), *span)
    with pytest.raises(OutsideLoadedPeriod):
        AsOf(holed.tables, naive(at("10-26 12:00")), *span)


def test_shared_ids_do_not_end_each_other(handmade):
    answer = declared(handmade, at("10-25 12:00"), at("10-25 20:00"), at("10-25 22:00"))
    assert answer[ALPHA] == [(at("10-25 20:00"), at("10-25 22:00"), 5.0, ("SHARED",))]
    assert ALPHA2 not in answer, "dismissed for this unit only"

"""What a person gets to see: the as-of command and the replay page."""

import json
import re
from datetime import date, datetime, timedelta
from pathlib import Path

import pytest

from outage_ledger import answer, cli, replay
from outage_ledger.asof import AsOf, UnknownUnit
from outage_ledger.cli import build_parser
from raw_files import at, notice
from scenario import ALPHA, BRAVO, FIRST, LAST
from views import declared, naive

pytestmark = pytest.mark.spark


def ask(ledger, known: str, start: str, end: str, unit: str = ALPHA, hindsight: bool = False):
    times = [naive(at(t)) for t in (known, start, end)]
    return answer.collect(ledger.tables, unit, *times, hindsight)


def test_text_answer_names_its_sources(handmade):
    text = answer.as_text(ask(handmade, "10-23 09:30", "10-24 06:00", "10-24 07:00"))
    assert "100 of 400 MW" in text
    assert re.search(r"raw record: remit_day/2026-10-23/\S+\.gz #\d+", text)
    assert "HINDSIGHT" not in text and "Dismissed" not in text
    text = answer.as_text(
        ask(handmade, "10-23 09:30", "10-24 06:00", "10-24 07:00", hindsight=True)
    )
    assert "HINDSIGHT (uses data published after the known time)" in text
    assert "Dismissed" in text.split("HINDSIGHT")[1]


def test_nothing_declared_is_not_full_capacity(handmade):
    text = answer.as_text(ask(handmade, "10-23 08:30", "10-24 06:00", "10-24 07:00", BRAVO))
    assert "this does not mean full capacity" in text


def test_long_silence_in_the_source_is_flagged(handmade):
    """Hand-made notices stop at 02:00 on 26 October."""
    quiet = answer.as_text(ask(handmade, "10-26 09:00", "10-26 09:00", "10-26 10:00"))
    assert "holds no message at all since 26 Oct 02:00Z" in quiet
    fine = answer.as_text(ask(handmade, "10-26 07:30", "10-26 09:00", "10-26 10:00"))
    assert "WARNING" not in fine


def test_a_question_past_the_fetched_events_is_flagged(handmade):
    """Notices from before 23 October were fetched only for events up to 27 October."""
    inside = ask(handmade, "10-26 01:00", "10-27 00:00", "10-28 00:00")
    assert inside["history"]["covers"] and "WARNING" not in answer.as_text(inside)
    for start, end in (("10-27 00:00", "10-28 00:01"), ("10-22 23:59", "10-23 12:00")):
        outside = answer.as_text(ask(handmade, "10-26 01:00", start, end))
        assert "WARNING: a notice published before 2026-10-23 may be missing" in outside
        assert "fetched only for events from 2026-10-23 00:00Z to 2026-10-28 00:00Z" in outside


def test_a_hole_before_the_first_loaded_day_is_flagged(new_ledger):
    """History up to 1 September, days from 23 October: `fetch all --first` once did this."""
    folder, ledger = new_ledger()
    folder.notices(
        FIRST, [notice("A", 1, at("10-23 01:00"), at("10-23 02:00"), at("10-24 00:00"), 1.0)]
    )
    folder.history_list(date(2026, 9, 1), LAST, [])
    times = [naive(at(t)) for t in ("10-23 03:00", "10-23 03:00", "10-23 04:00")]
    ledger.load_reference()
    ledger.load_notices()
    assert AsOf(ledger.tables, *times).history()["covers"] is False
    folder.history_list(FIRST, LAST, [])
    ledger.load_notices()
    assert AsOf(ledger.tables, *times).history()["covers"] is True


@pytest.mark.parametrize(
    ("typed", "hint"),
    [
        ("ALPHA-1", "; did you mean T_ALPHA-1?"),
        ("t_alpha-1", "; did you mean T_ALPHA-1?"),
        ("twin", "; did you mean T_TWIN-1 or T_TWIN-2?"),
        ("T_ALHPA-1", ""),
    ],
)
def test_an_unknown_unit_is_an_error(handmade, typed, hint):
    with pytest.raises(UnknownUnit) as error:
        ask(handmade, "10-24 07:00", "10-24 07:00", "10-24 08:00", typed)
    assert str(error.value) == f"unknown unit '{typed}'{hint}"
    with pytest.raises(UnknownUnit):
        replay.collect(handmade.tables, typed, datetime(2026, 10, 24), datetime(2026, 10, 25))


def test_the_command_stops_with_the_message(handmade):
    question = ["asof", "--unit", "ALPHA-1", "--known", "2026-10-24T07:00Z"]
    with pytest.raises(SystemExit, match="did you mean T_ALPHA-1"):
        cli._asof(build_parser().parse_args(question), handmade.settings)


def test_a_known_unit_without_a_notice_is_no_error(handmade):
    text = answer.as_text(ask(handmade, "10-24 07:00", "10-24 07:00", "10-24 08:00", "T_TWIN-1"))
    assert "no declaration in force (this does not mean full capacity)" in text


def test_json_answer_is_utc(handmade):
    data = json.loads(answer.as_json(ask(handmade, "10-23 09:30", "10-24 06:00", "10-24 07:00")))
    assert data["known"] == "2026-10-23T09:30:00Z"
    assert data["declared"][0]["event_from"] == "2026-10-24T06:00:00Z"


def test_times_without_z_are_refused():
    base = ["asof", "--unit", ALPHA, "--known"]
    assert build_parser().parse_args([*base, "2026-10-24T06:00Z"]).known == datetime(
        2026, 10, 24, 6
    )
    with pytest.raises(SystemExit):
        build_parser().parse_args([*base, "2026-10-24T06:00"])


@pytest.mark.parametrize("known", ["10-23 12:00", "10-24 08:20", "10-25 17:45", "10-27 23:00"])
def test_the_page_shows_what_as_of_says(random_world, known):
    """The script in the page keeps cells with from <= T < to. Same rule here, same answer."""
    start, end = at("10-23 00:00"), at("10-28 00:00")
    data = replay.collect(random_world.tables, ALPHA, naive(start), naive(end))
    moment = naive(at(known))
    standing = [
        c
        for c in data["declared"]
        if c["known_from"] <= moment and (c["known_to"] is None or moment < c["known_to"])
    ]
    steps = declared(random_world, at(known), start, end, ALPHA).get(ALPHA, [])
    assert standing, "the comparison should not be about nothing"

    def value_at(rows, instant):
        return [mw for begin, until, mw in rows if begin <= instant < until]

    cells = [(c["event_from"], c["event_to"], c["declared_mw"]) for c in standing]
    expected = [(naive(a), naive(b), mw) for a, b, mw, _ in steps]
    edges = {t for a, b, _ in cells + expected for t in (a, b)}
    for instant in edges:
        if naive(start) <= instant < naive(end):
            assert value_at(cells, instant) == value_at(expected, instant), instant


def test_the_sentence_is_tested_on_real_rows(handmade):
    """test_replay_page.mjs runs the page's own script on this file. Delete it to write it anew."""
    start, end = naive(at("10-24 00:00")), naive(at("10-27 00:00"))
    page = replay.render(replay.collect(handmade.tables, ALPHA, start, end) | {"output": []})
    data = json.loads(re.search(r'type="application/json">(.*?)</script>', page, re.S).group(1))
    for publication in data["publications"]:
        del publication["source_file"], publication["source_row"]
    asof = {}
    for text in (
        "24 07:00",
        "24 11:00",
        "25 02:00",
        "26 17:00",
        "26 18:30",
        "26 19:30",
        "26 21:00",
    ):
        moment = naive(at(f"10-{text}"))
        steps = AsOf(handmade.tables, moment, moment, moment + timedelta(hours=24)).declared(ALPHA)
        asof[f"{moment.isoformat()}Z"] = steps.orderBy("event_from").first()["declared_mw"]
    fresh = {"data": data, "asof": asof}
    file = Path(__file__).with_name("replay_page.json")
    if not file.exists():
        file.write_text(json.dumps(fresh, indent=1) + "\n", encoding="utf-8", newline="\n")
    assert json.loads(file.read_text("utf-8")) == fresh


def test_notice_text_cannot_break_the_page():
    page = replay.render({"publications": [{"cause": "</script><script>alert(1)</script>"}]})
    assert "alert(1)" in page and "</script><script>alert" not in page
    body = re.search(r'type="application/json">(.*?)</script>', page, re.S).group(1)
    assert json.loads(body)["publications"][0]["cause"].startswith("</script>")

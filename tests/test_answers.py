"""What a person gets to see: the as-of command and the replay page."""

import json
import re
from datetime import datetime

import pytest

from outage_ledger import answer, replay
from outage_ledger.cli import build_parser
from raw_files import at
from scenario import ALPHA, BRAVO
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


def test_notice_text_cannot_break_the_page():
    page = replay.render({"publications": [{"cause": "</script><script>alert(1)</script>"}]})
    assert "alert(1)" in page and "</script><script>alert" not in page
    body = re.search(r'type="application/json">(.*?)</script>', page, re.S).group(1)
    assert json.loads(body)["publications"][0]["cause"].startswith("</script>")

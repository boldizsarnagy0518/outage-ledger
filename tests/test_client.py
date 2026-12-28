"""The download side: polite, cached, and honest about broken responses. No network, no Spark."""

import json
from datetime import date

import pytest

from outage_ledger import cli, config, elexon
from outage_ledger.config import SECONDS_BETWEEN_REQUESTS, Settings
from outage_ledger.raw_store import RawStore
from raw_files import RawFolder


class FakeApi:
    """Stands in for requests.Session. `answers` is a list of (status, body)."""

    def __init__(self, answers=None):
        self.headers, self.calls, self.answers = {}, [], answers

    def get(self, url, params, timeout):
        self.calls.append((url.rsplit("v1", 1)[1], dict(params)))
        status, body = self.answers.pop(0) if self.answers else (200, b"[]")

        class Response:
            status_code, content, headers = status, body, {}

            def raise_for_status(self):
                raise RuntimeError(f"HTTP {status}")

        return Response()


class Clock:
    def __init__(self):
        self.now, self.pauses = 100.0, []

    def sleep(self, seconds):
        self.pauses.append(seconds)
        self.now += seconds


@pytest.fixture
def make_client(tmp_path):
    def make(answers=None):
        clock = Clock()
        api = FakeApi(answers)
        client = elexon.ElexonClient(RawStore(tmp_path), api, clock.sleep, lambda: clock.now)
        return client, api, clock

    return make


def test_nothing_is_downloaded_twice(make_client):
    client, api, _ = make_client()
    days = elexon.days(date(2026, 10, 1), date(2026, 10, 3))
    elexon.fetch_notices(client, days)
    elexon.fetch_notices(client, days)
    assert len(api.calls) == 3
    assert api.calls[0][1]["publishDateTimeTo"] == "2026-10-02T00:00Z"
    elexon.fetch_notices(client, days[:1], refresh=True)
    assert len(api.calls) == 4
    assert len(list(client.store.entries("remit_day"))) == 4, "the first snapshot is kept"


def test_requests_are_spaced(make_client):
    client, _, clock = make_client()
    elexon.fetch_notices(client, elexon.days(date(2026, 10, 1), date(2026, 10, 4)))
    assert clock.pauses == [SECONDS_BETWEEN_REQUESTS] * 3


def test_retries_then_stores_only_a_complete_answer(make_client):
    cut_off = b'[{"mrid": "A"}, {"mr'
    client, api, clock = make_client([(429, b""), (200, cut_off), (200, b'[{"mrid": "A"}]')])
    entry = client.get("remit_day", "2026-10-01", "/x", {})
    assert entry.records() == [{"mrid": "A"}] and entry.meta["record_count"] == 1
    assert len(api.calls) == 3 and sum(clock.pauses) >= 6


def test_client_errors_are_not_retried(make_client):
    client, api, _ = make_client([(400, b"")])
    with pytest.raises(RuntimeError, match="400"):
        client.get("remit_day", "2026-10-01", "/x", {})
    assert len(api.calls) == 1
    assert list(client.store.entries("remit_day")) == []


def test_output_asks_only_for_missing_pairs(make_client):
    client, api, _ = make_client()
    day = [date(2026, 10, 1)]
    elexon.fetch_output(client, day, ["A", "B"])
    elexon.fetch_output(client, day, ["A", "B", "C"])
    assert [call[1]["bmUnit"] for call in api.calls] == [["A", "B"], ["C"]]
    many = [f"U{n:03}" for n in range(301)]
    elexon.fetch_output(client, [date(2026, 10, 2)], many)
    assert [len(call[1]["bmUnit"]) for call in api.calls[2:]] == [150, 150, 1]


def test_history_takes_every_earlier_revision(make_client):
    """Also the one that moved the event out of the window, which a by-event list hides."""
    early = [
        {"id": 1, "mrid": "A", "revisionNumber": 1, "publishTime": "2025-10-01T00:00:00Z"},
        {"id": 2, "mrid": "A", "revisionNumber": 2, "publishTime": "2025-10-02T00:00:00Z"},
        {"id": 3, "mrid": "B", "revisionNumber": 1, "publishTime": "2025-10-03T00:00:00Z"},
    ]
    bodies = [json.dumps(early[:1]), json.dumps(early), json.dumps({"data": []})]
    client, api, _ = make_client([(200, body.encode()) for body in bodies])
    found = elexon.fetch_history(client, date(2025, 11, 1), date(2026, 10, 31))
    assert found == 2
    assert api.calls[-1] == ("/remit", {"messageId": [1, 2], "format": "json"})


@pytest.mark.parametrize(
    ("flags", "first"),
    [([], "2026-10-01"), (["--first", "2026-10-20", "--last", "2026-10-25"], "2026-10-20")],
)
def test_history_joins_the_first_day_and_reaches_the_last(tmp_path, monkeypatch, flags, first):
    """No gap before the first notice day on disk, and events up to the last notice day."""
    api = FakeApi()
    monkeypatch.setattr(elexon.requests, "Session", lambda: api)
    monkeypatch.setattr(config, "SECONDS_BETWEEN_REQUESTS", 0.0)
    window = (date(2026, 10, 1), date(2026, 10, 31), date(2026, 12, 21))
    settings = Settings(tmp_path / "raw", tmp_path / "warehouse", *window)
    cli._fetch(cli.build_parser().parse_args(["fetch", "all", *flags]), settings)
    asked = [params for path, params in api.calls if path == "/remit/list/by-event/stream"]
    assert [(p["from"], p["to"]) for p in asked] == [(f"{first}T00:00Z", "2026-12-22T00:00Z")]


def test_a_changed_file_is_noticed(tmp_path):
    folder = RawFolder(tmp_path)
    folder.notices(date(2026, 10, 1), [{"mrid": "A"}])
    entry = next(iter(folder.store.entries("remit_day")))
    entry.path.write_bytes(entry.path.read_bytes()[:-20] + b"\0" * 20)
    with pytest.raises((ValueError, OSError, EOFError)):
        entry.body()


def test_a_body_without_sidecar_is_ignored(tmp_path):
    folder = RawFolder(tmp_path)
    folder.notices(date(2026, 10, 1), [])
    next((tmp_path / "remit_day").glob("*/*.meta.json")).unlink()
    assert list(folder.store.entries("remit_day")) == []

"""Polite client for the Elexon Insights API, and the plans that decide what to ask for.

Two rules: ask slowly (one request at a time, about one per second), and never ask for
something that is already on disk.
"""

import hashlib
import json
import logging
import time
from collections.abc import Callable, Iterable
from datetime import date, timedelta
from typing import Any

import requests

from . import config
from .raw_store import RawEntry, RawStore

log = logging.getLogger(__name__)

RETRY_STATUSES = {429, 500, 502, 503, 504}
MAX_ATTEMPTS = 5


class ElexonClient:
    def __init__(
        self,
        store: RawStore,
        session: requests.Session | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.store = store
        self.session = session or requests.Session()
        self.session.headers["User-Agent"] = config.USER_AGENT
        self.requests_sent = 0
        self._sleep = sleep
        self._clock = clock
        self._last_request = float("-inf")

    def get(
        self,
        dataset: str,
        request_key: str,
        path: str,
        params: dict[str, Any],
        refresh: bool = False,
    ) -> RawEntry:
        """Return the stored response, or fetch and store it. `refresh` adds a second snapshot."""
        cached = self.store.newest(dataset, request_key)
        if cached and not refresh:
            return cached
        url = f"{config.API_BASE}{path}"
        body = self._download(url, params)
        return self.store.put(dataset, request_key, url, params, body, config.utc_now())

    def _download(self, url: str, params: dict[str, Any]) -> bytes:
        for attempt in range(1, MAX_ATTEMPTS + 1):
            self._wait_for_turn()
            problem: str
            retry_after = 0.0
            try:
                response = self.session.get(url, params=params, timeout=90)
                self.requests_sent += 1
                if response.status_code == 200:
                    # A stream that breaks half-way still says 200, so the body must parse.
                    json.loads(response.content)
                    return response.content
                if response.status_code not in RETRY_STATUSES:
                    response.raise_for_status()
                problem = f"HTTP {response.status_code}"
                retry_after = _seconds(response.headers.get("Retry-After"))
            except (requests.ConnectionError, requests.Timeout, json.JSONDecodeError) as error:
                problem = type(error).__name__
            pause = max(retry_after, 2.0**attempt)
            log.warning("%s from %s, attempt %d, waiting %.0f s", problem, url, attempt, pause)
            self._sleep(pause)
        raise RuntimeError(f"gave up after {MAX_ATTEMPTS} attempts: {url}")

    def _wait_for_turn(self) -> None:
        wait = self._last_request + config.SECONDS_BETWEEN_REQUESTS - self._clock()
        if wait > 0:
            self._sleep(wait)
        self._last_request = self._clock()


def _seconds(header: str | None) -> float:
    return float(header) if header and header.isdigit() else 0.0


def days(first: date, last: date) -> list[date]:
    return [first + timedelta(days=n) for n in range((last - first).days + 1)]


def _key(values: Iterable[Any]) -> str:
    return hashlib.sha256("|".join(map(str, values)).encode()).hexdigest()[:12]


def _batches(values: list[Any], size: int) -> list[list[Any]]:
    return [values[i : i + size] for i in range(0, len(values), size)]


def fetch_reference(client: ElexonClient) -> RawEntry:
    return client.get("bm_units", "all", "/reference/bmunits/all", {})


def fetch_notices(client: ElexonClient, wanted: list[date], refresh: bool = False) -> None:
    """Every revision published on each UTC day. This endpoint does not hide old revisions."""
    for day in wanted:
        params = {
            "publishDateTimeFrom": f"{day}T00:00Z",
            "publishDateTimeTo": f"{day + timedelta(days=1)}T00:00Z",
        }
        client.get("remit_day", str(day), "/datasets/REMIT/stream", params, refresh)


def fetch_history(client: ElexonClient, first_day: date, last_day: date) -> int:
    """Publications from before the window that belong to notices the window is about.

    Without them a long outage announced earlier would look as if nobody had known about it.
    For such a notice we need *every* earlier revision, also those whose own event dates lie
    outside the window: a revision that moved the event away ends the one before it.
    The history must join the first notice day on disk, whatever `first_day` says.
    """
    loaded = list(client.store.entries("remit_day"))
    if loaded:
        first_day = date.fromisoformat(min(entry.request_key for entry in loaded))
    cutoff = f"{first_day}T00:00:00Z"
    by_event = client.get(
        "remit_by_event",
        f"{first_day}_{last_day}",
        "/remit/list/by-event/stream",
        {
            "from": f"{first_day}T00:00Z",
            "to": f"{last_day + timedelta(days=1)}T00:00Z",
            "latestRevisionOnly": "false",
        },
    ).records()

    lowest: dict[str, int] = {}
    seen = [r for entry in loaded for r in entry.records()]
    for record in [*seen, *by_event]:
        mrid, revision = record.get("mrid"), record.get("revisionNumber")
        if mrid and str(revision).isdigit():
            lowest[mrid] = min(lowest.get(mrid, int(revision)), int(revision))
    started_earlier = {r["mrid"] for r in by_event if r["publishTime"] < cutoff}
    started_earlier |= {mrid for mrid, revision in lowest.items() if revision > 1}

    oldest_year = min((int(r["publishTime"][:4]) for r in by_event), default=first_day.year)
    wanted: set[int] = set()
    for year in range(oldest_year, first_day.year + 1):
        until = min(date(year + 1, 1, 1), first_day)
        listed = client.get(
            "remit_by_publish",
            f"{year}-01-01_{until}",
            "/remit/list/by-publish/stream",
            {
                "from": f"{year}-01-01T00:00Z",
                "to": f"{until}T00:00Z",
                "latestRevisionOnly": "false",
            },
        ).records()
        wanted |= {
            r["id"] for r in listed if r["mrid"] in started_earlier and r["publishTime"] < cutoff
        }

    history = client.store.entries("remit_history")
    stored = {message for entry in history for message in entry.meta["params"]["messageId"]}
    for batch in _batches(sorted(wanted - stored), config.MESSAGES_PER_REQUEST):
        client.get("remit_history", _key(batch), "/remit", {"messageId": batch, "format": "json"})
    return len(wanted)


def units_with_notices(store: RawStore) -> list[str]:
    """Elexon ids of all units named by a production notice, by any of the mapping rules."""
    reference = store.newest("bm_units", "all")
    if reference is None:
        raise RuntimeError("fetch the BM unit reference first")
    rows = [r for r in reference.records() if r.get("elexonBmUnit")]
    by_elexon = {r["elexonBmUnit"]: {r["elexonBmUnit"]} for r in rows}
    by_grid: dict[str, set[str]] = {}
    for row in rows:
        if row.get("nationalGridBmUnit"):
            by_grid.setdefault(row["nationalGridBmUnit"], set()).add(row["elexonBmUnit"])
    found: set[str] = set()
    for dataset in ("remit_day", "remit_history"):
        for entry in store.entries(dataset):
            for record in entry.records():
                if record.get("eventType") == config.PRODUCTION:
                    for name in (record.get("assetId"), record.get("affectedUnit")):
                        found |= by_elexon.get(name, set()) | by_grid.get(name, set())
    return sorted(found)


def fetch_output(
    client: ElexonClient, wanted: list[date], units: list[str], refresh: bool = False
) -> None:
    """Metered output per settlement date. Asks only for (unit, date) pairs not yet on disk."""
    covered: dict[str, set[str]] = {}
    for entry in client.store.entries("b1610_day"):
        params = entry.meta["params"]
        covered.setdefault(params["settlementDateFrom"], set()).update(params["bmUnit"])
    for day in wanted:
        missing = [u for u in units if refresh or u not in covered.get(str(day), set())]
        for batch in _batches(missing, config.UNITS_PER_REQUEST):
            params = {
                "settlementDateFrom": str(day),
                "settlementDateTo": str(day),
                "settlementPeriodFrom": 1,
                "settlementPeriodTo": 50,
                "bmUnit": batch,
            }
            key = f"{day}_{_key(batch)}"
            client.get("b1610_day", key, "/datasets/B1610/stream", params, refresh)

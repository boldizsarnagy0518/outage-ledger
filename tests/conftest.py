import sys
from collections.abc import Callable
from datetime import date, timedelta
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))

import scenario
from outage_ledger.config import Settings
from outage_ledger.pipeline import Ledger, open_ledger
from raw_files import RawFolder


def load_all(ledger: Ledger) -> Ledger:
    ledger.load_reference()
    ledger.load_notices()
    ledger.load_output()
    return ledger


@pytest.fixture(scope="session")
def new_ledger(tmp_path_factory) -> Callable[..., tuple[RawFolder, Ledger]]:
    """An empty ledger with its own raw folder and warehouse."""

    def make(
        first: date = scenario.FIRST, last: date = scenario.LAST, raw: Path | None = None
    ) -> tuple[RawFolder | None, Ledger]:
        root = tmp_path_factory.mktemp("ledger")
        folder = None if raw else RawFolder(root / "raw")
        settings = Settings(raw or root / "raw", root / "warehouse", first, last, last)
        return folder, open_ledger(settings)

    return make


@pytest.fixture(scope="session")
def handmade(new_ledger) -> Ledger:
    folder, ledger = new_ledger()
    scenario.handmade(folder)
    return load_all(ledger)


@pytest.fixture(scope="session")
def random_world(new_ledger) -> Ledger:
    folder, ledger = new_ledger()
    scenario.random_world(folder, seed=7)
    return load_all(ledger)


@pytest.fixture(scope="session")
def all_days() -> list[str]:
    count = (scenario.LAST - scenario.FIRST).days + 1
    return [str(scenario.FIRST + timedelta(days=n)) for n in range(count)]

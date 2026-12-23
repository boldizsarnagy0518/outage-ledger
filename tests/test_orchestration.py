"""Dagster runs the same loads: a partitioned run gives the tables of the plain load."""

import dagster as dg
import pytest

import scenario
from views import content

pytestmark = pytest.mark.spark


def test_partitioned_runs_give_the_same_tables(handmade, new_ledger, monkeypatch):
    from outage_ledger import orchestration

    folder, ledger = new_ledger()
    scenario.handmade(folder)
    monkeypatch.setattr(orchestration, "SETTINGS", ledger.settings)
    everything = [*orchestration.defs.assets, *orchestration.defs.asset_checks]

    def run(asset: dg.AssetsDefinition, first: str | None = None, last: str | None = None) -> None:
        days = {}
        if first:
            days = {
                "dagster/asset_partition_range_start": first,
                "dagster/asset_partition_range_end": last,
            }
        chosen = dg.AssetSelection.assets(asset)
        result = dg.materialize(everything, selection=chosen, tags=days)
        assert result.success
        assert all(check.passed for check in result.get_asset_check_evaluations())

    run(orchestration.units)
    run(orchestration.earlier_notices)
    run(orchestration.notices, "2026-10-23", "2026-10-25")
    run(orchestration.notices, "2026-10-26", "2026-10-27")
    run(orchestration.metered_output, "2026-10-23", "2026-10-27")
    for table in ("notice_publication", "declared_availability", "outage_vs_output"):
        assert content(ledger, table) == content(handmade, table), table


def test_definitions_load():
    from outage_ledger.orchestration import defs

    keys = {key.to_user_string() for key in defs.resolve_all_asset_keys()}
    assert {"raw_notices", "notices", "metered_output"} <= keys

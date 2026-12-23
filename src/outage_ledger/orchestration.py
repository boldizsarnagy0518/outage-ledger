"""Dagster: one partition per day, for the download and for the tables.

Assets only call the same functions as the command line. The load assets take a whole range of
days in one run, because starting Spark costs far more than one extra day. Only one run may be
active at a time: docker/dagster.yaml sets that.
"""

from datetime import date, timedelta

import dagster as dg

from . import bronze, elexon
from .config import Settings
from .pipeline import HISTORY, Ledger, open_ledger
from .raw_store import RawStore
from .tables import Changes

SETTINGS = Settings()


def _daily(last: date) -> dg.DailyPartitionsDefinition:
    end = str(last + timedelta(days=1))
    return dg.DailyPartitionsDefinition(start_date=str(SETTINGS.first_day), end_date=end)


notice_days = _daily(SETTINGS.last_notice_day)
output_days = _daily(SETTINGS.last_output_day)
one_run = dg.BackfillPolicy.single_run()


def _client() -> elexon.ElexonClient:
    return elexon.ElexonClient(RawStore(SETTINGS.raw))


def _days(context: dg.AssetExecutionContext) -> set[str]:
    return set(context.partition_keys)


def _report(changes: list[Changes]) -> dg.MaterializeResult:
    counts = {c.table: f"+{c.inserted} ~{c.updated} -{c.deleted}" for c in changes}
    return dg.MaterializeResult(metadata={**counts, "rows_changed": sum(c.total for c in changes)})


@dg.asset(group_name="raw")
def raw_reference() -> None:
    elexon.fetch_reference(_client())


@dg.asset(group_name="raw", partitions_def=notice_days, backfill_policy=one_run)
def raw_notices(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    client = _client()
    elexon.fetch_notices(client, sorted(date.fromisoformat(d) for d in _days(context)))
    return dg.MaterializeResult(metadata={"requests_sent": client.requests_sent})


@dg.asset(group_name="raw", deps=[raw_notices])
def raw_history() -> dg.MaterializeResult:
    """Needs all notice days first: they decide which earlier notices matter."""
    client = _client()
    found = elexon.fetch_history(client, SETTINGS.first_day, SETTINGS.last_output_day)
    return dg.MaterializeResult(
        metadata={"publications": found, "requests_sent": client.requests_sent}
    )


@dg.asset(
    group_name="raw",
    partitions_def=output_days,
    backfill_policy=one_run,
    deps=[raw_reference, raw_history],
)
def raw_output(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    client = _client()
    units = elexon.units_with_notices(client.store)
    wanted = sorted(date.fromisoformat(d) for d in _days(context))
    elexon.fetch_output(client, wanted, units)
    return dg.MaterializeResult(
        metadata={"requests_sent": client.requests_sent, "units": len(units)}
    )


@dg.asset(group_name="tables", deps=[raw_reference])
def units() -> dg.MaterializeResult:
    return _report(open_ledger(SETTINGS).load_reference())


@dg.asset(group_name="tables", deps=[units, raw_history])
def earlier_notices() -> dg.MaterializeResult:
    return _report(open_ledger(SETTINGS).load_notices({HISTORY}))


@dg.asset(
    group_name="tables",
    partitions_def=notice_days,
    backfill_policy=one_run,
    deps=[units, raw_notices],
)
def notices(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    return _report(open_ledger(SETTINGS).load_notices(_days(context)))


@dg.asset(
    group_name="tables",
    partitions_def=output_days,
    backfill_policy=one_run,
    deps=[raw_output],
)
def metered_output(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    return _report(open_ledger(SETTINGS).load_output(_days(context)))


def _balance(ledger: Ledger, family: str) -> dg.AssetCheckResult:
    audit = ledger.tables.read("load_audit").where(bronze.selected(family, None))
    wrong = audit.where("NOT balanced").count()
    return dg.AssetCheckResult(passed=wrong == 0, metadata={"files_out_of_balance": wrong})


@dg.asset_check(asset=notices, blocking=True)
def notice_files_add_up() -> dg.AssetCheckResult:
    return _balance(open_ledger(SETTINGS), "remit")


@dg.asset_check(asset=metered_output, blocking=True)
def output_files_add_up() -> dg.AssetCheckResult:
    return _balance(open_ledger(SETTINGS), "b1610")


defs = dg.Definitions(
    assets=[
        raw_reference,
        raw_notices,
        raw_history,
        raw_output,
        units,
        earlier_notices,
        notices,
        metered_output,
    ],
    asset_checks=[notice_files_add_up, output_files_add_up],
    executor=dg.in_process_executor,
)

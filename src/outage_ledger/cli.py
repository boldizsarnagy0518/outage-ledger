"""Command line: fetch, load, ask."""

import argparse
import logging
from datetime import date, datetime, timedelta
from pathlib import Path

from . import elexon
from .config import Settings
from .raw_store import RawStore


def _fetch(args: argparse.Namespace, settings: Settings) -> None:
    store = RawStore(settings.raw)
    client = elexon.ElexonClient(store)
    if args.what in ("reference", "all"):
        elexon.fetch_reference(client)
    if args.what in ("notices", "all"):
        first, last = args.first or settings.first_day, args.last or settings.last_notice_day
        elexon.fetch_notices(client, elexon.days(first, last), args.refresh)
    if args.what in ("history", "all"):
        found = elexon.fetch_history(client, settings.first_day, settings.last_notice_day)
        print(f"{found} publications from before the window")
    if args.what in ("output", "all"):
        first, last = args.first or settings.first_day, args.last or settings.last_output_day
        units = elexon.units_with_notices(store)
        print(f"{len(units)} units have production notices")
        elexon.fetch_output(client, elexon.days(first, last), units, args.refresh)
    print(f"{client.requests_sent} requests sent")


def _load(args: argparse.Namespace, settings: Settings) -> None:
    from .pipeline import HISTORY, open_ledger

    ledger = open_ledger(settings)
    chosen: set[str] | None = None
    if args.first or args.last:
        first, last = args.first or args.last, args.last or args.first
        chosen = {str(d) for d in elexon.days(first, last)}
    if args.what in ("reference", "all"):
        ledger.load_reference()
    if args.what in ("notices", "all"):
        ledger.load_notices(chosen | {HISTORY} if chosen and args.what == "all" else chosen)
    if args.what in ("output", "all"):
        ledger.load_output(chosen)


def _utc(text: str) -> datetime:
    """`2026-10-18T22:00Z`. The Z is required, so nobody types local time by accident."""
    if not text.endswith("Z"):
        raise argparse.ArgumentTypeError("write UTC times with a Z, e.g. 2026-10-18T22:00Z")
    return datetime.fromisoformat(text[:-1])


def _asof(args: argparse.Namespace, settings: Settings) -> None:
    from .answer import as_json, as_text, collect
    from .asof import UnknownUnit
    from .pipeline import open_ledger

    start = args.start or args.known
    end = args.end or start + timedelta(hours=24)
    tables = open_ledger(settings).tables
    try:
        answer = collect(tables, args.unit, args.known, start, end, args.hindsight)
    except UnknownUnit as error:
        raise SystemExit(f"error: {error}") from None
    print(as_json(answer) if args.json else as_text(answer))


def _replay(args: argparse.Namespace, settings: Settings) -> None:
    from .asof import UnknownUnit
    from .pipeline import open_ledger
    from .replay import collect, render

    try:
        data = collect(open_ledger(settings).tables, args.unit, args.start, args.end)
    except UnknownUnit as error:
        raise SystemExit(f"error: {error}") from None
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(render(data), encoding="utf-8", newline="\n")
    print(f"{len(data['publications'])} messages, {len(data['output'])} half-hours: {args.out}")


def _audit(args: argparse.Namespace, settings: Settings) -> None:
    from .answer import audit_text
    from .pipeline import open_ledger

    print(audit_text(open_ledger(settings).tables))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="outage-ledger")
    commands = parser.add_subparsers(dest="command", required=True)

    fetch = commands.add_parser("fetch", help="download what is not on disk yet")
    fetch.add_argument("what", choices=["reference", "notices", "history", "output", "all"])
    fetch.add_argument("--first", type=date.fromisoformat)
    fetch.add_argument("--last", type=date.fromisoformat)
    fetch.add_argument("--refresh", action="store_true", help="store a second, newer snapshot")
    fetch.set_defaults(run=_fetch)

    load = commands.add_parser("load", help="bring the tables in line with the files on disk")
    load.add_argument("what", choices=["reference", "notices", "output", "all"])
    load.add_argument("--first", type=date.fromisoformat)
    load.add_argument("--last", type=date.fromisoformat)
    load.set_defaults(run=_load)

    asof = commands.add_parser("asof", help="what was known about a unit at a given time")
    asof.add_argument("--unit", required=True, help="Elexon BM unit id, e.g. T_ROCK-1")
    asof.add_argument("--known", required=True, type=_utc, help="known time, UTC with Z")
    asof.add_argument("--start", type=_utc, help="event range start (default: the known time)")
    asof.add_argument("--end", type=_utc, help="event range end (default: start + 24 h)")
    asof.add_argument("--hindsight", action="store_true", help="add a section that uses later data")
    asof.add_argument("--json", action="store_true")
    asof.set_defaults(run=_asof)

    replay = commands.add_parser("replay", help="write the static page for one unit and period")
    replay.add_argument("--unit", required=True)
    replay.add_argument("--start", required=True, type=_utc)
    replay.add_argument("--end", required=True, type=_utc)
    replay.add_argument("--out", type=Path, default=Path("docs/replay.html"))
    replay.set_defaults(run=_replay)

    audit = commands.add_parser("audit", help="records in, accepted, quarantined, duplicates")
    audit.set_defaults(run=_audit)
    return parser


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = build_parser().parse_args()
    args.run(args, Settings())


if __name__ == "__main__":
    main()

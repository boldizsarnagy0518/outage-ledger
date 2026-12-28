"""Two test worlds: one written by hand, one random. Both are full of the traps RULES.md names."""

import random
from datetime import date, datetime, timedelta
from typing import Any

from raw_files import RawFolder, at, metered, notice, periods, segment

FIRST, LAST = date(2026, 10, 23), date(2026, 10, 27)  # 25 October has 50 periods
ALPHA, ALPHA2, BRAVO = "T_ALPHA-1", "T_ALPHA-2", "T_BRAVO-1"


def handmade_notices() -> list[dict[str, Any]]:
    start, end = at("10-24 06:00"), at("10-24 18:00")
    bravo = {"assetId": BRAVO, "affectedUnit": "BRAVO-1"}
    alpha2 = {"assetId": ALPHA2, "affectedUnit": "ALPHA-2"}
    return [
        # The end moves twice, then the notice is dismissed after the outage has started.
        notice("MOVING", 1, at("10-23 09:00"), start, end, 100.0),
        notice("MOVING", 2, at("10-24 05:00"), start, at("10-24 20:00"), 100.0),
        notice("MOVING", 3, at("10-24 12:00"), start, at("10-24 14:15"), 50.0),
        notice(
            "MOVING", 4, at("10-24 15:00"), start, at("10-24 14:15"), 50.0, eventStatus="Dismissed"
        ),
        # Overlaps MOVING on the same unit; the lower MW wins while both are in force.
        notice("OVERLAP", 1, at("10-23 10:00"), at("10-24 10:00"), at("10-25 03:00"), 80.0),
        # Revision 2 never arrived.
        notice("GAP", 1, at("10-23 08:00"), at("10-25 00:00"), at("10-25 12:00"), 300.0, **bravo),
        notice("GAP", 3, at("10-24 08:00"), at("10-25 00:00"), at("10-26 02:00"), 200.0, **bravo),
        # Same revision number published twice with different content: two publications.
        notice("TWICE", 1, at("10-23 11:00"), at("10-26 00:00"), at("10-26 06:00"), 10.0, **bravo),
        notice("TWICE", 1, at("10-23 11:30"), at("10-26 00:00"), at("10-26 08:00"), 20.0, **bravo),
        # Two revisions in the same second: the first was never in force.
        notice("TIE", 1, at("10-23 12:00"), at("10-26 10:00"), at("10-26 12:00"), 111.0, **bravo),
        notice("TIE", 2, at("10-23 12:00"), at("10-26 10:00"), at("10-26 12:00"), 222.0, **bravo),
        # An old revision number published last.
        notice(
            "FALLING", 6, at("10-23 13:00"), at("10-26 14:00"), at("10-26 16:00"), 60.0, **bravo
        ),
        notice(
            "FALLING", 5, at("10-23 14:00"), at("10-26 14:00"), at("10-26 17:00"), 55.0, **bravo
        ),
        # One mrid shared by two units: neither may end the other's claim.
        notice("SHARED", 1, at("10-23 15:00"), at("10-25 20:00"), at("10-25 22:00"), 5.0),
        notice("SHARED", 1, at("10-23 15:10"), at("10-25 20:00"), at("10-25 22:00"), 6.0, **alpha2),
        notice(
            "SHARED",
            2,
            at("10-23 16:00"),
            at("10-25 20:00"),
            at("10-25 22:00"),
            6.0,
            eventStatus="Dismissed",
            **alpha2,
        ),
        # A profile with an empty segment, an overlap, and a hole that falls back to the headline.
        notice(
            "PROFILE",
            1,
            at("10-23 17:00"),
            at("10-26 18:00"),
            at("10-26 22:00"),
            90.0,
            outageProfile=[
                segment(at("10-26 18:00"), at("10-26 18:00"), 400.0),
                segment(at("10-26 18:00"), at("10-26 19:10"), 70.0),
                segment(at("10-26 19:00"), at("10-26 20:00"), 40.0),
            ],
        ),
        # Labels that make no claim.
        notice(
            "INFO", "2", at("10-23 18:00"), start, end, None, messageType="OtherMarketInformation"
        ),
        notice(
            "DEMAND", 1, at("10-23 18:01"), start, end, 1.0, eventType="Consumption unavailability"
        ),
        notice("NOWHERE", 1, at("10-23 18:02"), start, end, 1.0, assetId="X", affectedUnit="Y"),
        notice("TWINS", 1, at("10-23 18:03"), start, end, 1.0, assetId="X", affectedUnit="TWIN"),
        notice("BELOW", 1, at("10-23 18:04"), start, end, -1.0),
        notice("POINT", 1, at("10-23 18:05"), start, start, 1.0),
        # Unit names that need trimming, and a unit known only by its grid name.
        notice(
            "SPACES",
            1,
            at("10-23 19:00"),
            at("10-27 00:00"),
            at("10-27 01:00"),
            1.0,
            assetId="T_ALPHA-2 ",
        ),
        # The same notice, although its id has a stray space and it arrives on another day.
        notice(
            " SPACES", 2, at("10-24 19:00"), at("10-27 00:00"), at("10-27 01:30"), 2.0, **alpha2
        ),
        notice(
            "GRIDNAME",
            1,
            at("10-23 19:01"),
            at("10-27 02:00"),
            at("10-27 03:00"),
            1.0,
            assetId="unknown",
            affectedUnit="ALPHA-2",
        ),
        # Stays published after the event; still what the participant last said.
        notice("DONE", 1, at("10-26 01:00"), at("10-25 23:00"), at("10-26 00:30"), 15.0, **alpha2),
        notice(
            "DONE",
            2,
            at("10-26 02:00"),
            at("10-25 23:00"),
            at("10-26 00:10"),
            15.0,
            eventStatus="Inactive",
            **alpha2,
        ),
    ]


def bad_notices() -> dict[str, Any]:
    """One broken record per quarantine reason. All belong to publish day 24 October."""
    ok = (at("10-24 01:00"), at("10-24 06:00"), at("10-24 18:00"), 1.0)
    flipped = (at("10-24 01:00"), at("10-24 18:00"), at("10-24 06:00"), 1.0)
    return {
        "not_an_object": "just text",
        "missing_mrid": notice("  ", 1, *ok),
        "bad_revision_number": notice("BAD-REV", 0, *ok),
        "bad_publish_time": notice("BAD-PUB", 1, "2026-10-24T01:00:00", *ok[1:]),
        "publish_time_outside_request": notice("BAD-DAY", 1, at("10-26 01:00"), *ok[1:]),
        "unknown_event_status": notice("BAD-STATUS", 1, *ok, eventStatus="Maybe"),
        "bad_event_time": notice("BAD-TIME", 1, ok[0], "soon", *ok[2:]),
        "event_end_before_start": notice("BAD-ORDER", 1, *flipped),
        "bad_capacity": notice("BAD-MW", 1, *ok[:3], "12"),
        "bad_outage_profile": notice("BAD-PROFILE", 1, *ok, outageProfile=[{"capacity": 1}]),
    }


def handmade(folder: RawFolder) -> None:
    records = handmade_notices()
    midnight = notice("MIDNIGHT", 1, at("10-25 00:00"), at("10-25 04:00"), at("10-25 05:00"), 33.0)
    history = notice(
        "EARLIER", 1, datetime(2026, 9, 1), at("10-23 00:00"), at("10-24 03:00"), 200.0
    )
    by_day: dict[date, list[Any]] = {
        FIRST + timedelta(days=n): [] for n in range((LAST - FIRST).days + 1)
    }
    for record in records:
        by_day[date.fromisoformat(record["publishTime"][:10])].append(record)
    by_day[date(2026, 10, 24)] += [midnight, *bad_notices().values()]
    by_day[date(2026, 10, 25)] += [midnight]  # the same message in two files
    by_day[date(2026, 10, 26)] += [by_day[date(2026, 10, 26)][0]]  # and twice in one file
    folder.history_list(FIRST, LAST, [history])
    folder.history([history])
    for day, content in by_day.items():
        folder.notices(day, content)
        folder.output(day, output_for(day))


def output_for(day: date) -> list[dict[str, Any]]:
    """Alpha runs at 60 MW, Bravo at 250 MW, on every period of the day.

    Published 35 days later, except on 23 October from 10:00Z (period 23), where each half-hour
    is in another state of publication on 26 October at 11:00Z.
    """
    special = {
        23: {"publishTime": "2026-10-26T11:00:00Z"},
        24: {"publishTime": "2026-10-26T11:00:01Z"},
        25: {"publishTime": None},
        26: {"publishTime": "2026-10-26T12:00:00Z", "settlementRunType": "II"},
        27: None,  # no record at all
    }
    rows = []
    for unit, mwh in ((ALPHA, 30.0), (BRAVO, 125.0)):
        for p in range(1, periods(day) + 1):
            change = special.get(p, {}) if (unit, day) == (ALPHA, FIRST) else {}
            if change is not None:
                rows.append(metered(unit, day, p, mwh, **change))
    return rows


def random_world(folder: RawFolder, seed: int, notices: int = 60) -> None:
    """Many short notices on few units, so overlaps, ties and falling revisions are common."""
    rng = random.Random(seed)
    names = [(ALPHA, "ALPHA-1"), (ALPHA2, "ALPHA-2"), (BRAVO, "BRAVO-1"), ("?", "TWIN")]
    zero = datetime(2026, 10, 23)

    def instant(lowest: float, highest: float) -> datetime:
        minutes = rng.choice((5, 10, 30)) * round(rng.uniform(lowest, highest) * 60 / 30)
        return zero + timedelta(minutes=min(minutes, highest * 60 - 1))

    records = []
    for n in range(notices):
        mrid = f"R{n % (notices - 5)}"  # a few ids are shared
        asset, affected = rng.choice(names)
        published = instant(0, 90)
        for revision in range(1, rng.randint(1, 6) + 1):
            if rng.random() < 0.15:
                continue  # a revision that never arrived
            begin = instant(0, 110)
            end = begin + timedelta(minutes=rng.choice((0, 25, 30, 95, 600, 1500)))
            record = notice(
                mrid,
                revision if rng.random() > 0.1 else rng.randint(1, 6),
                published,
                begin,
                end,
                float(rng.randint(0, 40) * 10),
                assetId=asset,
                affectedUnit=affected,
                normalCapacity=rng.choice((400.0, 60.0, None)),
                eventStatus=rng.choices(("Active", "Inactive", "Dismissed"), (7, 2, 2))[0],
            )
            if end > begin and rng.random() < 0.4:
                third = (end - begin) / 3
                record["outageProfile"] = [
                    segment(begin, begin + third * 2, float(rng.randint(0, 400))),
                    segment(begin + third, end - third * rng.choice((0, 0.5)), 77.0),
                ]
            records.append(record)
            if rng.random() < 0.05:
                records.append(record)
            published = min(
                published + timedelta(minutes=rng.choice((0, 0, 7, 60, 300))),
                datetime(2026, 10, 27, 23, 59),
            )
    folder.history_list(FIRST, LAST, records)
    folder.notices_by_day(records, FIRST, LAST)
    for n in range((LAST - FIRST).days + 1):
        day = FIRST + timedelta(days=n)
        rows = [
            metered(
                unit,
                day,
                p,
                rng.randint(0, 2000) / 10,
                publishTime=rng.choice((None, "2026-10-26T12:00:00Z", "2026-12-01T10:00:00Z")),
                settlementRunType=rng.choice(("II", "SF", "R1")),
            )
            for unit in (ALPHA, BRAVO)
            for p in range(1, periods(day) + 1)
            if rng.random() > 0.05
        ]
        folder.output(day, rows)

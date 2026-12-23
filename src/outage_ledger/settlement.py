"""Settlement time. The only place where Europe/London appears."""

from pyspark.sql import Column
from pyspark.sql import functions as F

from .config import HALF_HOUR_SECONDS, LONDON


def day_start(settlement_date: Column) -> Column:
    """The UTC instant of local midnight."""
    return F.to_utc_timestamp(settlement_date.cast("timestamp"), LONDON)


def periods_in_day(settlement_date: Column) -> Column:
    """46, 48 or 50: the elapsed half-hours between two local midnights."""
    seconds = F.unix_timestamp(day_start(F.date_add(settlement_date, 1))) - F.unix_timestamp(
        day_start(settlement_date)
    )
    return (seconds / HALF_HOUR_SECONDS).cast("int")


def period_start(settlement_date: Column, period: Column) -> Column:
    seconds = F.unix_timestamp(day_start(settlement_date)) + (period - 1) * HALF_HOUR_SECONDS
    return F.timestamp_seconds(seconds)


def date_of(start: Column) -> Column:
    """The settlement date that a half-hour start belongs to."""
    return F.to_date(F.from_utc_timestamp(start, LONDON))


def period_of(start: Column) -> Column:
    seconds = F.unix_timestamp(start) - F.unix_timestamp(day_start(date_of(start)))
    return (seconds / HALF_HOUR_SECONDS + 1).cast("int")


def floor_half_hour(instant: Column) -> Column:
    seconds = F.floor(F.unix_timestamp(instant) / HALF_HOUR_SECONDS) * HALF_HOUR_SECONDS
    return F.timestamp_seconds(seconds)

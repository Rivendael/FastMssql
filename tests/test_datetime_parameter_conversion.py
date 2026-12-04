"""Regression tests for Python date and datetime SQL parameter conversion."""

from datetime import UTC, date, datetime, timedelta, timezone, tzinfo

import pytest
from conftest import Config

try:
    from fastmssql import Connection
except ImportError:
    pytest.fail("fastmssql not available - run 'maturin develop' first")


async def round_trip_parameter(connection, value):
    result = await connection.query("SELECT @P1 AS value", [value])
    return result.rows()[0]["value"]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_date_parameter_remains_a_date(test_config: Config):
    value = date(2024, 2, 29)

    async with Connection(test_config.connection_string) as connection:
        returned = await round_trip_parameter(connection, value)

    assert type(returned) is date
    assert returned == value


@pytest.mark.integration
@pytest.mark.asyncio
async def test_naive_datetime_parameter_preserves_time_and_microseconds(
    test_config: Config,
):
    value = datetime(2024, 2, 29, 23, 58, 57, 123456)

    async with Connection(test_config.connection_string) as connection:
        returned = await round_trip_parameter(connection, value)

    assert type(returned) is datetime
    assert returned.tzinfo is None
    assert returned == value


@pytest.mark.parametrize(
    "offset",
    [
        UTC,
        timezone(timedelta(hours=5, minutes=30)),
        timezone(timedelta(hours=-7)),
        timezone(timedelta(hours=14)),
        timezone(timedelta(hours=-14)),
    ],
    ids=["utc", "positive-half-hour", "negative", "max-positive", "max-negative"],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_aware_datetime_parameters_preserve_the_instant(
    test_config: Config, offset: timezone
):
    value = datetime(2024, 2, 29, 12, 34, 56, 654321, tzinfo=offset)

    async with Connection(test_config.connection_string) as connection:
        returned = await round_trip_parameter(connection, value)

    assert type(returned) is datetime
    assert returned.tzinfo is not None
    assert returned.astimezone(UTC) == value.astimezone(UTC)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_aware_datetime_near_midnight_preserves_utc_date_rollover(
    test_config: Config,
):
    value = datetime(
        2024,
        1,
        1,
        0,
        15,
        tzinfo=timezone(timedelta(hours=5, minutes=30)),
    )

    async with Connection(test_config.connection_string) as connection:
        returned = await round_trip_parameter(connection, value)

    assert returned == datetime(2023, 12, 31, 18, 45, tzinfo=UTC)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_datetime_subclass_is_not_converted_to_date(test_config: Config):
    class DateTimeSubclass(datetime):
        pass

    value = DateTimeSubclass(
        2024,
        2,
        29,
        12,
        34,
        56,
        123456,
        tzinfo=timezone(timedelta(hours=5, minutes=30)),
    )

    async with Connection(test_config.connection_string) as connection:
        returned = await round_trip_parameter(connection, value)

    assert type(returned) is datetime
    assert returned.tzinfo is not None
    assert returned.astimezone(UTC) == value.astimezone(UTC)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_date_subclass_remains_a_date(test_config: Config):
    class DateSubclass(date):
        pass

    value = DateSubclass(2024, 2, 29)

    async with Connection(test_config.connection_string) as connection:
        returned = await round_trip_parameter(connection, value)

    assert type(returned) is date
    assert returned == value


@pytest.mark.integration
@pytest.mark.asyncio
async def test_datetime_with_timezone_returning_none_is_treated_as_naive(
    test_config: Config,
):
    class NoOffsetTimezone(tzinfo):
        def utcoffset(self, dt):
            return None

    value = datetime(2024, 2, 29, 12, 34, 56, tzinfo=NoOffsetTimezone())

    async with Connection(test_config.connection_string) as connection:
        returned = await round_trip_parameter(connection, value)

    assert type(returned) is datetime
    assert returned.tzinfo is None
    assert returned == value.replace(tzinfo=None)


@pytest.mark.parametrize(
    "offset",
    [
        timedelta(seconds=1),
        timedelta(seconds=-1),
        timedelta(minutes=1, microseconds=1),
        timedelta(hours=14, minutes=1),
        timedelta(hours=-14, minutes=-1),
    ],
    ids=[
        "positive-seconds",
        "negative-seconds",
        "fractional-minute",
        "past-max-positive",
        "past-max-negative",
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_unrepresentable_datetimeoffsets_are_rejected(
    test_config: Config, offset: timedelta
):
    value = datetime(2024, 2, 29, 12, 34, tzinfo=timezone(offset))

    async with Connection(test_config.connection_string) as connection:
        with pytest.raises(ValueError, match="Timezone offset"):
            await round_trip_parameter(connection, value)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_utcoffset_exceptions_are_not_silently_ignored(test_config: Config):
    class BrokenTimezone(tzinfo):
        def utcoffset(self, dt):
            raise RuntimeError("utcoffset failed")

    value = datetime(2024, 2, 29, 12, 34, tzinfo=BrokenTimezone())

    async with Connection(test_config.connection_string) as connection:
        with pytest.raises(RuntimeError, match="utcoffset failed"):
            await round_trip_parameter(connection, value)

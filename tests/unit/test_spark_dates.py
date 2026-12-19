"""Spark-dependent tests for native UTC timestamp expressions."""

from __future__ import annotations

import datetime as dt

import pytest

pytestmark = pytest.mark.spark


def test_to_utc_ts_expr_naive_equals_utc_regardless_of_session_tz(spark_session):
    """Naive ISO text is UTC even when the session time zone is not UTC."""
    from fabric_utils.utils.dates import to_utc_ts_expr

    previous = spark_session.conf.get('spark.sql.session.timeZone')
    spark_session.conf.set('spark.sql.session.timeZone', 'Asia/Tokyo')
    try:
        df = spark_session.createDataFrame(
            [('2024-06-15T10:30:00',), ('2024-06-15T10:30:00Z',), ('2024-06-15',), ('garbage',), ('',), (None,)],
            'ts: string',
        )
        rows = df.select(to_utc_ts_expr('ts').cast('long').alias('e')).collect()
    finally:
        spark_session.conf.set('spark.sql.session.timeZone', previous)
    epochs = [r['e'] for r in rows]
    assert epochs[0] == epochs[1] == 1718447400
    assert epochs[2] == 1718409600
    assert epochs[3:] == [None, None, None]


def test_to_utc_ts_expr_offset_inputs_are_independent_of_session_tz(spark_session):
    from fabric_utils.utils.dates import to_utc_ts_expr

    values = [
        '2024-01-02',
        '2024-01-02T03:04:05',
        '2024-01-02T03:04:05+01:00',
        '2024-01-02 03:04:05.123456Z',
        '2024-01-02T03:04:05+0100',
        '2024-01',
    ]
    df = spark_session.createDataFrame([(value,) for value in values], 'ts: string')
    previous = spark_session.conf.get('spark.sql.session.timeZone')
    results = []
    try:
        for zone in ('UTC', 'America/New_York'):
            spark_session.conf.set('spark.sql.session.timeZone', zone)
            results.append(
                [row['epoch'] for row in df.select(to_utc_ts_expr('ts').cast('long').alias('epoch')).collect()]
            )
    finally:
        spark_session.conf.set('spark.sql.session.timeZone', previous)

    assert results[0] == results[1]
    assert results[0] == [1704153600, 1704164645, 1704161045, 1704164645, 1704161045, None]


def _micros(*args: int) -> int:
    instant = dt.datetime(*args, tzinfo=dt.UTC)
    epoch = dt.datetime(1970, 1, 1, tzinfo=dt.UTC)
    return (instant - epoch) // dt.timedelta(microseconds=1)


CASES: list[tuple[str | None, int | None]] = [
    ('2025-03-01T10:00:00+02:00', _micros(2025, 3, 1, 8)),
    ('2025-03-01T10:00:00Z', _micros(2025, 3, 1, 10)),
    # Regression: minute-precision times got '+00:00' appended, which Spark cannot parse, so they became NULL.
    ('2025-03-01 10:00', _micros(2025, 3, 1, 10)),
    ('2025-03-01T10:00', _micros(2025, 3, 1, 10)),
    ('2025-03-01T10:00+02:00', _micros(2025, 3, 1, 8)),
    ('2025-03-01T10:00Z', _micros(2025, 3, 1, 10)),
    ('2025-03-01T10:00:00.123456', _micros(2025, 3, 1, 10, 0, 0, 123456)),
    ('2025-03-01', _micros(2025, 3, 1)),
    ('  2025-03-01  ', _micros(2025, 3, 1)),
    ('', None),
    ('bad', None),
    (None, None),
]


def test_to_utc_ts_expr_input_forms_to_utc_micros(spark_session):
    """Naive and date-only values are UTC even when the session time zone is not."""
    from pyspark.sql import functions as F

    from fabric_utils.utils.dates import to_utc_ts_expr

    previous = spark_session.conf.get('spark.sql.session.timeZone')
    spark_session.conf.set('spark.sql.session.timeZone', 'America/New_York')
    try:
        df = spark_session.createDataFrame([(i, raw) for i, (raw, _) in enumerate(CASES)], 'i int, raw string')
        # unix_micros is an absolute instant, so neither the session nor the driver time zone takes part.
        rows = df.select('i', F.unix_micros(to_utc_ts_expr('raw')).alias('us')).orderBy('i').collect()
    finally:
        spark_session.conf.set('spark.sql.session.timeZone', previous)

    actual = {CASES[row['i']][0]: row['us'] for row in rows}
    assert actual == dict(CASES)


def test_to_utc_ts_expr_accepts_column(spark_session):
    from pyspark.sql import functions as F

    from fabric_utils.utils.dates import to_utc_ts_expr

    df = spark_session.createDataFrame([('2025-03-01T10:00:00Z',)], 'raw string')
    row = df.select(F.unix_micros(to_utc_ts_expr(F.col('raw'))).alias('us')).collect()[0]
    assert row['us'] == _micros(2025, 3, 1, 10)

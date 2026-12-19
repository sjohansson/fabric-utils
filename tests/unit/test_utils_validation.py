from __future__ import annotations

import datetime as dt

import pytest

from fabric_utils.utils.validation import coerce_int, coerce_utc_timestamp


def test_coerce_utc_timestamp_accepts_multiple_inputs():
    now = dt.datetime(2025, 1, 2, 3, 4, 5, tzinfo=dt.UTC)
    assert coerce_utc_timestamp(now) == now

    iso_value = '2025-01-02T03:04:05Z'
    parsed = coerce_utc_timestamp(iso_value)
    assert parsed == now

    epoch_seconds = now.timestamp()
    from_epoch = coerce_utc_timestamp(epoch_seconds)
    assert from_epoch == now

    naive = dt.datetime(2025, 1, 2, 3, 4, 5)
    normalized = coerce_utc_timestamp(naive)
    assert normalized.tzinfo == dt.UTC


def test_coerce_utc_timestamp_rejects_invalid_values():
    with pytest.raises(ValueError):
        coerce_utc_timestamp('not-a-date')

    with pytest.raises(TypeError):
        coerce_utc_timestamp(object())


@pytest.mark.parametrize('value', [True, float('nan'), float('inf'), 1e30])
def test_coerce_utc_timestamp_rejects_invalid_numeric_timestamps(value):
    with pytest.raises(TypeError if isinstance(value, bool) else ValueError):
        coerce_utc_timestamp(value)


def test_coerce_utc_timestamp_treats_whitespace_as_empty():
    with pytest.raises(ValueError, match='null/empty'):
        coerce_utc_timestamp('   ')
    default = dt.datetime(2025, 5, 6, tzinfo=dt.UTC)
    assert coerce_utc_timestamp('   ', allow_none=True, default=default) is default


def test_coerce_utc_timestamp_allow_none_default():
    default = dt.datetime(2025, 5, 6, tzinfo=dt.UTC)
    assert coerce_utc_timestamp(None, allow_none=True, default=default) is default


def test_coerce_int_accepts_int_like_inputs():
    assert coerce_int(10) == 10
    assert coerce_int('42') == 42
    assert coerce_int('-7') == -7
    assert coerce_int(' 15 ') == 15


def test_coerce_int_rejects_invalid_inputs():
    with pytest.raises(ValueError):
        coerce_int(None)

    with pytest.raises(TypeError):
        coerce_int(True)

    with pytest.raises(TypeError):
        coerce_int(3.14)

    with pytest.raises(ValueError):
        coerce_int('abc')


def test_coerce_int_allow_none_and_blank_default():
    assert coerce_int(None, allow_none=True, default=99) == 99
    assert coerce_int('   ', allow_none=True, default=5) == 5


def test_coerce_utc_timestamp_accepts_date_as_midnight_utc():
    assert coerce_utc_timestamp(dt.date(2025, 1, 2)) == dt.datetime(2025, 1, 2, tzinfo=dt.UTC)


def test_coerce_utc_timestamp_accepts_any_real_epoch():
    """Regression: only ``int`` and ``float`` were accepted, so numpy and pandas scalars raised TypeError."""
    from fractions import Fraction

    assert coerce_utc_timestamp(Fraction(0)) == dt.datetime(1970, 1, 1, tzinfo=dt.UTC)
    assert coerce_utc_timestamp(Fraction(3, 2)) == dt.datetime(1970, 1, 1, 0, 0, 1, 500000, tzinfo=dt.UTC)


def test_coerce_utc_timestamp_accepts_numpy_integer_when_available():
    np = pytest.importorskip('numpy')
    assert coerce_utc_timestamp(np.int64(86400)) == dt.datetime(1970, 1, 2, tzinfo=dt.UTC)


def test_coerce_utc_timestamp_rejects_a_literal_outside_the_datetime_range():
    """Regression: the UTC conversion of a boundary date with an offset escaped as OverflowError."""
    with pytest.raises(ValueError, match='Invalid ISO-8601 timestamp literal'):
        coerce_utc_timestamp('0001-01-01T00:00:00+02:00')

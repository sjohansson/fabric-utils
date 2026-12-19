from __future__ import annotations

import datetime as dt
import time

import pytest

from fabric_utils.utils.dates import iso_utc, now_utc, parse_iso_utc


def test_now_utc_timezone_aware():
    t = now_utc()
    assert t.tzinfo is not None and t.utcoffset() == dt.timedelta(0)


def test_parse_iso_utc_handles_z_and_offset():
    z = parse_iso_utc('2024-01-02T03:04:05Z')
    off = parse_iso_utc('2024-01-02T04:04:05+01:00')
    assert z and z.tzinfo is not None
    assert off and off.tzinfo is not None
    # Values represent same instant
    assert z.astimezone(dt.UTC) == off.astimezone(dt.UTC)


def test_iso_utc_renders_z():
    d = dt.datetime(2024, 1, 2, 3, 4, 5)
    s = iso_utc(d)
    assert s.endswith('Z')


@pytest.mark.skipif(not hasattr(time, 'tzset'), reason='needs time.tzset (POSIX)')
def test_naive_iso_equals_utc(monkeypatch):
    try:
        for tz in ('UTC', 'America/New_York', 'Asia/Tokyo'):
            monkeypatch.setenv('TZ', tz)
            time.tzset()
            naive = parse_iso_utc('2024-06-15T10:30:00')
            explicit = parse_iso_utc('2024-06-15T10:30:00Z')
            assert naive == explicit
            assert naive is not None and naive.utcoffset() == dt.timedelta(0)
            assert iso_utc(dt.datetime(2024, 6, 15, 10, 30)) == '2024-06-15T10:30:00Z'
    finally:
        monkeypatch.undo()
        time.tzset()


def test_parse_iso_utc_invalid_and_empty():
    assert parse_iso_utc('') is None
    assert parse_iso_utc(None) is None
    assert parse_iso_utc('not a date') is None


def test_parse_iso_utc_returns_none_for_non_string():
    """Regression: ``s.strip()`` ran before the ``try`` and raised AttributeError."""
    assert parse_iso_utc(20250301) is None  # type: ignore[arg-type]
    assert parse_iso_utc('   ') is None


@pytest.mark.parametrize(
    ('raw', 'kind'),
    [
        ('2025-03-01T10:00:00+02:00', 'offset'),
        ('2025-03-01T10:00:00Z', 'offset'),
        ('2025-03-01T10:00:00.5-0530', 'offset'),
        ('2025-03-01 10:00', 'naive'),
        ('2025-03-01T10:00:00.123456', 'naive'),
        ('2025-03-01', 'date'),
        ('  2025-03-01  ', 'date'),
        ('bad', 'naive'),
    ],
)
def test_to_utc_ts_expr_classification_regexes(raw, kind):
    """Mirror the Spark ``rlike`` classification in ``to_utc_ts_expr`` (both are unanchored searches)."""
    import re

    from fabric_utils.utils.dates import _DATE_ONLY, _OFFSET_SUFFIX

    text = raw.strip()
    is_date = re.search(_DATE_ONLY, text) is not None
    has_offset = not is_date and re.search(_OFFSET_SUFFIX, text) is not None
    assert ('date' if is_date else 'offset' if has_offset else 'naive') == kind


@pytest.mark.parametrize('text', ['0001-01-01T00:00:00+02:00', '9999-12-31T23:59:59-05:00'])
def test_parse_iso_utc_returns_none_when_the_utc_conversion_overflows(text):
    """Regression: a boundary date with an offset raised OverflowError instead of returning None."""
    assert parse_iso_utc(text) is None

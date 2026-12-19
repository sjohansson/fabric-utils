"""Datetime helpers focused on UTC-aware timestamps for notebooks and pipelines.

Naive datetimes and naive ISO-8601 strings are always interpreted as UTC —
never in the host time zone — so results are identical on a developer laptop,
in CI and inside a Fabric Spark session. Python parsing accepts ISO dates and
datetimes with ``T`` or space separators, optional ``Z`` or numeric offsets;
Spark parsing accepts date-only strings and timestamp strings with optional
seconds/fractions, ``Z`` or numeric offsets after the time.
"""

from __future__ import annotations

import datetime as dt
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import Column

__all__ = ['iso_utc', 'now_utc', 'parse_iso_utc', 'to_utc_ts_expr']


def now_utc() -> dt.datetime:
    """Return the current timezone-aware UTC datetime."""
    return dt.datetime.now(dt.UTC)


def parse_iso_utc(s: str | None) -> dt.datetime | None:
    """Parse an ISO-8601 string to a UTC-aware datetime.

    Accepts ISO dates and datetimes with ``T`` or space separators, trailing
    ``Z`` or explicit numeric offsets; values without an offset are treated as
    UTC. Returns ``None`` on parse failure, when ``s`` is empty or blank, or
    when ``s`` is not a string.

    Use it to read a timestamp from a parameter or a file without worrying about the host time zone.

    Examples
    --------
    >>> parse_iso_utc('2025-03-01T10:00:00+02:00')
    datetime.datetime(2025, 3, 1, 8, 0, tzinfo=datetime.timezone.utc)
    >>> parse_iso_utc('2025-03-01 10:00')
    datetime.datetime(2025, 3, 1, 10, 0, tzinfo=datetime.timezone.utc)
    >>> parse_iso_utc('not a date') is None
    True
    """
    if not isinstance(s, str) or not s.strip():
        return None
    text = s.strip()
    if text.endswith('z'):
        text = text[:-1] + '+00:00'
    try:
        parsed = dt.datetime.fromisoformat(text)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=dt.UTC)
        # The conversion overflows for a boundary date with an offset, such as 0001-01-01T00:00+02:00.
        return parsed.astimezone(dt.UTC)
    except (TypeError, ValueError, OverflowError):
        return None


def iso_utc(d: dt.datetime) -> str:
    """Render a datetime as ISO-8601 UTC with trailing "Z".

    Naive datetimes are treated as UTC. Use it to write timestamps in logs and payloads in one stable format.

    Examples
    --------
    >>> import datetime as dt
    >>> iso_utc(dt.datetime(2025, 3, 1, 8, 0, 5))
    '2025-03-01T08:00:05Z'
    >>> iso_utc(dt.datetime(2025, 3, 1, 10, 0, tzinfo=dt.timezone(dt.timedelta(hours=2))))
    '2025-03-01T08:00:00Z'
    """
    if d.tzinfo is None:
        d = d.replace(tzinfo=dt.UTC)
    return d.astimezone(dt.UTC).isoformat().replace('+00:00', 'Z')


_OFFSET_SUFFIX = r'\d{2}:\d{2}(:\d{2}(\.\d+)?)?\s*([Zz]|[+-]\d{2}(:?\d{2})?)$'
_DATE_ONLY = r'^\d{4}-\d{2}-\d{2}$'
# Spark parses ``HH:mm`` alone but not ``HH:mm`` followed by a zone, so minute-precision times get ``:00`` seconds.
_MINUTES_ONLY = r'^(\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2})(\s*(?:[Zz]|[+-]\d{2}(?::?\d{2})?)?)$'


def to_utc_ts_expr(col: str | Column) -> Column:
    """Return a Spark expression that parses ISO-8601 text as a UTC timestamp.

    Naive values are interpreted as UTC. NULL, blank, and unparseable values
    return NULL.

    Use it to parse a text column of mixed ISO-8601 formats into a proper timestamp column.

    Examples
    --------
    >>> df = spark.createDataFrame([('2025-03-01T10:00:00+02:00',), ('2025-03-01',), ('bad',)], ['raw'])  # doctest: +SKIP
    >>> df.select(to_utc_ts_expr('raw').alias('ts')).collect()  # doctest: +SKIP
    [Row(ts=datetime.datetime(2025, 3, 1, 8, 0)), Row(ts=datetime.datetime(2025, 3, 1, 0, 0)), Row(ts=None)]
    """
    from pyspark.sql import functions as F

    text = F.regexp_replace(F.trim(F.col(col) if isinstance(col, str) else col), _MINUTES_ONLY, '$1:00$2')
    is_date = text.rlike(_DATE_ONLY)
    has_offset = ~is_date & text.rlike(_OFFSET_SUFFIX)
    with_utc_offset = F.when(is_date, F.concat(text, F.lit('T00:00:00+00:00'))).otherwise(
        F.concat(text, F.lit('+00:00'))
    )
    return F.when(text.isNull() | (text == ''), F.lit(None).cast('timestamp')).otherwise(
        F.when(has_offset, F.try_to_timestamp(text)).otherwise(F.try_to_timestamp(with_utc_offset))
    )

"""Input validation helpers shared across notebooks and pipelines."""

from __future__ import annotations

import datetime as dt
import math
import re
from numbers import Integral, Real
from typing import Any

from .dates import parse_iso_utc

__all__ = ['coerce_int', 'coerce_utc_timestamp']

_INT_PATTERN = re.compile(r'^[+-]?\d+$')


def coerce_utc_timestamp(
    value: Any,
    *,
    allow_none: bool = False,
    default: dt.datetime | None = None,
) -> dt.datetime | None:
    """Accept a timestamp as a datetime, date, ISO string or epoch seconds and always get a UTC-aware datetime back.

    Parameters
    ----------
    value : Any
        Candidate timestamp: a ``datetime`` (naive means UTC), a ``date``
        (midnight UTC), an ISO-8601 string, or epoch seconds as any
        ``numbers.Real`` (``int``, ``float``, numpy and pandas scalars).
    allow_none : bool
        When ``True`` and ``value`` is ``None`` or an empty or whitespace-only
        string, return ``default``.
    default : datetime | None
        Value returned when ``allow_none`` is ``True`` and ``value`` is empty.

    Returns
    -------
    datetime | None
        A timezone-aware ``datetime`` normalized to UTC, or ``default`` for an
        empty value when ``allow_none`` is ``True``.

    Raises
    ------
    ValueError
        If the input cannot be interpreted as a timestamp.
    TypeError
        If the input type is unsupported or is a boolean.

    Examples
    --------
    >>> coerce_utc_timestamp('2025-03-01T10:00:00+01:00')
    datetime.datetime(2025, 3, 1, 9, 0, tzinfo=datetime.timezone.utc)
    >>> coerce_utc_timestamp(0)
    datetime.datetime(1970, 1, 1, 0, 0, tzinfo=datetime.timezone.utc)
    >>> coerce_utc_timestamp(dt.date(2025, 1, 2))
    datetime.datetime(2025, 1, 2, 0, 0, tzinfo=datetime.timezone.utc)
    >>> coerce_utc_timestamp('', allow_none=True) is None
    True
    >>> coerce_utc_timestamp('nope')
    Traceback (most recent call last):
        ...
    ValueError: Invalid ISO-8601 timestamp literal: 'nope'

    """
    if isinstance(value, str):
        value = value.strip()

    if value is None or value == '':
        if allow_none:
            return default
        raise ValueError('Timestamp value must not be null/empty')

    ts: dt.datetime

    if isinstance(value, bool):
        raise TypeError('Boolean values are not valid timestamps')
    if isinstance(value, dt.datetime):
        ts = value
    elif isinstance(value, dt.date):
        ts = dt.datetime(value.year, value.month, value.day, tzinfo=dt.UTC)
    elif isinstance(value, Real):
        try:
            timestamp = float(value)
            if not math.isfinite(timestamp):
                raise ValueError(f'Invalid epoch timestamp: {value!r}')
            ts = dt.datetime.fromtimestamp(timestamp, tz=dt.UTC)
        except (OverflowError, OSError, ValueError) as exc:
            raise ValueError(f'Invalid epoch timestamp {value!r}: {exc}') from exc
    elif isinstance(value, str):
        parsed = parse_iso_utc(value)
        if not parsed:
            raise ValueError(f'Invalid ISO-8601 timestamp literal: {value!r}')
        ts = parsed
    else:
        raise TypeError(f'Timestamp must be datetime, date, ISO string, or epoch seconds; got {type(value).__name__}')

    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=dt.UTC)

    # Normalize to UTC to guard against downstream mixups
    return ts.astimezone(dt.UTC)


def coerce_int(
    value: Any,
    *,
    allow_none: bool = False,
    default: int | None = None,
) -> int | None:
    """Read an integer from a parameter or config value, rejecting floats and booleans so typos surface early.

    Parameters
    ----------
    value : Any
        Candidate integer (int-like or numeric string).
    allow_none : bool
        When ``True`` and ``value`` is ``None`` or an empty or whitespace-only
        string, return ``default``.
    default : int | None
        Value returned when ``allow_none`` is ``True`` and ``value`` is empty.

    Returns
    -------
    int | None
        The integer, or ``default`` for an empty value when ``allow_none`` is ``True``.

    Raises
    ------
    ValueError
        If the input is empty when ``allow_none`` is ``False`` or a string is non-numeric.
    TypeError
        If the input cannot be represented as an integer.

    Examples
    --------
    >>> coerce_int(' 42 ')
    42
    >>> coerce_int('', allow_none=True, default=7)
    7
    >>> coerce_int(1.5)
    Traceback (most recent call last):
        ...
    TypeError: Integer must be an int-like type or numeric string; got float

    """
    if value in (None, ''):
        if allow_none:
            return default
        raise ValueError('Integer value must not be null/empty')

    if isinstance(value, bool):
        raise TypeError('Boolean values are not valid integers')

    if isinstance(value, Integral):
        return int(value)

    if isinstance(value, str):
        candidate = value.strip()
        if not candidate:
            if allow_none:
                return default
            raise ValueError('Integer value must not be blank')
        if _INT_PATTERN.fullmatch(candidate):
            return int(candidate)
        raise ValueError(f'Integer string must contain only digits and an optional sign; got {value!r}')

    raise TypeError(f'Integer must be an int-like type or numeric string; got {type(value).__name__}')

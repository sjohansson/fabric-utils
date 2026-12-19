"""Bounded retry with exponential backoff for transient SQL Server errors.

Transient failures are recognised from the ``pyodbc`` error payload: the
SQLSTATE (first ``args`` element) and the SQL Server error number embedded in
the driver message (``... (40613) (SQLExecDirectW)``). Errors wrapped by
SQLAlchemy (``DBAPIError.orig``) or chained via ``__cause__`` are unwrapped
before inspection.
"""

from __future__ import annotations

import logging
import re
from typing import TYPE_CHECKING

from fabric_utils.utils._retry import RetryPolicy
from fabric_utils.utils._retry import retry_call as _retry_call

if TYPE_CHECKING:
    from collections.abc import Callable

__all__ = [
    'TRANSIENT_ERROR_NUMBERS',
    'TRANSIENT_SQLSTATES',
    'RetryPolicy',
    'is_transient_error',
    'retry_call',
]

logger = logging.getLogger(__name__)

#: ODBC SQLSTATEs that indicate a connectivity or timeout problem worth retrying.
TRANSIENT_SQLSTATES: frozenset[str] = frozenset({'08001', '08S01', 'HYT00', 'HYT01'})

#: SQL Server / Azure SQL error numbers that Microsoft documents as transient.
TRANSIENT_ERROR_NUMBERS: frozenset[int] = frozenset(
    {40613, 40197, 40501, 49918, 49919, 49920, 10928, 10929, 4060, 233, 64},
)

# The ODBC driver appends the native SQL Server error number as '(NNNN) (SQLFunctionName)'.
# Anchoring on that suffix avoids matching numbers inside echoed data values.
_ERROR_NUMBER_RE = re.compile(r'\((\d+)\)\s*\(SQL[A-Za-z]+\)')


def _error_candidates(exc: BaseException) -> list[BaseException]:
    """Unwrap SQLAlchemy / chained exceptions into the list of errors to inspect."""
    seen: list[BaseException] = []
    current: BaseException | None = exc
    while current is not None and current not in seen and len(seen) < 8:
        seen.append(current)
        orig = getattr(current, 'orig', None)
        current = orig if isinstance(orig, BaseException) else current.__cause__
    return seen


def _sqlstate_and_message(exc: BaseException) -> tuple[str | None, str]:
    args = getattr(exc, 'args', ())
    sqlstate = args[0] if args and isinstance(args[0], str) else None
    message = args[1] if len(args) > 1 and isinstance(args[1], str) else str(exc)
    return sqlstate, message


def is_transient_error(exc: BaseException) -> bool:
    """Return True when the error is a documented transient SQL Server / ODBC failure.

    Parameters
    ----------
    exc : BaseException
        The exception raised by ``pyodbc`` or SQLAlchemy.
    """
    for candidate in _error_candidates(exc):
        sqlstate, message = _sqlstate_and_message(candidate)
        if sqlstate and sqlstate.upper() in TRANSIENT_SQLSTATES:
            return True
        for number in _ERROR_NUMBER_RE.findall(message):
            if int(number) in TRANSIENT_ERROR_NUMBERS:
                return True
    return False


def retry_call[T](
    func: Callable[[int], T],
    *,
    policy: RetryPolicy,
    description: str = 'operation',
    is_retryable: Callable[[BaseException], bool] = is_transient_error,
    log: logging.Logger | None = None,
) -> T:
    """Run ``func(attempt)`` with ``policy``, retrying transient SQL errors by default.

    Thin wrapper over :func:`fabric_utils.utils._retry.retry_call` that defaults ``is_retryable`` to
    :func:`is_transient_error`.
    """
    return _retry_call(func, policy=policy, description=description, is_retryable=is_retryable, log=log or logger)

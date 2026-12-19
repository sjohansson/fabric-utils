"""Bounded retry with exponential backoff, shared by every subpackage (Spark-free).

``RetryPolicy`` and ``retry_call`` are transport-agnostic. ``is_delta_conflict`` recognises the Delta
optimistic-concurrency exceptions that are worth retrying, by class name, without importing Delta.
"""

from __future__ import annotations

import logging
import random
import re
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Callable

__all__ = [
    'DELTA_CONFLICT_EXCEPTIONS',
    'RetryPolicy',
    'is_delta_conflict',
    'retry_call',
]

logger = logging.getLogger(__name__)

#: Delta commit conflicts that a retry can resolve. ``ConcurrentTransactionException`` (two streams sharing a
#: checkpoint) and ``ProtocolChangedException`` are setup or upgrade errors and are deliberately excluded.
DELTA_CONFLICT_EXCEPTIONS: frozenset[str] = frozenset(
    {
        'ConcurrentAppendException',
        'ConcurrentDeleteReadException',
        'ConcurrentDeleteDeleteException',
        'MetadataChangedException',
    },
)

_DELTA_CONFLICT_RE = re.compile(
    r'(?<![A-Za-z0-9_])(' + '|'.join(sorted(DELTA_CONFLICT_EXCEPTIONS)) + r')(?![A-Za-z0-9_])'
)


@dataclass(slots=True)
class RetryPolicy:
    """Retry parameters for connection establishment and idempotent statements.

    Parameters
    ----------
    max_attempts : int
        Total number of attempts including the first one. ``1`` disables retries.
    base_delay : float
        Delay in seconds before the first retry; doubles on every attempt.
    max_delay : float
        Upper bound for a single backoff delay (before jitter).
    jitter : float
        Fraction of the delay randomly added or subtracted (``0.25`` = +/-25%).
    sleep : Callable[[float], None]
        Sleep function, replaceable in tests.
    """

    max_attempts: int = 3
    base_delay: float = 1.0
    max_delay: float = 30.0
    jitter: float = 0.25
    sleep: Callable[[float], None] = field(default=time.sleep, repr=False, compare=False)

    def __post_init__(self) -> None:
        """Validate bounds."""
        if self.max_attempts < 1:
            raise ValueError('max_attempts must be >= 1')
        if self.base_delay < 0 or self.max_delay < 0:
            raise ValueError('delays must be >= 0')
        if not 0 <= self.jitter <= 1:
            raise ValueError('jitter must be between 0 and 1')

    def backoff(self, attempt: int, *, rng: random.Random | None = None) -> float:
        """Return the delay in seconds to wait after the given (1-based) failed attempt."""
        delay = min(self.max_delay, self.base_delay * (2 ** (attempt - 1)))
        if self.jitter and delay > 0:
            spread = (rng or random).uniform(-self.jitter, self.jitter)
            delay = max(0.0, delay * (1 + spread))
        return delay


def is_delta_conflict(exc: BaseException) -> bool:
    """Return True when the error is a retryable Delta optimistic-concurrency conflict.

    Matches on the class name of the exception and its base classes, then on the exception text, because
    PySpark and Spark Connect surface Java exceptions wrapped (``io.delta.exceptions.ConcurrentAppendException:
    ...``). Delta is never imported.

    Parameters
    ----------
    exc : BaseException
        The exception raised by a Delta write.
    """
    if any(cls.__name__ in DELTA_CONFLICT_EXCEPTIONS for cls in type(exc).__mro__):
        return True
    return _DELTA_CONFLICT_RE.search(str(exc)) is not None


def retry_call[T](
    func: Callable[[int], T],
    *,
    policy: RetryPolicy,
    description: str = 'operation',
    is_retryable: Callable[[BaseException], bool],
    log: logging.Logger | None = None,
) -> T:
    """Invoke ``func(attempt)`` until it succeeds, the policy is exhausted or a non-retryable error occurs.

    Parameters
    ----------
    func : Callable[[int], T]
        Operation to run; receives the 1-based attempt number.
    policy : RetryPolicy
        Retry bounds and backoff parameters.
    description : str
        Label used in log messages.
    is_retryable : Callable[[BaseException], bool]
        Predicate deciding whether an exception warrants another attempt (required). An exception with a numeric
        ``retry_after`` attribute (seconds) raises the delay to at least that value.
    log : logging.Logger | None
        Logger for retry warnings (defaults to this module's logger).

    Returns
    -------
    T
        The value returned by the first successful attempt.
    """
    log = log or logger
    attempt = 0
    while True:
        attempt += 1
        try:
            return func(attempt)
        except Exception as exc:
            if attempt >= policy.max_attempts or not is_retryable(exc):
                raise
            delay = policy.backoff(attempt)
            hint = getattr(exc, 'retry_after', None)
            if isinstance(hint, int | float) and not isinstance(hint, bool) and hint > delay:
                delay = float(hint)  # a server-provided Retry-After wins over a shorter backoff
            log.warning(
                '%s failed on attempt %d/%d with transient error %s: %s; retrying in %.2fs',
                description,
                attempt,
                policy.max_attempts,
                type(exc).__name__,
                _summarise(exc),
                delay,
            )
            policy.sleep(delay)


def _summarise(exc: BaseException, limit: int = 200) -> str:
    text: Any = str(exc).replace('\n', ' ')
    return text if len(text) <= limit else text[: limit - 3] + '...'

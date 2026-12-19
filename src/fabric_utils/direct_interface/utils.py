"""High-level helper for executing Direct queries via pooled SQLAlchemy engines."""

from __future__ import annotations

import contextlib
import json
import logging
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from .connection import DirectEngineFactory
from .retry import RetryPolicy, is_transient_error, retry_call

if TYPE_CHECKING:  # pragma: no cover - optional import for type checking
    from collections.abc import Iterable, Sequence

    from sqlalchemy.engine import Engine

__all__ = [
    'DirectDatabaseClient',
    'DirectQueryResult',
    'run_direct_call',
    'run_direct_query',
]

logger = logging.getLogger(__name__)


@dataclass(slots=True)
class DirectQueryResult:
    """Container for a single result set coming back from Direct Control."""

    columns: Sequence[str]
    rows: list[tuple[Any, ...]]

    def first_row(self) -> tuple[Any, ...] | None:
        """Get the first row of the result set."""
        return self.rows[0] if self.rows else None

    def first_value(self, index: int = 0) -> Any:
        """Get the first column of the first row."""
        row = self.first_row()
        return None if row is None else row[index]

    def concatenated_text(self) -> str | None:
        """Join the first column of every row into one string.

        SQL Server streams ``FOR JSON`` / ``FOR XML`` output as multiple rows of
        roughly 2033 characters each, so a large document only becomes valid
        once all rows are concatenated in order. ``None`` values are skipped;
        ``bytes`` values are decoded as UTF-8.
        """
        if not self.rows:
            return None
        parts: list[str] = []
        for row in self.rows:
            value = row[0] if row else None
            if value is None:
                continue
            if isinstance(value, (bytes, bytearray)):
                value = value.decode('utf-8')
            elif not isinstance(value, str):
                raise ValueError('First column does not contain text')
            parts.append(value)
        return ''.join(parts)

    def first_value_as_json(self) -> Any:
        """Deserialize the JSON document carried by the first column.

        All rows are concatenated first so that ``FOR JSON`` payloads split by SQL
        Server across multiple rows are parsed correctly. An already-deserialized
        ``dict``/``list`` in the first cell is returned unchanged.
        """
        value = self.first_value()
        if isinstance(value, (dict, list)):
            return value
        if value is not None and not isinstance(value, (str, bytes, bytearray)):
            raise ValueError('First column does not contain JSON text')
        text = self.concatenated_text()
        if text is None:
            return None
        text = text.strip()
        if not text:
            return None
        return json.loads(text)


def _driver_connection(raw_conn: Any) -> Any:
    """Return the DBAPI (pyodbc) connection behind a SQLAlchemy pool proxy."""
    for attribute in ('driver_connection', 'dbapi_connection'):
        candidate = getattr(raw_conn, attribute, None)
        if candidate is not None:
            return candidate
    return raw_conn


class DirectDatabaseClient:
    """Executes Direct statements via the shared pooled SQLAlchemy engine.

    The client is a context manager: inside a ``with`` block it checks out a
    single pooled connection and reuses it for every call, returning it to the
    pool on exit. Outside a block each call borrows and returns its own
    connection. The engine itself is shared process-wide via
    :class:`DirectEngineFactory` and is *not* disposed by the client.

    Parameters
    ----------
    debug : bool
        Enable verbose debug logging.
    engine : Engine | None
        Explicit SQLAlchemy engine (tests / custom pools). Takes precedence. Its connections must
        be in autocommit mode, as :class:`DirectEngineFactory` builds them.
    engine_factory : DirectEngineFactory | None
        Factory to obtain the engine from. Defaults to ``DirectEngineFactory.shared()``.
    retry_policy : RetryPolicy | None
        Policy for retrying *retryable* statements. Defaults to the factory's policy.
    """

    def __init__(
        self,
        *,
        debug: bool = False,
        engine: Engine | None = None,
        engine_factory: DirectEngineFactory | None = None,
        retry_policy: RetryPolicy | None = None,
    ):
        """Database client helper."""
        self.debug = debug
        self._factory: DirectEngineFactory | None = None
        if engine is not None:
            self._engine: Any = engine
        else:
            self._factory = engine_factory or DirectEngineFactory.shared()
            self._engine = self._factory.get_engine()
        if retry_policy is None:
            retry_policy = self._factory.retry_policy if self._factory is not None else RetryPolicy()
        self.retry_policy = retry_policy
        self._held: Any | None = None
        self._hold_connection = False
        self._closed = False
        self.last_attempts = 0

    # Context management ---------------------------------------------------

    def __enter__(self) -> DirectDatabaseClient:
        """Check out one pooled connection and reuse it until the block exits."""
        if self._closed:
            raise RuntimeError('DirectDatabaseClient is closed')
        self._hold_connection = True
        return self

    def __exit__(self, *_exc: object) -> None:
        """Return the held connection to the pool."""
        self.close()

    @property
    def closed(self) -> bool:
        """Whether :meth:`close` has been called."""
        return self._closed

    def close(self) -> None:
        """Release any held connection and mark the client closed."""
        self._release_held()
        self._hold_connection = False
        self._closed = True

    def _release_held(self) -> None:
        held, self._held = self._held, None
        if held is not None:
            try:
                held.close()
            except Exception:  # pragma: no cover - best effort cleanup
                logger.exception('Failed to return Direct Control connection to the pool')

    def _acquire(self) -> tuple[Any, bool]:
        """Return ``(connection, owned)``; ``owned`` means the caller must close it."""
        if self._hold_connection:
            if self._held is None:
                self._held = self._engine.raw_connection()
            return self._held, False
        return self._engine.raw_connection(), True

    # Execution --------------------------------------------------------------

    def execute(
        self,
        query_string: str,
        parameters: Iterable[Any] | None = None,
        *,
        retryable: bool = False,
        timeout: int | None = None,
        label: str | None = None,
    ) -> list[DirectQueryResult]:
        """Execute a Direct statement and return all result sets.

        Parameters
        ----------
        query_string : str
            T-SQL text with ``?`` placeholders.
        parameters : Iterable[Any] | None
            Positional parameters. This client never logs the values; the text of a database
            error, which is logged on failure, can quote one.
        retryable : bool
            Re-execute on transient errors (only for idempotent statements).
            Connection establishment is always retried regardless of this flag.
        timeout : int | None
            Statement timeout in seconds for this call; ``None`` keeps the
            connection default (``direct_control_query_timeout``).
        label : str | None
            Name used in log records (defaults to the first 60 chars of the query).
        """
        if self._closed:
            raise RuntimeError('DirectDatabaseClient is closed')
        param_tuple = tuple(parameters or ())
        name = label or ' '.join(query_string.split())[:60]
        policy = self.retry_policy if retryable else RetryPolicy(max_attempts=1, sleep=lambda _s: None)
        started = time.perf_counter()
        self.last_attempts = 0

        def _attempt(attempt: int) -> list[DirectQueryResult]:
            self.last_attempts = attempt
            return self._execute_once(query_string, param_tuple, timeout=timeout, label=name, attempt=attempt)

        try:
            results = retry_call(_attempt, policy=policy, description=f'Direct Control call {name}', log=logger)
        except Exception as exc:
            logger.error(
                'Direct Control call %s failed after %d attempt(s) in %.1f ms: %s: %s',
                name,
                self.last_attempts,
                (time.perf_counter() - started) * 1000,
                type(exc).__name__,
                exc,
            )
            raise
        logger.info(
            'Direct Control call %s succeeded (attempt %d, %d param(s), %d result set(s), %.1f ms)',
            name,
            self.last_attempts,
            len(param_tuple),
            len(results),
            (time.perf_counter() - started) * 1000,
        )
        return results

    def _execute_once(
        self,
        query_string: str,
        parameters: tuple[Any, ...],
        *,
        timeout: int | None,
        label: str,
        attempt: int,
    ) -> list[DirectQueryResult]:
        if self.debug:
            logger.debug('Executing %s (attempt %d) with %d parameter(s)', label, attempt, len(parameters))
        raw_conn, owned = self._acquire()
        driver_conn = _driver_connection(raw_conn)
        previous_timeout = getattr(driver_conn, 'timeout', None) if timeout is not None else None
        try:
            if timeout is not None:
                driver_conn.timeout = timeout
            cursor = raw_conn.cursor()
            try:
                cursor.execute(query_string, *parameters)
                results: list[DirectQueryResult] = []
                while True:
                    if cursor.description is not None:
                        columns = tuple(col[0] for col in cursor.description)
                        rows = [tuple(row) for row in cursor.fetchall()]
                        results.append(DirectQueryResult(columns=columns, rows=rows))
                    if not cursor.nextset():
                        break
                raw_conn.commit()
                return results
            except Exception as exc:
                self._rollback(raw_conn)
                if not owned and is_transient_error(exc):
                    # A held connection that hit a transport error is unusable; drop it so
                    # the next attempt (if any) checks out a fresh one.
                    self._invalidate_held()
                raise
            finally:
                cursor.close()
        finally:
            if timeout is not None and previous_timeout is not None:
                with contextlib.suppress(Exception):  # connection may already be dead
                    driver_conn.timeout = previous_timeout
            if owned:
                raw_conn.close()

    @staticmethod
    def _rollback(raw_conn: Any) -> None:
        try:
            raw_conn.rollback()
        except Exception:  # pragma: no cover - rollback on a dead connection
            logger.debug('Rollback failed on broken connection', exc_info=True)

    def _invalidate_held(self) -> None:
        held, self._held = self._held, None
        if held is None:
            return
        invalidate = getattr(held, 'invalidate', None)
        try:
            if callable(invalidate):
                invalidate()
            else:
                held.close()
        except Exception:  # pragma: no cover - best effort cleanup
            logger.debug('Failed to invalidate held connection', exc_info=True)

    def execute_scalar(
        self,
        query_string: str,
        parameters: Iterable[Any] | None = None,
        *,
        retryable: bool = False,
        timeout: int | None = None,
        label: str | None = None,
    ) -> Any:
        """Execute a Direct call that returns a single scalar value (last result set, first cell)."""
        results = self.execute(query_string, parameters, retryable=retryable, timeout=timeout, label=label)
        if not results:
            return None
        return results[-1].first_value()

    def execute_json(
        self,
        query_string: str,
        parameters: Iterable[Any] | None = None,
        *,
        retryable: bool = False,
        timeout: int | None = None,
        label: str | None = None,
    ) -> Any:
        """Execute a Direct call whose last result set is a ``FOR JSON`` document."""
        result = self.execute(query_string, parameters, retryable=retryable, timeout=timeout, label=label)
        if not result:
            return None
        try:
            return result[-1].first_value_as_json()
        except json.JSONDecodeError as exc:
            raise ValueError('Direct call did not return valid JSON payload') from exc


def run_direct_call(
    query_string: str,
    parameters: Iterable[Any] | None,
    debug: bool = False,
    *,
    retryable: bool = False,
    timeout: int | None = None,
) -> tuple[Any, ...] | None:
    """Execute a statement and return only the first row of the last result set."""
    client = DirectDatabaseClient(debug=debug)
    result_sets = client.execute(query_string, parameters, retryable=retryable, timeout=timeout)
    if not result_sets:
        return None
    return result_sets[-1].first_row()


def run_direct_query(
    query_string: str,
    debug: bool = False,
    *,
    retryable: bool = False,
    timeout: int | None = None,
) -> list[list[tuple[Any, ...]]]:
    """Execute an arbitrary SQL query and return all result sets as lists of tuples."""
    client = DirectDatabaseClient(debug=debug)
    return [result.rows for result in client.execute(query_string, None, retryable=retryable, timeout=timeout)]

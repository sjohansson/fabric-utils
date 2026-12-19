"""Return failures as values instead of raising, with ``Result``.

Why: in a pipeline notebook an exception in step 3 should not hide what steps 1 and 2 did. Functions in this
library that can fail return a ``Result`` that says whether it worked, carries the data or the error, and records
how long it took.

The fields are ``success``, ``data``, ``error_message``, ``metadata``, ``messages``, ``exception`` and
``duration_ms``. A ``Result`` is truthy when it succeeded::

    res = Result.wrap(int, 'x')
    if not res:
        print(res.error_message)

Use ``Result.wrap`` to turn any function call into a ``Result``, ``unwrap`` or ``raise_for_error`` to get the data
or raise, and ``map`` / ``and_then`` to chain steps. ``Result.wrap_spark_action`` runs a PySpark action and attaches
schema and plan details. What ``success`` means depends on the API: for maintenance it means the run happened (check
``res.data.has_errors``), for DIRECT it means the call ran (check ``metadata['can_proceed']``).

See ``docs/result.md`` for the full guide.
"""

from __future__ import annotations

import contextlib
import io
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, cast

if TYPE_CHECKING:  # pragma: no cover - optional dependency hints
    from collections.abc import Awaitable, Callable

    from pyspark.sql import DataFrame as SparkDataFrame
else:  # Fallback so runtime environments without PySpark keep working
    SparkDataFrame = Any  # type: ignore[assignment]


@dataclass(slots=True)
class SparkActionSummary:
    """Structured diagnostics captured for a PySpark action."""

    action: str
    schema: dict[str, Any] | None = None
    logical_plan: str | None = None

    def as_metadata(self) -> dict[str, Any]:
        """Convert the summary into flat metadata for easy logging/telemetry."""
        payload: dict[str, Any] = {'spark_action': self.action}
        if self.schema is not None:
            payload['spark_schema'] = self.schema
        if self.logical_plan is not None:
            payload['spark_plan'] = self.logical_plan
        return payload


@dataclass(slots=True)
class Result[T]:
    """Envelope describing the outcome of a failable operation."""

    success: bool = True
    data: T | None = None
    error_message: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)
    messages: list[str] = field(default_factory=list)
    exception: Exception | None = None
    duration_ms: float | None = None

    def __bool__(self) -> bool:
        """Boolean truthiness reflects success flag."""
        return self.success

    # Construction helpers -------------------------------------------------

    @classmethod
    def ok(
        cls,
        data: T | None = None,
        *,
        metadata: dict[str, Any] | None = None,
        message: str | None = None,
    ) -> Result[T]:
        """Create a successful result, for functions that want to return data and metadata together.

        Examples
        --------
        >>> res = Result.ok(42, metadata={'source': 'cache'}, message='loaded')
        >>> res.success, res.data, res.metadata, res.messages
        (True, 42, {'source': 'cache'}, ['loaded'])
        """
        resp = cls(success=True, data=data, metadata=dict(metadata or {}))
        if message:
            resp.messages.append(message)
        return resp

    @classmethod
    def failed(
        cls,
        error_message: str,
        *,
        data: T | None = None,
        exception: Exception | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> Result[T]:
        """Create a failed result, for reporting an expected problem without raising.

        Examples
        --------
        >>> res = Result.failed('table not found', metadata={'table': 'dbo.sales'})
        >>> res.success, res.error_message, res.data
        (False, 'table not found', None)
        >>> bool(res)
        False
        """
        return cls(
            success=False,
            data=data,
            error_message=error_message,
            metadata=dict(metadata or {}),
            exception=exception,
        )

    @classmethod
    def from_exception(
        cls,
        exc: Exception,
        *,
        error_message: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> Result[Any]:
        """Create a failed result from an exception."""
        return cls.failed(
            error_message=error_message or str(exc),
            exception=exc,
            metadata=metadata,
        )

    # Mutation helpers -----------------------------------------------------

    def add_message(self, message: str) -> Result[T]:
        """Add a message to the result."""
        self.messages.append(message)
        return self

    def set_metadata(self, **metadata: Any) -> Result[T]:
        """Set metadata key/values on the result."""
        self.metadata.update(metadata)
        return self

    def raise_for_error(self) -> T:
        """Raise an exception if the result indicates failure.

        Returns the ``data`` payload when the result is successful.
        Raises the stored ``exception`` when present, otherwise raises
        ``RuntimeError`` with the ``error_message``.
        """
        if not self.success:
            if self.exception is not None:
                raise self.exception
            raise RuntimeError(self.error_message or 'Operation failed')
        return self.data  # type: ignore[return-value]

    def unwrap(self) -> T:
        """Return the data payload or raise on failure.

        Alias for ``raise_for_error`` following the Rust ``Result`` vocabulary.
        """
        return self.raise_for_error()

    def unwrap_or(self, default: T) -> T:
        """Return the data payload, falling back to *default* on failure.

        Parameters
        ----------
        default:
            Value returned when the result indicates failure **or** when
            ``data`` is ``None``.
        """
        if self.success and self.data is not None:
            return self.data
        return default

    # Functional combinators -----------------------------------------------

    def map[U](self, func: Callable[[T], U]) -> Result[U]:
        """Apply *func* to the data if the result is successful.

        A failed result passes through unchanged.  This mirrors the
        ``map`` combinator found in Rust's ``Result`` and the
        *rustedpy/result* Python library. Exceptions raised by *func*
        propagate, as in Rust's ``map``; use ``and_then`` with
        ``Result.wrap`` to capture them.

        Examples
        --------
        >>> Result.ok(2).map(lambda n: n * 10).data
        20
        >>> Result.failed('boom').map(lambda n: n * 10).error_message
        'boom'
        """
        if not self.success:
            return cast('Result[U]', self)
        return Result(
            data=func(cast('T', self.data)),
            metadata=dict(self.metadata),
            messages=list(self.messages),
            duration_ms=self.duration_ms,
        )

    def and_then[U](self, func: Callable[[T], Result[U]]) -> Result[U]:
        """Chain a result-returning function, short-circuiting on failure.

        If this result is successful, call *func* with the data payload and
        return its ``Result``.  If this result has already failed, propagate
        the failure without calling *func*.  This mirrors the ``and_then`` /
        ``bind`` combinator from Rust and functional Python libraries.

        Examples
        --------
        >>> def parse(text):
        ...     return Result.wrap(int, text)
        >>> Result.ok('7').and_then(parse).data
        7
        >>> Result.failed('no input').and_then(parse).error_message
        'no input'
        """
        if not self.success:
            return cast('Result[U]', self)
        return func(cast('T', self.data))

    # Execution wrappers ---------------------------------------------------

    @classmethod
    def wrap(
        cls,
        func: Callable[..., T],
        *args: Any,
        **kwargs: Any,
    ) -> Result[T]:
        """Wrap a synchronous call in a Result, so an exception becomes a failed result.

        Examples
        --------
        >>> good = Result.wrap(int, '42')
        >>> good.success, good.data
        (True, 42)
        >>> bad = Result.wrap(int, 'abc')
        >>> bad.success, bad.error_message
        (False, "invalid literal for int() with base 10: 'abc'")
        """
        start = time.perf_counter()
        try:
            result = func(*args, **kwargs)
        except Exception as exc:
            response = cls.from_exception(exc)
            return cls._finalize(response, start)

        normalized = cls._normalize_result(result)
        return cls._finalize(normalized, start)

    @classmethod
    async def wrap_async(
        cls,
        func: Callable[..., Awaitable[T]],
        *args: Any,
        **kwargs: Any,
    ) -> Result[T]:
        """Wrap an asynchronous function call in a Result, capturing exceptions."""
        start = time.perf_counter()
        try:
            result = await func(*args, **kwargs)
        except Exception as exc:
            response = cls.from_exception(exc)
            return cls._finalize(response, start)

        normalized = cls._normalize_result(result)
        return cls._finalize(normalized, start)

    @classmethod
    def wrap_spark_action(
        cls,
        dataframe: Any | Callable[[], Any],
        *,
        action: Callable[[Any], T],
        action_name: str | None = None,
        metadata: dict[str, Any] | None = None,
        capture_schema: bool = True,
        capture_plan: bool = False,
        cache_dataframe: bool = False,
        release_cache: bool = True,
    ) -> Result[T]:
        """Execute a PySpark action and capture diagnostics in a result.

        Parameters
        ----------
        dataframe:
            A PySpark DataFrame or a zero-argument callable that builds one.
            The callable form avoids re-using cached global variables in
            notebooks and keeps construction within the measured block.
        action:
            The function that performs the desired action (collect, count,
            write, etc). The callable can itself return a Result, allowing
            callers to provide additional domain-specific payloads.
        action_name:
            Optional override for telemetry metadata. Defaults to the
            function's ``__name__`` attribute when available.
        capture_schema:
            Toggle schema capture based on metadata already present on the
            DataFrame to avoid triggering additional jobs.
        capture_plan:
            Toggle logical plan capture using ``queryExecution`` metadata so
            notebook telemetry can surface the plan text.
        cache_dataframe:
            Cache/persist the DataFrame before executing ``action``. This is a
            common best-practice before issuing multiple actions (for example,
            when ``action`` returns a tuple of values).
        release_cache:
            Whether to unpersist the cached DataFrame in a ``finally`` block
            once the action has completed, avoiding runaway memory usage.
        metadata:
            User supplied metadata merged with Spark diagnostics.

        Examples
        --------
        >>> res = Result.wrap_spark_action(
        ...     lambda: spark.range(10),
        ...     action=lambda df: df.count(),
        ...     action_name='count',
        ... )  # doctest: +SKIP
        >>> res.data, res.metadata['spark_action']  # doctest: +SKIP
        (10, 'count')
        """
        start = time.perf_counter()
        try:
            spark_df = dataframe() if callable(dataframe) else dataframe
        except Exception as exc:
            response = cls.from_exception(exc, metadata=_copy_metadata(metadata))
            return cls._finalize(response, start)

        if spark_df is None:
            response = cls.failed(
                'Spark action builder did not return a DataFrame.',
                metadata=_copy_metadata(metadata),
            )
            return cls._finalize(response, start)

        cached_df = spark_df
        cache_applied = False
        if cache_dataframe:
            persister = getattr(spark_df, 'persist', None) or getattr(spark_df, 'cache', None)
            if callable(persister):
                try:
                    cached_df = persister()
                    cache_applied = True
                except Exception:
                    cached_df = spark_df

        action_label = action_name or getattr(action, '__name__', 'spark_action')

        try:
            result = action(cached_df)
        except Exception as exc:
            spark_meta = _build_spark_metadata(
                cached_df,
                action_label,
                capture_schema=capture_schema,
                capture_plan=capture_plan,
            )
            combined = _merge_metadata(metadata, spark_meta)
            response = cls.from_exception(exc, metadata=combined)
            return cls._finalize(response, start)
        finally:
            if cache_applied and release_cache:
                unpersist = getattr(cached_df, 'unpersist', None)
                if callable(unpersist):
                    with contextlib.suppress(Exception):
                        unpersist()

        spark_meta = _build_spark_metadata(
            cached_df,
            action_label,
            capture_schema=capture_schema,
            capture_plan=capture_plan,
        )
        combined = _merge_metadata(metadata, spark_meta)
        normalized = cls._normalize_result(result, metadata=combined)
        return cls._finalize(normalized, start)

    # Internal helpers -----------------------------------------------------

    @classmethod
    def _normalize_result(
        cls,
        candidate: Result[T] | T,
        *,
        metadata: dict[str, Any] | None = None,
    ) -> Result[T]:
        if isinstance(candidate, cls):
            if metadata:
                candidate.metadata.update(metadata)
            return candidate
        return cls.ok(cast('T', candidate), metadata=metadata)

    @staticmethod
    def _finalize(response: Result[T], start: float) -> Result[T]:
        """Record elapsed time on the result."""
        response.duration_ms = (time.perf_counter() - start) * 1000
        return response


def _copy_metadata(metadata: dict[str, Any] | None) -> dict[str, Any]:
    return dict(metadata or {})


def _merge_metadata(
    base: dict[str, Any] | None,
    extra: dict[str, Any] | None,
) -> dict[str, Any] | None:
    if not base and not extra:
        return None
    merged: dict[str, Any] = {}
    if base:
        merged.update(base)
    if extra:
        merged.update(extra)
    return merged


def _build_spark_metadata(
    dataframe: Any,
    action_name: str,
    *,
    capture_schema: bool,
    capture_plan: bool,
) -> dict[str, Any] | None:
    """Build Spark metadata dict from DataFrame diagnostics."""
    schema = _extract_schema(dataframe) if capture_schema else None
    plan = _extract_plan(dataframe) if capture_plan else None
    summary = SparkActionSummary(
        action=action_name,
        schema=schema,
        logical_plan=plan,
    )
    metadata = summary.as_metadata()
    return metadata


def _extract_schema(dataframe: Any) -> dict[str, Any] | None:
    schema = getattr(dataframe, 'schema', None)
    if schema is None:
        return None
    try:
        if hasattr(schema, 'jsonValue'):
            return schema.jsonValue()
    except Exception:  # pragma: no cover - defensive
        return None
    return None


def _extract_plan(dataframe: Any) -> str | None:
    """Capture the formatted query plan via the public ``explain`` API.

    Works on both classic PySpark and Spark Connect (no ``_jdf`` access).
    """
    explain = getattr(dataframe, 'explain', None)
    if not callable(explain):
        return None
    buffer = io.StringIO()
    try:
        with contextlib.redirect_stdout(buffer):
            explain(mode='formatted')
    except Exception:  # pragma: no cover - defensive
        return None
    text = buffer.getvalue().strip()
    return text or None


__all__ = ['Result', 'SparkActionSummary']

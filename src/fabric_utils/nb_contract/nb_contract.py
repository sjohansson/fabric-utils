"""Utilities for a simple, consistent Fabric notebook result contract.

This module provides:

- A row-counts data class (`NotebookRowCounts`) aligned with Direct logging metrics
- A run info data class (`NotebookRunInfo`) capturing start/end/duration metadata
- A result contract (`NotebookResultContract`) with helpers to serialize as dict/JSON/Base64
- Convenience helpers for shared counts, a proxy object (`COUNTS`), and a `RunTimer`

Typical usage in a notebook cell:

    from fabric_utils.nb_contract import COUNTS, RunTimer, NotebookResultContract as NRC
    t = RunTimer()
    # ... work ...
    COUNTS.update(input=100, inserted=95, rejected=5)
    NRC.ok(start_utc=t.started_utc).exit_base64()

The contract is designed to be compact, JSON-serializable, and safe to surface in pipelines.
"""

from __future__ import annotations

import base64
import datetime as dt
import json
import logging
import math
import time
import traceback
from contextlib import suppress
from dataclasses import asdict, dataclass, field, replace
from decimal import Decimal
from numbers import Integral
from typing import Any, Final, cast

from fabric_utils.utils._notebookutils_stub import real_notebookutils
from fabric_utils.utils.dates import iso_utc, now_utc

# Version of the exit payload schema (``extras.contractVersion``). Bump only when the payload shape changes.
CONTRACT_SCHEMA_VERSION: Final[str] = '0.1.0'
# exit_base64() logs a warning above this payload size.
EXIT_PAYLOAD_WARN_BYTES: Final[int] = 64 * 1024

_MAX_ERROR_LEN = 4000  # keep the exit payload small & safe
logger = logging.getLogger(__name__)


def _ensure_aware_utc(d: dt.datetime) -> dt.datetime:
    """Return a UTC-aware datetime from any datetime input.

    If ``d`` is naive, it is treated as UTC and ``tzinfo=UTC`` is attached.
    If ``d`` is timezone-aware, it is converted to UTC.
    """
    # If naive, assume it's UTC and attach tzinfo; if aware, convert to UTC
    return d.replace(tzinfo=dt.UTC) if d.tzinfo is None else d.astimezone(dt.UTC)


@dataclass(slots=True)
class NotebookRowCounts:
    """Per-notebook row processing metrics.

    Fields mirror Direct standard logging columns and represent how many rows
    the notebook read and how they were handled during processing.

    Attributes
    ----------
    input : int
        Total rows read/selected from the source.
    inserted : int
        Rows newly inserted into the target.
    updated : int
        Existing rows updated in the target.
    deleted : int
        Rows deleted from the target.
    discarded : int
        Rows read but not processed (e.g., filtered out or skipped).
    rejected : int
        Rows that failed validation or processing.

    """

    # row counts to match the direct standard logging metrics
    # Column Names in Direct:
    #   [ROWS_INPUT]                BIGINT                  NULL,
    #   [ROWS_INSERTED]             BIGINT                  NULL,
    #   [ROWS_UPDATED]              BIGINT                  NULL,
    #   [ROWS_DELETED]              BIGINT                  NULL,
    #   [ROWS_DISCARDED]            BIGINT                  NULL,
    #   [ROWS_REJECTED]             BIGINT                  NULL,

    input: int = 0  # or selected. Source select row count, file row count
    inserted: int = 0  # new rows inserted into target
    updated: int = 0  # existing rows updated in target
    deleted: int = 0  # rows deleted from target
    discarded: int = 0  # rows read but not processed (e.g. filtered out, existing rows skipped)
    rejected: int = 0  # rows read but failed validation or processing

    def __setattr__(self, name: str, value: Any) -> None:
        """Validate count assignments and reject unknown fields."""
        if name in {'input', 'inserted', 'updated', 'deleted', 'discarded', 'rejected'}:
            if isinstance(value, bool) or not isinstance(value, Integral):
                raise TypeError(f'counts.{name} must be an integer, got {type(value).__name__}')
            if value < 0:
                raise ValueError(f'counts.{name} must be >= 0, got {value}')
            value = int(value)
        object.__setattr__(self, name, value)


@dataclass
class NotebookRunInfo:
    """Timing metadata for a notebook run.

    Attributes
    ----------
    startedAt : str
        ISO 8601 UTC timestamp for when processing started.
    endedAt : str
        ISO 8601 UTC timestamp for when processing ended.
    durationSec : float
        Total runtime in seconds.

    """

    startedAt: str  # noqa: N815
    endedAt: str  # noqa: N815
    durationSec: float  # noqa: N815

    @classmethod
    def from_timestamps(cls, start_utc: dt.datetime, end_utc: dt.datetime | None = None) -> NotebookRunInfo:
        """Build a ``NotebookRunInfo`` from UTC datetimes.

        Parameters
        ----------
        start_utc : datetime.datetime
            Start time (naive treated as UTC; aware converted to UTC).
        end_utc : datetime.datetime, optional
            End time; defaults to the current UTC time.

        Returns
        -------
        NotebookRunInfo
            ISO 8601 UTC strings and the duration in seconds.

        """
        s = _ensure_aware_utc(start_utc)
        e = _ensure_aware_utc(end_utc or now_utc())
        duration = (e - s).total_seconds()
        return cls(
            startedAt=iso_utc(s),
            endedAt=iso_utc(e),
            durationSec=round(float(duration), 6),
        )


# ---------- Module-level default counts (mutable) ----------
# Notebooks can do: counts().inserted += 10 ; ok()/fail() will use it if counts= is omitted.
_CURRENT_COUNTS = NotebookRowCounts()

# Track the default notebook run start time so ok()/fail() can omit timestamps
_RUN_STARTED_AT = now_utc()


def counts() -> NotebookRowCounts:
    """Return the shared per-notebook counts object."""
    return _CURRENT_COUNTS


def reset_counts(*, reset_run_start: bool = False) -> None:
    """Reset the shared counts to zeros (useful at the top of a run).

    When ``reset_run_start`` is True, the notebook run start timestamp is
    also refreshed so default contracts measure duration from this reset point.
    """
    global _CURRENT_COUNTS
    _CURRENT_COUNTS = NotebookRowCounts()
    if reset_run_start:
        globals()['reset_run_start']()


def run_start() -> dt.datetime:
    """Return the notebook execution's start timestamp (UTC)."""
    return _RUN_STARTED_AT


def reset_run_start(start_utc: dt.datetime | None = None) -> dt.datetime:
    """Set the notebook execution start time to ``start_utc`` (or now)."""
    global _RUN_STARTED_AT
    _RUN_STARTED_AT = _ensure_aware_utc(start_utc or now_utc())
    return _RUN_STARTED_AT


# Proxy so notebooks can do COUNTS.inserted = 5, etc.
class _CountsProxy:
    """Lightweight indirection to the module-level shared ``NotebookRowCounts``.

    Accessing or setting attributes on this proxy forwards to the current
    shared counts object, so a later call to ``reset_counts()`` transparently
    updates where mutations are applied.
    """

    __slots__ = ()  # keep it tiny

    def _target(self) -> NotebookRowCounts:
        # Always resolve to the current object, so a later reset_counts() is honored
        return globals()['_CURRENT_COUNTS']

    # Attribute access forwards to the underlying counts object
    def __getattr__(self, name: str) -> Any:
        """Forward unknown attribute access to the underlying counts object."""
        return getattr(self._target(), name)

    def __setattr__(self, name: str, value: Any) -> None:
        """Forward attribute assignment to the underlying counts object."""
        setattr(self._target(), name, value)

    # niceties
    def update(
        self,
        *,
        input: int | None = None,
        inserted: int | None = None,
        updated: int | None = None,
        deleted: int | None = None,
        discarded: int | None = None,
        rejected: int | None = None,
    ) -> NotebookRowCounts:
        """Update one or more count fields with validated integer values.

        Every argument is optional; a value that is given is validated by ``NotebookRowCounts``
        and replaces the current one.

        Returns
        -------
        NotebookRowCounts
            The underlying counts object after the update.

        """
        t = self._target()

        if input is not None:
            t.input = input
        if inserted is not None:
            t.inserted = inserted
        if updated is not None:
            t.updated = updated
        if deleted is not None:
            t.deleted = deleted
        if discarded is not None:
            t.discarded = discarded
        if rejected is not None:
            t.rejected = rejected

        return t

    def as_dict(self) -> dict[str, int]:
        """Return the current counts as a plain dict."""
        return asdict(self._target())

    def reset(self, *, reset_run_start: bool = False) -> None:
        """Reset the shared counts object to zeros."""
        reset_counts(reset_run_start=reset_run_start)


# Exported proxy instance
COUNTS = _CountsProxy()


@dataclass
class NotebookResultContract:
    """Standardized notebook result payload and helpers.

    The contract carries a success flag, row counts, optional error text,
    run timing, and an ``extras`` bag for arbitrary metadata.

    Attributes
    ----------
    success : bool
        Whether the notebook completed successfully.
    counts : NotebookRowCounts
        Row-processing metrics to surface to downstream callers.
    error : str or None
        Failure description, truncated to a safe length.
    run : NotebookRunInfo
        Timing metadata fixed when the contract is built.
    extras : dict
        Free-form metadata bag that accompanies the payload.
    pretty_print : bool or None
        When true, the pretty JSON payload is printed just before ``exit_base64`` exits,
        so developers can inspect it.

    """

    success: bool
    counts: NotebookRowCounts = field(default_factory=lambda: counts())
    error: str | None = None
    run: NotebookRunInfo = field(default_factory=lambda: NotebookRunInfo.from_timestamps(run_start(), now_utc()))
    extras: dict[str, Any] = field(default_factory=dict)
    pretty_print: bool | None = field(default=None, repr=False, compare=False)

    def __post_init__(self) -> None:
        """Normalize fields and enforce size/safety constraints.

        - Ensures ``success`` is a bool
        - Truncates ``error`` to a safe maximum length
        - Injects ``contractVersion`` into ``extras`` if missing
        """
        if isinstance(self.counts, _CountsProxy):
            self.counts = self.counts._target()
        self.counts = replace(self.counts)
        self.extras = dict(self.extras)
        if not isinstance(self.success, bool):
            raise TypeError(f'success must be bool, got {type(self.success).__name__}')
        if self.error is not None:
            # keep errors concise; avoid huge tracebacks in pipeline output
            self.error = str(self.error)
            if len(self.error) > _MAX_ERROR_LEN:
                self.error = self.error[: _MAX_ERROR_LEN - 3] + '...'
        # Auto-inject contractVersion if caller didn't set it
        if 'contractVersion' not in self.extras:
            self.extras['contractVersion'] = CONTRACT_SCHEMA_VERSION
        if self.pretty_print is not None and not isinstance(self.pretty_print, bool):
            raise TypeError('pretty_print must be bool or None')

    # ---------- Serialization ----------
    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable dict representation of the contract.

        Non-primitive values in ``extras`` are best-effort converted to strings
        to guarantee JSON serialization.
        """
        # Built field by field: asdict() would deepcopy ``extras`` (and choke on locks / py4j handles) before scrubbing.
        d: dict[str, Any] = {
            'success': self.success,
            'counts': asdict(self.counts),
            'error': self.error,
            'run': asdict(self.run),
            'extras': {},
        }

        # Ensure JSON-serializable values in extras (best-effort)
        def _scrub(obj: Any) -> Any:
            if isinstance(obj, dt.datetime):
                return iso_utc(obj)
            if isinstance(obj, dt.date):
                return obj.isoformat()
            if isinstance(obj, Decimal):
                return str(obj)
            if isinstance(obj, float):
                return obj if math.isfinite(obj) else None
            if isinstance(obj, (str, int, bool)) or obj is None:
                return obj
            if isinstance(obj, bytes):
                return base64.b64encode(obj).decode('ascii')
            if isinstance(obj, (list, tuple)):
                return [_scrub(x) for x in obj]
            if isinstance(obj, (set, frozenset)):
                values = list(obj)
                with suppress(TypeError, ArithmeticError):
                    values.sort()
                return [_scrub(x) for x in values]
            if isinstance(obj, dict):
                return {str(k): _scrub(v) for k, v in obj.items()}
            # fallback to string
            return str(obj)

        d['extras'] = _scrub(self.extras)
        return d

    def to_json(self, compact: bool = True, ensure_ascii: bool = False) -> str:
        """Serialize the contract to a JSON string.

        Parameters
        ----------
        compact : bool, default True
            Omit whitespace by using compact separators.
        ensure_ascii : bool, default False
            Escape non-ASCII characters.

        Returns
        -------
        str
            The JSON string.

        """
        if compact:
            return json.dumps(self.to_dict(), separators=(',', ':'), ensure_ascii=ensure_ascii, allow_nan=False)
        return json.dumps(self.to_dict(), indent=2, ensure_ascii=ensure_ascii, allow_nan=False)

    def to_base64(self, compact: bool = True) -> str:
        """Serialize the contract to Base64-encoded JSON.

        Parameters
        ----------
        compact : bool, default True
            Use compact separators in the underlying JSON.

        Returns
        -------
        str
            A Base64-encoded ASCII string.

        """
        raw = self.to_json(compact=compact).encode('utf-8')
        return base64.b64encode(raw).decode('ascii')

    # ---------- Helpers ----------
    @classmethod
    def ok(
        cls,
        counts: NotebookRowCounts | _CountsProxy | None = None,
        start_utc: dt.datetime | None = None,
        end_utc: dt.datetime | None = None,
        extras: dict[str, Any] | None = None,
        pretty_print: bool | None = None,
    ) -> NotebookResultContract:
        """Report a successful run to the pipeline, with row counts and timing.

        Parameters
        ----------
        counts : NotebookRowCounts, optional
            Counts to attach; defaults to the shared ``COUNTS``.
        start_utc : datetime.datetime, optional
            Start time; defaults to the notebook run start.
        end_utc : datetime.datetime, optional
            End time; defaults to now.
        extras : dict, optional
            Extra metadata; ``contractVersion`` is added when missing.
        pretty_print : bool, optional
            Print the JSON payload before exiting; when omitted, the
            ``FABRIC_UTILS_PRETTY_JSON`` environment variable decides.

        Returns
        -------
        NotebookResultContract
            A contract that reports success.

        Examples
        --------
        >>> import datetime as dt
        >>> start = dt.datetime(2025, 1, 1, 10, 0, tzinfo=dt.UTC)
        >>> contract = NotebookResultContract.ok(
        ...     counts=NotebookRowCounts(input=100, inserted=95),
        ...     start_utc=start,
        ...     end_utc=start + dt.timedelta(seconds=12),
        ... )
        >>> contract.success, contract.counts.inserted, contract.run.durationSec
        (True, 95, 12.0)

        """
        info = NotebookRunInfo.from_timestamps(start_utc or run_start(), end_utc)
        # use module default counts() if none provided
        c = counts if counts is not None else globals()['_CURRENT_COUNTS']
        ex = dict(extras or {})
        if 'contractVersion' not in ex:
            ex['contractVersion'] = CONTRACT_SCHEMA_VERSION
        return cls(success=True, counts=cast('NotebookRowCounts', c), run=info, extras=ex, pretty_print=pretty_print)

    @classmethod
    def fail(
        cls,
        exc: BaseException | str | None = None,
        counts: NotebookRowCounts | _CountsProxy | None = None,
        start_utc: dt.datetime | None = None,
        end_utc: dt.datetime | None = None,
        extras: dict[str, Any] | None = None,
        include_trace: bool = False,
        pretty_print: bool | None = None,
    ) -> NotebookResultContract:
        """Report a controlled failure to the pipeline, from an exception or an error message.

        Parameters
        ----------
        exc : BaseException or str, optional
            The exception or error message to record; ``None`` records "Unknown failure".
        counts : NotebookRowCounts, optional
            Counts to attach; defaults to the shared ``COUNTS``.
        start_utc : datetime.datetime, optional
            Start time; defaults to the notebook run start.
        end_utc : datetime.datetime, optional
            End time; defaults to now.
        extras : dict, optional
            Extra metadata; ``contractVersion`` is added when missing.
        include_trace : bool, default False
            Append the formatted traceback to the error text (exceptions only).
        pretty_print : bool, optional
            Print the JSON payload before exiting; when omitted, the
            ``FABRIC_UTILS_PRETTY_JSON`` environment variable decides. A notebook shows only
            the Base64 string on exit, so the JSON can help when troubleshooting.

        Returns
        -------
        NotebookResultContract
            A contract that reports failure.

        Examples
        --------
        >>> import datetime as dt
        >>> start = dt.datetime(2025, 1, 1, 10, 0, tzinfo=dt.UTC)
        >>> contract = NotebookResultContract.fail(
        ...     ValueError('bad input'), counts=NotebookRowCounts(rejected=3), start_utc=start, end_utc=start
        ... )
        >>> contract.success, contract.error, contract.counts.rejected
        (False, 'ValueError: bad input', 3)

        """
        info = NotebookRunInfo.from_timestamps(start_utc or run_start(), end_utc)

        # Handle different types of exc parameter
        if exc is None:
            err = 'Unknown failure'
        elif isinstance(exc, str):
            err = exc
        elif isinstance(exc, BaseException):
            err = f'{type(exc).__name__}: {exc}'
            if include_trace:
                trace = ''.join(traceback.format_exception(type(exc), exc, exc.__traceback__))
                err = f'{err}\n{trace}'
        else:
            err = f'{type(exc).__name__}: {exc}'

        c = counts if counts is not None else globals()['_CURRENT_COUNTS']
        ex = dict(extras or {})
        if 'contractVersion' not in ex:
            ex['contractVersion'] = CONTRACT_SCHEMA_VERSION
        return cls(
            success=False,
            counts=cast('NotebookRowCounts', c),
            error=err,
            run=info,
            extras=ex,
            pretty_print=pretty_print,
        )

    # Convenience: directly exit the notebook in the recommended Base64 form
    def exit_base64(self, *, pretty_print: bool | None = None) -> None:
        """Exit the Fabric notebook with a Base64-encoded contract payload.

        A defensive warning is emitted above 64 KiB. Microsoft does not document
        an exit-value size limit; move large data out of ``extras`` instead.

        Call it in the last cell, outside any ``try`` block: ``notebookutils.notebook.exit``
        ends the run by raising, and a handler around it would swallow the exit.

        Parameters
        ----------
        pretty_print : bool, optional
            Print the pretty JSON payload before exiting. When omitted, the value given to
            ``ok()`` or ``fail()`` applies, then the ``FABRIC_UTILS_PRETTY_JSON``
            environment variable.

        Raises
        ------
        RuntimeError
            Outside a Fabric notebook, where there is no ``notebookutils.notebook.exit``.

        """
        import os

        def _truthy(v: str | None) -> bool:
            return str(v).strip().lower() in {'1', 'true', 'yes', 'on'}

        # Resolve pretty_print flag: parameter > instance config > environment
        resolved_pretty = pretty_print
        if resolved_pretty is None:
            resolved_pretty = self.pretty_print
        if resolved_pretty is None:
            resolved_pretty = _truthy(os.getenv('FABRIC_UTILS_PRETTY_JSON'))

        if resolved_pretty:
            self.inspect_json(print_to_console=True)

        notebook = getattr(real_notebookutils(), 'notebook', None)
        if notebook is None:
            raise RuntimeError(
                'exit_base64() only works inside a Fabric notebook; use inspect_json() to see the payload locally.'
            )

        payload = self.to_base64()
        if len(payload) > EXIT_PAYLOAD_WARN_BYTES:
            logger.warning(
                'NotebookResultContract exit payload is %d bytes; move large data out of extras',
                len(payload),
            )
        notebook.exit(payload)

    def inspect_json(
        self,
        *,
        print_to_console: bool = False,
        ensure_ascii: bool = False,
        as_dict: bool = True,
    ) -> dict[str, Any] | str:
        """Return the contract payload as a dict or as JSON, and optionally print it.

        Parameters
        ----------
        print_to_console : bool, default False
            Print the pretty JSON payload.
        ensure_ascii : bool, default False
            Escape non-ASCII characters in the JSON.
        as_dict : bool, default True
            Return the payload as a dict; ``False`` returns the pretty JSON string.

        Returns
        -------
        dict or str
            The payload in the form ``as_dict`` selects.

        """
        payload = self.to_dict()
        pretty_json = json.dumps(payload, indent=2, ensure_ascii=ensure_ascii)
        if print_to_console:
            from fabric_utils.utils.print import print_formatted

            print_formatted('=== NotebookResultContract (pretty JSON) ===')
            print_formatted(pretty_json)
            print_formatted('=== end ===')
        return payload if as_dict else pretty_json


# ---------- timing helper ----------
class RunTimer:
    """Lightweight timer for reuse across cells."""

    def __init__(self) -> None:
        """Start a new timer and capture the UTC start time."""
        self._t0 = time.monotonic()
        self.started_utc = now_utc()

    def elapsed_seconds(self) -> float:
        """Return elapsed wall time in seconds with microsecond precision (rounded)."""
        return round(time.monotonic() - self._t0, 6)

    def snapshot_run_info(self) -> NotebookRunInfo:
        """Return a NotebookRunInfo from (started_utc, now)."""
        end = now_utc()
        return NotebookRunInfo.from_timestamps(self.started_utc, end)


def new_timer() -> RunTimer:
    """Return a new ``RunTimer`` instance."""
    return RunTimer()

"""Shared data structures for Direct stored procedure invocations."""

from __future__ import annotations

from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC
from typing import TYPE_CHECKING, Any, Protocol

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable
    from datetime import datetime

    from ..result import Result

__all__ = ['DirectProcedure', 'ProcedureInvoker', 'coerce_id', 'mark_proceed_decision', 'to_utc_naive']


@dataclass(frozen=True, slots=True)
class DirectProcedure:
    """Description of a Direct stored procedure invocation.

    Parameters
    ----------
    name : str
        Fully qualified procedure name used for logging and result metadata.
    query : str
        T-SQL batch that executes the procedure and projects its outputs as a
        single ``FOR JSON`` document.
    success_field : str | None
        Name of the JSON field carrying the success indicator. A missing or
        empty indicator is treated as failure. ``None`` means the procedure
        has no indicator and any non-empty payload counts as success.
    retryable : bool
        Whether the procedure is documented idempotent and may therefore be
        re-executed after a transient error. Defaults to ``False`` so that a
        statement which has started executing is never silently repeated.
    timeout : int | None
        Per-call statement timeout in seconds. ``None`` uses the configured
        ``direct_control_query_timeout``.
    """

    name: str
    query: str
    success_field: str | None = 'SuccessIndicator'
    retryable: bool = False
    timeout: int | None = None


class ProcedureInvoker(Protocol):  # pragma: no cover - typing helper only
    """Structural type implemented by the orchestrator base for the procedure mixins."""

    debug: bool

    def _invoke_procedure(
        self,
        proc: DirectProcedure,
        parameters: Iterable[Any],
        *,
        extra_metadata: dict[str, Any] | None = None,
        transform: Callable[[dict[str, Any]], Any] | None = None,
    ) -> Result[Any]: ...


def coerce_id(metadata: dict[str, Any], key: str) -> None:
    """Convert an identifier in result metadata to ``int`` when possible."""
    if key not in metadata:
        return
    with suppress(TypeError, ValueError):
        metadata[key] = int(metadata[key])


def mark_proceed_decision(response: Result[Any]) -> Result[Any]:
    """Record in ``metadata['can_proceed']`` whether an evaluated instance may run.

    DIRECT reports ``SuccessIndicator = 'Y'`` whenever an evaluation completed, including
    when it decided the instance must not run (``Abort``, ``Cancel``), so ``Result.success``
    only says that the evaluation ran.
    """
    status = response.metadata.get('InternalProcessingStatusCode')
    response.metadata['can_proceed'] = response.success and status == 'Proceed'
    return response


def to_utc_naive(value: datetime | None) -> datetime | None:
    """Convert an aware datetime to the naive UTC value DIRECT stores in ``DATETIME2``.

    The driver drops ``tzinfo`` and sends the wall-clock fields, while every timestamp
    DIRECT writes itself is ``SYSUTCDATETIME()``. Naive values are taken to be UTC already.
    """
    if value is None or value.tzinfo is None:
        return value
    return value.astimezone(UTC).replace(tzinfo=None)

"""Convenience facade over Direct stored procedures used by orchestrators."""

from __future__ import annotations

import json
import logging
import time
from contextlib import suppress
from typing import TYPE_CHECKING, Any, Self

from ..result import Result
from .batch_procedures import BatchProceduresMixin
from .event_log_procedures import EventLogProceduresMixin
from .module_procedures import ModuleProceduresMixin

if TYPE_CHECKING:  # pragma: no cover - import hints only
    from collections.abc import Callable, Iterable

    from .procedure_models import DirectProcedure
    from .utils import DirectDatabaseClient

__all__ = ['DirectOrchestrator']

logger = logging.getLogger(__name__)

_SUCCESS_VALUES = frozenset({'Y', '1', 'TRUE'})


def _normalize_indicator(value: Any) -> str:
    if value is None:
        return ''
    return str(value).strip().upper()


def _indicator_is_success(indicator: str) -> bool:
    """Strict check: only an explicit affirmative indicator counts as success."""
    return indicator in _SUCCESS_VALUES


def _message_text(message: Any) -> str:
    """Return a readable message from a DIRECT MessageLog item."""
    if isinstance(message, str):
        return message
    if isinstance(message, dict):
        for key in ('Message', 'message', 'MessageText'):
            value = message.get(key)
            if value is not None:
                return str(value)
    return json.dumps(message)


class _BaseDirectOrchestrator:
    """Provides shared DB invocation logic for Direct stored procedures."""

    def __init__(self, *, debug: bool = False, client: DirectDatabaseClient | None = None) -> None:
        self.debug = debug
        if client is not None:
            self._client = client
        else:  # Lazy import to keep pyodbc optional for non-DB scenarios/tests
            from .utils import DirectDatabaseClient as _DirectDatabaseClient

            self._client = _DirectDatabaseClient(debug=debug)

    @property
    def client(self) -> DirectDatabaseClient:
        """The underlying database client."""
        return self._client

    def __enter__(self) -> Self:
        """Enter the client's connection-holding context."""
        enter = getattr(self._client, '__enter__', None)
        if callable(enter):
            enter()
        return self

    def __exit__(self, *exc: object) -> None:
        """Release the client's held connection."""
        exit_ = getattr(self._client, '__exit__', None)
        if callable(exit_):
            exit_(*exc)

    def _invoke_procedure(
        self,
        proc: DirectProcedure,
        parameters: Iterable[Any],
        *,
        extra_metadata: dict[str, Any] | None = None,
        transform: Callable[[dict[str, Any]], Any] | None = None,
    ) -> Result[Any]:
        param_tuple = tuple(parameters)
        base_metadata: dict[str, Any] = {
            'procedure': proc.name,
            'param_count': len(param_tuple),
            'debug': self.debug,
            'retryable': proc.retryable,
        }
        if extra_metadata:
            base_metadata.update(extra_metadata)

        def _call() -> Result[Any]:
            started = time.perf_counter()
            try:
                payload = self._client.execute_json(
                    proc.query,
                    param_tuple,
                    retryable=proc.retryable,
                    timeout=proc.timeout,
                    label=proc.name,
                )
            except Exception as exc:
                self._log_outcome(proc, started, 'error', f'{type(exc).__name__}: {exc}')
                return Result.from_exception(
                    exc,
                    error_message=f'{proc.name} execution failed',
                    metadata=self._with_attempts(base_metadata),
                )

            if not payload:
                self._log_outcome(proc, started, 'failed', 'no payload')
                return Result.failed(
                    'No response received from the database.',
                    metadata=self._with_attempts(base_metadata),
                )
            if not isinstance(payload, dict):
                self._log_outcome(proc, started, 'failed', f'unexpected payload type {type(payload).__name__}')
                return Result.failed(
                    f'{proc.name} returned an unexpected payload type ({type(payload).__name__}).',
                    data=payload,
                    metadata=self._with_attempts(base_metadata),
                )

            payload_metadata = payload.get('Metadata')
            response_metadata = self._with_attempts(base_metadata)
            if isinstance(payload_metadata, dict):
                response_metadata.update(payload_metadata)
            message_log = response_metadata.get('MessageLog')
            if isinstance(message_log, str):
                with suppress(ValueError):
                    message_log = json.loads(message_log)
                response_metadata['MessageLog'] = message_log
            message_items = message_log if isinstance(message_log, list) else [message_log]
            messages = [_message_text(item) for item in message_items if item is not None]

            def _add_messages(result: Result[Any]) -> Result[Any]:
                for message in messages:
                    result.add_message(message)
                return result

            if proc.success_field is None:
                self._log_outcome(proc, started, 'ok', 'no success indicator defined')
                data_payload = transform(payload) if transform else payload
                return _add_messages(Result.ok(data=data_payload, metadata=response_metadata))

            indicator = _normalize_indicator(payload.get(proc.success_field))
            response_metadata['success_indicator'] = indicator or None

            if _indicator_is_success(indicator):
                self._log_outcome(proc, started, 'ok', f'{proc.success_field}={indicator}')
                data_payload = transform(payload) if transform else payload
                return _add_messages(Result.ok(data=data_payload, metadata=response_metadata))

            shown = indicator or 'NULL'
            self._log_outcome(proc, started, 'failed', f'{proc.success_field}={shown}')
            error_message = f'{proc.name} returned {proc.success_field}={shown}'
            if messages:
                error_messages = [
                    _message_text(item)
                    for item in message_items
                    if isinstance(item, dict) and item.get('severity') in ('ERROR', 'CRITICAL')
                ]
                error_message += ': ' + '; '.join((error_messages or messages)[-3:])
            return _add_messages(
                Result.failed(
                    error_message=error_message,
                    data=payload,
                    metadata=response_metadata,
                )
            )

        return Result.wrap(_call)

    def _with_attempts(self, metadata: dict[str, Any]) -> dict[str, Any]:
        enriched = dict(metadata)
        attempts = getattr(self._client, 'last_attempts', None)
        if attempts:
            enriched['attempts'] = attempts
        return enriched

    def _log_outcome(self, proc: DirectProcedure, started: float, status: str, detail: str) -> None:
        duration_ms = (time.perf_counter() - started) * 1000
        attempts = getattr(self._client, 'last_attempts', None) or 1
        level = logging.INFO if status == 'ok' else logging.WARNING
        logger.log(
            level,
            'Procedure %s %s in %.1f ms (attempt %d): %s',
            proc.name,
            status,
            duration_ms,
            attempts,
            detail,
        )


class DirectOrchestrator(
    _BaseDirectOrchestrator,
    BatchProceduresMixin,
    ModuleProceduresMixin,
    EventLogProceduresMixin,
):
    """Convenience facade over Direct stored procedures used by orchestrators."""

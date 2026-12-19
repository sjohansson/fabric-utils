"""Event-log stored procedure mixin for the Direct orchestrator."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Final

from .procedure_models import DirectProcedure, to_utc_naive

if TYPE_CHECKING:
    from datetime import datetime

    from ..result import Result
    from .procedure_models import ProcedureInvoker

__all__ = ['EventLogProceduresMixin']


class EventLogProceduresMixin:
    """Direct stored procedure helper for event logging."""

    def log_event(
        self: ProcedureInvoker,
        module_instance_id: int,
        event_detail: str,
        batch_instance_id: int | None = 0,
        event_timestamp: datetime | None = None,
        event_type_code: str | None = '2',
        event_return_code: str = 'N/A',
        error_bitmap: int = 0,
    ) -> Result[Any]:
        """Log an event to the Direct Event Log via ``omd.InsertIntoEventLog``.

        Parameters
        ----------
        module_instance_id : int
            Module instance the event belongs to, ``0`` for none. Must exist.
        event_detail : str
            Event text; DIRECT keeps the first 4000 characters.
        batch_instance_id : int | None
            Batch instance the event belongs to, ``0`` for none. Must exist.
        event_timestamp : datetime | None
            Time of the event; ``None`` uses the database time. Aware values are converted to
            UTC, naive values are taken to be UTC.
        event_type_code : str | None
            A code from ``omd_metadata.EVENT_TYPE``: ``1`` infrastructure error, ``2`` process
            error or system generated event, ``3`` custom exception handling (error bitmaps).
            There is no informational type.
        event_return_code : str
            Return code to record with the event.
        error_bitmap : int
            Error bitmap to record with the event.
        """
        debug_param = 'Y' if self.debug else 'N'
        parameters = (
            module_instance_id,
            event_detail,
            batch_instance_id,
            to_utc_naive(event_timestamp),
            event_type_code,
            event_return_code,
            error_bitmap,
            debug_param,
        )
        return self._invoke_procedure(_PROC_INSERT_EVENT_LOG, parameters)


# Stored procedure descriptor --------------------------------------------------

_PROC_INSERT_EVENT_LOG: Final[DirectProcedure] = DirectProcedure(
    name='omd.InsertIntoEventLog',
    query="""
DECLARE @SuccessIndicator CHAR(1);
DECLARE @MessageLog NVARCHAR(MAX);
EXEC [omd].[InsertIntoEventLog]
  @ModuleInstanceId = ?,
  @EventDetail      = ?,
  @BatchInstanceId  = ?,
  @EventTimestamp   = ?,
  @EventTypeCode    = ?,
  @EventReturnCode  = ?,
  @ErrorBitmap      = ?,
  @Debug            = ?,
  @SuccessIndicator = @SuccessIndicator OUTPUT,
  @MessageLog       = @MessageLog OUTPUT;
SELECT
  COALESCE(@SuccessIndicator, N'N') AS SuccessIndicator,
  COALESCE(@MessageLog, N'[]') AS [Metadata.MessageLog]
FOR JSON PATH, WITHOUT_ARRAY_WRAPPER;
""",
)

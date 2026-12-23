"""Batch-centric stored procedure mixins for the Direct orchestrator."""

from __future__ import annotations

import json
from datetime import datetime
from typing import TYPE_CHECKING, Any, Final

from .procedure_models import DirectProcedure, coerce_id, mark_proceed_decision, to_utc_naive

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

    from ..result import Result
    from .procedure_models import ProcedureInvoker

__all__ = ['BatchProceduresMixin']


def _parse_batch_details(payload: dict[str, Any]) -> dict[str, Any]:
    """Replace the JSON text omd.GetBatch returns in ``@BatchDetails`` with the parsed object."""
    batch_details = payload.get('BatchDetails')
    return {**payload, 'BatchDetails': json.loads(batch_details) if batch_details else None}


def _encode_result_value(value: Any) -> str:
    """Encode a module result value that JSON has no type for, such as a load window datetime."""
    return str(to_utc_naive(value) if isinstance(value, datetime) else value)


class BatchProceduresMixin:
    """Direct stored procedure helpers that operate on batches and batch instances."""

    # -- Batch registration ----------------------------------------------

    def register_batch(
        self: ProcedureInvoker,
        batch_code: str,
        batch_type: str | None = None,
        batch_frequency: str = 'On-demand',
        batch_active_indicator: str = 'Y',
        batch_description: str | None = None,
    ) -> Result[Any]:
        """Create a batch, or update the attributes of an existing one, via ``omd.RegisterBatch``.

        The id is in ``metadata['BatchId']``, for a new and for an existing batch.

        Parameters
        ----------
        batch_code : str
            Unique code of the batch.
        batch_type : str | None
            Type or category of the batch.
        batch_frequency : str
            Execution frequency.
        batch_active_indicator : str
            ``Y`` or ``N``. Only used for a new batch; DIRECT leaves it unchanged on an existing one.
        batch_description : str | None
            Description of the batch.

        Notes
        -----
        An update replaces the type, frequency and description together, so pass all three.
        When the type or description is ``None``, DIRECT leaves an existing batch unchanged and
        still reports success; pass ``''`` to clear a value.
        """
        debug_param = 'Y' if self.debug else 'N'
        parameters = (
            batch_code,
            batch_type,
            batch_frequency,
            batch_active_indicator,
            batch_description,
            debug_param,
        )
        response = self._invoke_procedure(_PROC_REGISTER_BATCH, parameters)
        coerce_id(response.metadata, 'BatchId')
        return response

    # -- Batch lifecycle -------------------------------------------------

    def create_batch_instance(
        self: ProcedureInvoker,
        batch_code: str,
        parent_batch_instance_id: int = 0,
        execution_context: str = '',
    ) -> Result[Any]:
        """Create a new batch instance via ``omd.CreateBatchInstance``.

        The id is in ``metadata['BatchInstanceId']``. A new instance must be passed to
        :meth:`batch_evaluation` and later closed: an instance left ``Executing`` makes every
        later run of the batch ``Abort``. An inactive batch still gets an instance here; only
        the evaluation cancels it.

        Parameters
        ----------
        batch_code : str
            Batch to run. An unknown code is registered when ``AUTO_REGISTER_BATCHES`` is ``Y``.
        parent_batch_instance_id : int
            Instance of the parent batch, ``0`` for none.
        execution_context : str
            Free text stored on the instance.
        """
        debug_param = 'Y' if self.debug else 'N'
        parameters = (batch_code, parent_batch_instance_id, execution_context, debug_param)

        response = self._invoke_procedure(_PROC_CREATE_BATCH_INSTANCE, parameters)
        coerce_id(response.metadata, 'BatchInstanceId')
        return response

    def update_batch_instance(
        self: ProcedureInvoker,
        batch_instance_id: int,
        event_code: str,
    ) -> Result[Any]:
        """Set the state of a batch instance via ``omd.UpdateBatchInstance``.

        This is DIRECT's low-level state setter. It reports success for an id that does not
        exist, overwrites terminal states and ignores module results; close a run with
        :meth:`end_batch_instance` or :meth:`end_batch_module_instances` instead.

        Parameters
        ----------
        batch_instance_id : int
            Instance to update.
        event_code : str
            ``Proceed``, ``Cancel``, ``Abort``, ``Success``, ``Failure`` or ``Rollback``.
            Case-sensitive on DIRECT's default collation.
        """
        debug_param = 'Y' if self.debug else 'N'
        parameters = (batch_instance_id, event_code, debug_param)
        return self._invoke_procedure(_PROC_UPDATE_BATCH_INSTANCE, parameters)

    def end_batch_instance(
        self: ProcedureInvoker,
        batch_instance_id: int,
        event_code: str = 'Failure',
    ) -> Result[Any]:
        """Close a batch instance via ``omd.EndBatchInstance``.

        Unlike :meth:`update_batch_instance` this honours ``FAIL_BATCH_ON_MODULE_FAILURE`` (a
        failed module fails the batch even for ``Success``) and ``END_MODULE_ON_BATCH_END``
        (module instances still running are closed).

        Parameters
        ----------
        batch_instance_id : int
            Instance to close.
        event_code : str
            ``Success`` or ``Failure`` for a completed run; ``Proceed``, ``Cancel``, ``Abort``
            and ``Rollback`` are also accepted. Defaults to DIRECT's own default, ``Failure``.
        """
        debug_param = 'Y' if self.debug else 'N'
        parameters = (batch_instance_id, event_code, debug_param)
        return self._invoke_procedure(_PROC_END_BATCH_INSTANCE, parameters)

    def get_batch(self: ProcedureInvoker, batch_code: str) -> Result[Any]:
        """Get Batch details from the batch code; ``data['BatchDetails']`` is a parsed dict."""
        debug_param = 'Y' if self.debug else 'N'
        parameters = (batch_code, debug_param)
        return self._invoke_procedure(_PROC_GET_BATCH, parameters, transform=_parse_batch_details)

    # -- Batch hierarchy --------------------------------------------------

    def add_batch_to_parent_batch(
        self: ProcedureInvoker,
        batch_code: str,
        parent_batch_code: str,
        sequence: int = 0,
        active_indicator: str = 'Y',
        check_dag: str = 'N',
    ) -> Result[Any]:
        """Associate a child batch with a parent via ``omd.AddBatchToParentBatch``.

        An existing relationship is left unchanged and still reports success, so this cannot
        change a sequence or active indicator. Pass ``check_dag='Y'`` to reject cycles.
        """
        debug_param = 'Y' if self.debug else 'N'
        parameters = (
            batch_code,
            parent_batch_code,
            sequence,
            active_indicator,
            debug_param,
            check_dag,
        )
        return self._invoke_procedure(_PROC_ADD_BATCH_TO_PARENT_BATCH, parameters)

    # -- Batch evaluation -------------------------------------------------

    def batch_evaluation(self: ProcedureInvoker, batch_instance_id: int) -> Result[Any]:
        """Evaluate whether the provided batch instance can proceed.

        ``Result.success`` only says that the evaluation ran. Branch on
        ``metadata['can_proceed']``: DIRECT also succeeds when it decides ``Abort`` (another
        instance is running) or ``Cancel`` (the batch is inactive), and has then already closed
        the instance. The decision itself is in ``metadata['InternalProcessingStatusCode']``.
        """
        debug_param = 'Y' if self.debug else 'N'
        parameters = (batch_instance_id, debug_param)
        return mark_proceed_decision(self._invoke_procedure(_PROC_BATCH_EVALUATION, parameters))

    # -- External orchestration -------------------------------------------

    def create_batch_module_instances(
        self: ProcedureInvoker,
        batch_code: str,
        parent_batch_instance_id: int = 0,
        execution_context: str = '',
        module_instance_id_column_name: str = 'MODULE_INSTANCE_ID',
        default_start_value: str = '1900-01-01',
        consistency_module_type_list: str | None = None,
        source_timestamp_column: str = 'LOAD_DATETIME',
        *,
        include_child_batches: bool = False,
    ) -> Result[Any]:
        """Open a batch and its module instances via ``omd.CreateBatchModuleInstances``.

        This is DIRECT's entry point for an orchestrator outside the database: one call creates
        and evaluates the batch instance and its module instances, and executes nothing.

        Parameters
        ----------
        batch_code : str
            Batch to open.
        parent_batch_instance_id : int
            Instance of the parent batch, ``0`` for none.
        execution_context : str
            Free text stored on the instances.
        module_instance_id_column_name : str
            Module instance id column of the target objects, used in rollback statements.
        default_start_value : str
            Load window start for a module without a recorded load window.
        consistency_module_type_list : str | None
            Comma-separated module types that get a consistency timestamp.
        source_timestamp_column : str
            Timestamp column for the consistency timestamp.
        include_child_batches : bool
            Also open every active child batch, recursively.

        Returns
        -------
        Result[Any]
            ``data['Modules']`` lists the modules in run order and ``data['BatchInstances']``
            the opened batch instances; keys with a NULL value are absent. Run a module only
            when its ``INTERNAL_PROCESSING_STATUS_CODE`` is ``Proceed`` and apply its
            ``ROLLBACK_STATEMENT`` first when present; that statement is T-SQL, see
            :meth:`~.module_procedures.ModuleProceduresMixin.module_evaluation`. ``metadata``
            carries ``BatchInstanceId``, ``InternalProcessingStatusCode`` and ``can_proceed`` as
            for :meth:`batch_evaluation`.
        """
        debug_param = 'Y' if self.debug else 'N'
        parameters = (
            batch_code,
            parent_batch_instance_id,
            execution_context,
            module_instance_id_column_name,
            default_start_value,
            consistency_module_type_list,
            source_timestamp_column,
            'Y' if include_child_batches else 'N',
            debug_param,
        )
        return mark_proceed_decision(self._invoke_procedure(_PROC_CREATE_BATCH_MODULE_INSTANCES, parameters))

    def end_batch_module_instances(
        self: ProcedureInvoker,
        batch_instance_id: int,
        module_results: Iterable[Mapping[str, Any]] | None = None,
        batch_event_code: str | None = None,
        *,
        include_child_batches: bool = False,
    ) -> Result[Any]:
        """Report module results and close a batch via ``omd.EndBatchModuleInstances``.

        Parameters
        ----------
        batch_instance_id : int
            Instance returned by :meth:`create_batch_module_instances`.
        module_results : Iterable[Mapping[str, Any]] | None
            One mapping per module with ``ModuleInstanceId`` and ``EventCode`` (``Success`` or
            ``Failure``), and optionally ``StartValue``, ``EndValue``, ``RowCountSelect``,
            ``RowCountInsert``, ``RowCountUpdated``, ``RowCountDeleted``, ``RowCountDiscarded``,
            ``RowCountRejected`` and ``EventDetail``. ``StartValue`` and ``EndValue`` may be
            datetimes: aware values are converted to UTC, naive values are taken to be UTC.
            Module instances without a result are failed. ``None`` reports nothing, which is
            how a failed run closes everything.
        batch_event_code : str | None
            Event for the batch; ``None`` derives it from the module results.
        include_child_batches : bool
            Also close the child batch instances, deepest level first.

        Returns
        -------
        Result[Any]
            ``Result.success`` says the bookkeeping ran, not that the batch succeeded: read
            ``metadata['ExecutionStatusCode']``, ``metadata['FailedCount']`` and
            ``metadata['FailedBatchCount']``.
        """
        debug_param = 'Y' if self.debug else 'N'
        results_json = None
        if module_results is not None:
            results_json = json.dumps([dict(result) for result in module_results], default=_encode_result_value)
        parameters = (
            batch_instance_id,
            results_json,
            batch_event_code,
            'Y' if include_child_batches else 'N',
            debug_param,
        )
        return self._invoke_procedure(_PROC_END_BATCH_MODULE_INSTANCES, parameters)


# Stored procedure descriptors -------------------------------------------------

_PROC_REGISTER_BATCH: Final[DirectProcedure] = DirectProcedure(
    name='omd.RegisterBatch',
    query="""
DECLARE @BatchId INT;
DECLARE @SuccessIndicator CHAR(1);
DECLARE @MessageLog NVARCHAR(MAX);
EXEC [omd].[RegisterBatch]
  @BatchCode            = ?,
  @BatchType            = ?,
  @BatchFrequency       = ?,
  @BatchActiveIndicator = ?,
  @BatchDescription     = ?,
  @Debug                = ?,
  @BatchId              = @BatchId OUTPUT,
  @SuccessIndicator     = @SuccessIndicator OUTPUT,
  @MessageLog           = @MessageLog OUTPUT;
SELECT
  @BatchId AS [Metadata.BatchId],
  COALESCE(@MessageLog, N'[]') AS [Metadata.MessageLog],
  COALESCE(@SuccessIndicator, N'N') AS SuccessIndicator
FOR JSON PATH, WITHOUT_ARRAY_WRAPPER;
""",
)

_PROC_CREATE_BATCH_INSTANCE: Final[DirectProcedure] = DirectProcedure(
    name='omd.CreateBatchInstance',
    # The CATCH recovers the procedure's own outputs: its failure branches leave their
    # transaction open, and the resulting error 266 would otherwise replace SuccessIndicator
    # and MessageLog with a message about transaction counts. The ROLLBACK then closes that
    # transaction, which is only safe on the autocommit connections connection.py builds.
    query="""
DECLARE @BatchInstanceId BIGINT;
DECLARE @BatchInstanceStartTimestamp DATETIME2;
DECLARE @SuccessIndicator CHAR(1);
DECLARE @MessageLog NVARCHAR(MAX);
BEGIN TRY
  EXEC [omd].[CreateBatchInstance]
      @BatchCode = ?,
      @ParentBatchInstanceId = ?,
      @ExecutionContext = ?,
      @Debug = ?,
      @BatchInstanceId = @BatchInstanceId OUTPUT,
      @BatchInstanceStartTimestamp = @BatchInstanceStartTimestamp OUTPUT,
      @SuccessIndicator = @SuccessIndicator OUTPUT,
      @MessageLog = @MessageLog OUTPUT;
END TRY
BEGIN CATCH
  IF ERROR_NUMBER() <> 266 THROW;
END CATCH;
IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
SELECT
  COALESCE(@BatchInstanceId, '0') AS [Metadata.BatchInstanceId],
  @BatchInstanceStartTimestamp AS [Metadata.BatchInstanceStartTimestamp],
  COALESCE(@MessageLog, N'[]') AS [Metadata.MessageLog],
  COALESCE(@SuccessIndicator, N'N') AS SuccessIndicator
FOR JSON PATH, WITHOUT_ARRAY_WRAPPER;
""",
)

_PROC_UPDATE_BATCH_INSTANCE: Final[DirectProcedure] = DirectProcedure(
    name='omd.UpdateBatchInstance',
    query="""
DECLARE @SuccessIndicator CHAR(1);
DECLARE @MessageLog NVARCHAR(MAX);
EXEC [omd].[UpdateBatchInstance]
  @BatchInstanceId  = ?,
  @EventCode        = ?,
  @Debug            = ?,
  @SuccessIndicator = @SuccessIndicator OUTPUT,
  @MessageLog       = @MessageLog OUTPUT;
SELECT
  COALESCE(@SuccessIndicator, N'N') AS SuccessIndicator,
  COALESCE(@MessageLog, N'[]') AS [Metadata.MessageLog]
FOR JSON PATH, WITHOUT_ARRAY_WRAPPER;
""",
)

_PROC_END_BATCH_INSTANCE: Final[DirectProcedure] = DirectProcedure(
    name='omd.EndBatchInstance',
    query="""
DECLARE @SuccessIndicator CHAR(1);
DECLARE @MessageLog NVARCHAR(MAX);
EXEC [omd].[EndBatchInstance]
  @BatchInstanceId  = ?,
  @EventCode        = ?,
  @Debug            = ?,
  @SuccessIndicator = @SuccessIndicator OUTPUT,
  @MessageLog       = @MessageLog OUTPUT;
SELECT
  COALESCE(@SuccessIndicator, N'N') AS SuccessIndicator,
  COALESCE(@MessageLog, N'[]') AS [Metadata.MessageLog]
FOR JSON PATH, WITHOUT_ARRAY_WRAPPER;
""",
)

_PROC_GET_BATCH: Final[DirectProcedure] = DirectProcedure(
    name='omd.GetBatch',
    query="""
DECLARE
  @SuccessIndicator CHAR(1),
  @BatchDetails NVARCHAR(MAX),
  @MessageLog NVARCHAR(MAX);

EXEC [omd].[GetBatch]
  @BatchCode = ?,
  @Debug = ?,
  @BatchDetails = @BatchDetails OUTPUT,
  @SuccessIndicator = @SuccessIndicator OUTPUT,
  @MessageLog = @MessageLog OUTPUT;
SELECT
  COALESCE(@BatchDetails, N'') AS BatchDetails,
  COALESCE(@SuccessIndicator, N'N') AS SuccessIndicator,
  COALESCE(@MessageLog, N'[]') AS [Metadata.MessageLog]
FOR JSON PATH, WITHOUT_ARRAY_WRAPPER;
""",
)

_PROC_ADD_BATCH_TO_PARENT_BATCH: Final[DirectProcedure] = DirectProcedure(
    name='omd.AddBatchToParentBatch',
    query="""
DECLARE @SuccessIndicator CHAR(1);
DECLARE @MessageLog NVARCHAR(MAX);
EXEC [omd].[AddBatchToParentBatch]
  @BatchCode        = ?,
  @ParentBatchCode  = ?,
  @Sequence         = ?,
  @ActiveIndicator  = ?,
  @Debug            = ?,
  @CheckDag         = ?,
  @SuccessIndicator = @SuccessIndicator OUTPUT,
  @MessageLog       = @MessageLog OUTPUT;
SELECT
  COALESCE(@SuccessIndicator, N'N') AS SuccessIndicator,
  COALESCE(@MessageLog, N'[]') AS [Metadata.MessageLog]
FOR JSON PATH, WITHOUT_ARRAY_WRAPPER;
""",
)

_PROC_BATCH_EVALUATION: Final[DirectProcedure] = DirectProcedure(
    name='omd.BatchEvaluation',
    query="""
DECLARE @InternalProcessingStatusCode NVARCHAR(100);
DECLARE @SuccessIndicator CHAR(1);
DECLARE @MessageLog NVARCHAR(MAX);
EXEC [omd].[BatchEvaluation]
  @BatchInstanceId = ?,
  @Debug = ?,
  @InternalProcessingStatusCode = @InternalProcessingStatusCode OUTPUT,
  @SuccessIndicator = @SuccessIndicator OUTPUT,
  @MessageLog = @MessageLog OUTPUT;
SELECT
  COALESCE(@SuccessIndicator, N'N') AS SuccessIndicator,
  COALESCE(@InternalProcessingStatusCode, N'') AS [Metadata.InternalProcessingStatusCode],
  COALESCE(@MessageLog, N'[]') AS [Metadata.MessageLog]
FOR JSON PATH, WITHOUT_ARRAY_WRAPPER;
""",
)

_PROC_CREATE_BATCH_MODULE_INSTANCES: Final[DirectProcedure] = DirectProcedure(
    name='omd.CreateBatchModuleInstances',
    query="""
DECLARE @ResultJson NVARCHAR(MAX);
DECLARE @BatchInstancesJson NVARCHAR(MAX);
DECLARE @BatchInstanceId BIGINT;
DECLARE @InternalProcessingStatusCode NVARCHAR(100);
DECLARE @SuccessIndicator CHAR(1);
DECLARE @MessageLog NVARCHAR(MAX);
BEGIN TRY
  EXEC [omd].[CreateBatchModuleInstances]
    @BatchCode                    = ?,
    @ParentBatchInstanceId        = ?,
    @ExecutionContext             = ?,
    @ModuleInstanceIdColumnName   = ?,
    @DefaultStartValue            = ?,
    @ConsistencyModuleTypeList    = ?,
    @SourceTimestampColumn        = ?,
    @ReturnResultSet              = 'N',
    @IncludeChildBatches          = ?,
    @Debug                        = ?,
    @ResultJson                   = @ResultJson OUTPUT,
    @BatchInstancesJson           = @BatchInstancesJson OUTPUT,
    @BatchInstanceId              = @BatchInstanceId OUTPUT,
    @InternalProcessingStatusCode = @InternalProcessingStatusCode OUTPUT,
    @SuccessIndicator             = @SuccessIndicator OUTPUT,
    @MessageLog                   = @MessageLog OUTPUT;
END TRY
BEGIN CATCH
  IF ERROR_NUMBER() <> 266 THROW;
END CATCH;
IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
SELECT
  JSON_QUERY(COALESCE(NULLIF(@ResultJson, N''), N'[]')) AS Modules,
  JSON_QUERY(COALESCE(NULLIF(@BatchInstancesJson, N''), N'[]')) AS BatchInstances,
  @BatchInstanceId AS [Metadata.BatchInstanceId],
  COALESCE(@InternalProcessingStatusCode, N'') AS [Metadata.InternalProcessingStatusCode],
  COALESCE(@MessageLog, N'[]') AS [Metadata.MessageLog],
  COALESCE(@SuccessIndicator, N'N') AS SuccessIndicator
FOR JSON PATH, WITHOUT_ARRAY_WRAPPER;
""",
)

_PROC_END_BATCH_MODULE_INSTANCES: Final[DirectProcedure] = DirectProcedure(
    name='omd.EndBatchModuleInstances',
    query="""
DECLARE @ReportedCount INT;
DECLARE @FailedCount INT;
DECLARE @FailedBatchCount INT;
DECLARE @ExecutionStatusCode NVARCHAR(100);
DECLARE @SuccessIndicator CHAR(1);
DECLARE @MessageLog NVARCHAR(MAX);
EXEC [omd].[EndBatchModuleInstances]
  @BatchInstanceId     = ?,
  @ModuleResults       = ?,
  @BatchEventCode      = ?,
  @IncludeChildBatches = ?,
  @Debug               = ?,
  @ReportedCount       = @ReportedCount OUTPUT,
  @FailedCount         = @FailedCount OUTPUT,
  @FailedBatchCount    = @FailedBatchCount OUTPUT,
  @ExecutionStatusCode = @ExecutionStatusCode OUTPUT,
  @SuccessIndicator    = @SuccessIndicator OUTPUT,
  @MessageLog          = @MessageLog OUTPUT;
SELECT
  @ReportedCount AS [Metadata.ReportedCount],
  @FailedCount AS [Metadata.FailedCount],
  @FailedBatchCount AS [Metadata.FailedBatchCount],
  @ExecutionStatusCode AS [Metadata.ExecutionStatusCode],
  COALESCE(@MessageLog, N'[]') AS [Metadata.MessageLog],
  COALESCE(@SuccessIndicator, N'N') AS SuccessIndicator
FOR JSON PATH, WITHOUT_ARRAY_WRAPPER;
""",
)

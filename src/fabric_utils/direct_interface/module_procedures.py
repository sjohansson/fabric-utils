"""Module-centric stored procedure mixins for the Direct orchestrator."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Final

from .procedure_models import DirectProcedure, coerce_id, mark_proceed_decision, to_utc_naive

if TYPE_CHECKING:
    from datetime import datetime

    from ..result import Result
    from .procedure_models import ProcedureInvoker

__all__ = ['ModuleProceduresMixin']


class ModuleProceduresMixin:
    """Direct stored procedure helpers that operate on modules and module instances."""

    # -- Module registration -------------------------------------------------

    def register_module(
        self: ProcedureInvoker,
        module_code: str,
        module_area_code: str,
        module_type: str = 'SQL',
        executable: str = '',
        module_description: str = '',
        module_source_data_object: str = 'N/A',
        module_target_data_object: str = 'N/A',
        module_frequency: str = 'On-demand',
        module_active_indicator: str = 'Y',
    ) -> Result[Any]:
        """Create a module, or update the attributes of an existing one, via ``omd.RegisterModule``.

        The id is in ``metadata['ModuleId']``, for a new and for an existing module. Link the
        module to a batch with :meth:`add_module_to_batch`.

        Parameters
        ----------
        module_code : str
            Unique code of the module.
        module_area_code : str
            Area the module belongs to, which must exist in ``omd_metadata.AREA``. DIRECT ships
            ``HELPER``, ``INT``, ``INTPR``, ``LDA``, ``MAINT``, ``PRES``, ``PSA``, ``STG`` and ``SYNC``.
        module_type : str
            Type or category of the module.
        executable : str
            Code of the module. DIRECT stores it without checking it; ``omd.RunModule`` runs it as
            T-SQL inside the DIRECT database.
        module_description : str
            Description of the module.
        module_source_data_object, module_target_data_object : str
            Source and target object. Write a target that DIRECT rolls back as ``[dbo].[t]``, see
            :meth:`module_evaluation`.
        module_frequency : str
            Execution frequency, which must exist in ``omd_metadata.FREQUENCY``: ``Continuous``,
            ``Triggered``, ``On-demand`` or ``Scheduled``.
        module_active_indicator : str
            ``Y`` or ``N``. Only used for a new module; DIRECT leaves it unchanged on an existing one.

        Notes
        -----
        An update replaces all attributes except the active indicator, so an argument left out
        resets that attribute to its default.
        """
        debug_param = 'Y' if self.debug else 'N'
        parameters = (
            module_code,
            module_area_code,
            module_type,
            executable,
            module_description,
            module_source_data_object,
            module_target_data_object,
            module_frequency,
            module_active_indicator,
            debug_param,
        )
        response = self._invoke_procedure(_PROC_REGISTER_MODULE, parameters)
        coerce_id(response.metadata, 'ModuleId')
        return response

    def add_module_to_batch(
        self: ProcedureInvoker,
        module_code: str,
        batch_code: str,
        sequence: int = 0,
        active_indicator: str = 'Y',
    ) -> Result[Any]:
        """Associate a module with a batch via ``omd.AddModuleToBatch``.

        Both must already be registered. An existing relationship is left unchanged and still
        reports success, so this cannot change a sequence or active indicator.
        """
        debug_param = 'Y' if self.debug else 'N'
        parameters = (
            module_code,
            batch_code,
            sequence,
            active_indicator,
            debug_param,
        )
        return self._invoke_procedure(_PROC_ADD_MODULE_TO_BATCH, parameters)

    # -- Module instance lifecycle ------------------------------------------

    def create_module_instance(
        self: ProcedureInvoker,
        module_code: str,
        batch_instance_id: int = 0,
        execution_context: str = '',
        query: str | None = None,
    ) -> Result[Any]:
        """Create a module instance via ``omd.CreateModuleInstance``.

        The id is in ``metadata['ModuleInstanceId']``. As for a batch, the instance must be
        passed to :meth:`module_evaluation` and later closed with
        :meth:`update_module_instance`.

        Parameters
        ----------
        module_code : str
            Module to run, registered with :meth:`register_module`. An unknown code is registered
            when ``AUTO_REGISTER_MODULES`` is ``Y`` (DIRECT's default), in area ``MAINT`` and without
            an executable, source or target; with ``N`` it returns a failed ``Result``. DIRECT
            before 2.2.5 cannot auto-register, so there an unknown code always fails.
        batch_instance_id : int
            Batch instance this run belongs to, ``0`` for a module outside a batch.
        execution_context : str
            Free text stored on the instance.
        query : str | None
            Code to record for the instance in ``omd.MODULE_INSTANCE_EXECUTED_CODE``.
        """
        debug_param = 'Y' if self.debug else 'N'
        parameters = (module_code, query, batch_instance_id, execution_context, debug_param)
        response = self._invoke_procedure(_PROC_CREATE_MODULE_INSTANCE, parameters)
        coerce_id(response.metadata, 'ModuleInstanceId')
        return response

    def module_evaluation(
        self: ProcedureInvoker,
        module_instance_id: int,
        module_instance_id_column_name: str = 'MODULE_INSTANCE_ID',
        *,
        execute_rollback: bool = False,
    ) -> Result[Any]:
        """Evaluate whether a module instance can proceed via ``omd.ModuleEvaluation``.

        As for :meth:`~.batch_procedures.BatchProceduresMixin.batch_evaluation`, branch on
        ``metadata['can_proceed']``, not on ``Result.success``.

        Parameters
        ----------
        module_instance_id : int
            Instance to evaluate.
        module_instance_id_column_name : str
            Module instance id column of the target object, used in the rollback statement.
        execute_rollback : bool
            Run the rollback inside the DIRECT database. The default returns it in
            ``metadata['RollbackStatement']`` for the caller to run, because a notebook's target
            data is not in that database. DIRECT's own default is ``Y``, for modules whose data
            is local to it. The statement is T-SQL, such as ``DELETE FROM [dbo].[t] WHERE
            [MODULE_INSTANCE_ID] IN (42)``, so Spark SQL cannot run it as it stands. DIRECT
            quotes a target with no brackets as one name: register ``[dbo].[t]``, not ``dbo.t``.
            A module without a target (``N/A``) has no rollback statement.
            Either way DIRECT removes the failed instances' load windows during this call.
        """
        debug_param = 'Y' if self.debug else 'N'
        parameters = (
            module_instance_id,
            module_instance_id_column_name,
            'Y' if execute_rollback else 'N',
            debug_param,
        )
        return mark_proceed_decision(self._invoke_procedure(_PROC_MODULE_EVALUATION, parameters))

    def update_module_instance(
        self: ProcedureInvoker,
        module_instance_id: int,
        event_code: str,
        row_count_select: int = 0,
        row_count_insert: int = 0,
        row_count_updated: int = 0,
        row_count_deleted: int = 0,
        row_count_discarded: int = 0,
        row_count_rejected: int = 0,
        end_timestamp: datetime | None = None,
    ) -> Result[Any]:
        """Record the outcome of a module instance via ``omd.UpdateModuleInstance``.

        Parameters
        ----------
        module_instance_id : int
            Instance to update.
        event_code : str
            ``Proceed``, ``Cancel``, ``Abort``, ``Success``, ``Failure`` or ``Rollback``.
            Case-sensitive on DIRECT's default collation.
        row_count_select, row_count_insert, row_count_updated : int
            Rows read, inserted and updated.
        row_count_deleted, row_count_discarded, row_count_rejected : int
            Rows deleted, discarded and rejected.
        end_timestamp : datetime | None
            End of the run; ``None`` uses the database time. Aware values are converted to UTC,
            naive values are taken to be UTC.
        """
        debug_param = 'Y' if self.debug else 'N'
        parameters = (
            module_instance_id,
            event_code,
            row_count_select,
            row_count_insert,
            row_count_updated,
            row_count_deleted,
            row_count_discarded,
            row_count_rejected,
            to_utc_naive(end_timestamp),
            debug_param,
        )
        return self._invoke_procedure(_PROC_UPDATE_MODULE_INSTANCE, parameters)

    # -- Load windows --------------------------------------------------------

    def create_load_window(
        self: ProcedureInvoker,
        module_instance_id: int,
        load_window_attribute_name: str = 'INSCRIPTION_TIMESTAMP',
        module_instance_id_column_name: str = 'MODULE_INSTANCE_ID',
    ) -> Result[Any]:
        """Create a load window for a module instance via ``omd.CreateLoadWindow``.

        DIRECT derives the window by querying the module's ``DATA_OBJECT_SOURCE`` inside the
        DIRECT database, so that object must be reachable from there and have both columns
        named here. For data elsewhere, such as a Lakehouse, determine the window in the
        notebook and record it with :meth:`set_source_control_values`.

        Every call appends a row to ``omd.SOURCE_CONTROL``. ``data['StartValue']`` and
        ``data['EndValue']`` are strings holding the latest window of the module, and are
        absent after a failure.

        Parameters
        ----------
        module_instance_id : int
            Instance the window belongs to.
        load_window_attribute_name : str
            Column of the source object whose maximum ends the window. Only rows written by a
            module instance that ``Succeeded`` count; with none the window ends at ``0001-01-01``.
        module_instance_id_column_name : str
            Module instance id column of the source object.
        """
        debug_param = 'Y' if self.debug else 'N'
        parameters = (
            module_instance_id,
            load_window_attribute_name,
            module_instance_id_column_name,
            debug_param,
        )
        return self._invoke_procedure(_PROC_CREATE_LOAD_WINDOW, parameters)

    def get_source_control_values(
        self: ProcedureInvoker,
        module_instance_id: int | None = None,
        module_id: int | None = None,
        module_code: str | None = None,
    ) -> Result[Any]:
        """Read the latest load window of a module via ``omd.GetSourceControlValues``.

        Pass one of the three keys. ``data`` carries ``SourceControlId``, ``StartValue`` and
        ``EndValue``; values that are NULL are absent. ``Result.success`` is ``False`` when no
        window is recorded, which is the normal state before a module's first load.
        """
        debug_param = 'Y' if self.debug else 'N'
        parameters = (module_instance_id, module_id, module_code, debug_param)
        return self._invoke_procedure(_PROC_GET_SOURCE_CONTROL_VALUES, parameters)

    def set_source_control_values(
        self: ProcedureInvoker,
        module_instance_id: int,
        start_value: str,
        end_value: str | None = None,
    ) -> Result[Any]:
        """Record an explicit load window via ``omd.SetSourceControlValues``."""
        debug_param = 'Y' if self.debug else 'N'
        parameters = (module_instance_id, start_value, end_value, debug_param)
        return self._invoke_procedure(_PROC_SET_SOURCE_CONTROL_VALUES, parameters)


# Stored procedure descriptors -------------------------------------------------

_PROC_REGISTER_MODULE: Final[DirectProcedure] = DirectProcedure(
    name='omd.RegisterModule',
    # Before DIRECT 2.2.5 the procedure returns SuccessIndicator 'N' for a module it has just
    # created. It throws on every error, so an id means that the registration succeeded.
    query="""
DECLARE @ModuleId INT;
DECLARE @SuccessIndicator CHAR(1);
DECLARE @MessageLog NVARCHAR(MAX);
EXEC [omd].[RegisterModule]
  @ModuleCode             = ?,
  @ModuleAreaCode         = ?,
  @ModuleType             = ?,
  @Executable             = ?,
  @ModuleDescription      = ?,
  @ModuleSourceDataObject = ?,
  @ModuleTargetDataObject = ?,
  @ModuleFrequency        = ?,
  @ModuleActiveIndicator  = ?,
  @Debug                  = ?,
  @ModuleId               = @ModuleId OUTPUT,
  @SuccessIndicator       = @SuccessIndicator OUTPUT,
  @MessageLog             = @MessageLog OUTPUT;
SELECT
  @ModuleId AS [Metadata.ModuleId],
  COALESCE(@MessageLog, N'[]') AS [Metadata.MessageLog],
  CASE WHEN @ModuleId IS NOT NULL THEN N'Y' ELSE COALESCE(@SuccessIndicator, N'N') END AS SuccessIndicator
FOR JSON PATH, WITHOUT_ARRAY_WRAPPER;
""",
)

_PROC_ADD_MODULE_TO_BATCH: Final[DirectProcedure] = DirectProcedure(
    name='omd.AddModuleToBatch',
    query="""
DECLARE @SuccessIndicator CHAR(1);
DECLARE @MessageLog NVARCHAR(MAX);
EXEC [omd].[AddModuleToBatch]
  @ModuleCode      = ?,
  @BatchCode       = ?,
  @Sequence        = ?,
  @ActiveIndicator = ?,
  @Debug           = ?,
  @SuccessIndicator = @SuccessIndicator OUTPUT,
  @MessageLog       = @MessageLog OUTPUT;
SELECT
  COALESCE(@SuccessIndicator, N'N') AS SuccessIndicator,
  COALESCE(@MessageLog, N'[]') AS [Metadata.MessageLog]
FOR JSON PATH, WITHOUT_ARRAY_WRAPPER;
""",
)

_PROC_CREATE_MODULE_INSTANCE: Final[DirectProcedure] = DirectProcedure(
    name='omd.CreateModuleInstance',
    # See _PROC_CREATE_BATCH_INSTANCE for why error 266 is caught.
    query="""
DECLARE @ModuleInstanceId BIGINT;
DECLARE @ModuleInstanceStartTimestamp DATETIME2;
DECLARE @SuccessIndicator CHAR(1);
DECLARE @MessageLog NVARCHAR(MAX);
BEGIN TRY
  EXEC [omd].[CreateModuleInstance]
    @ModuleCode                   = ?,
    @Query                        = ?,
    @BatchInstanceId              = ?,
    @ExecutionContext             = ?,
    @Debug                        = ?,
    @ModuleInstanceId             = @ModuleInstanceId OUTPUT,
    @ModuleInstanceStartTimestamp = @ModuleInstanceStartTimestamp OUTPUT,
    @SuccessIndicator             = @SuccessIndicator OUTPUT,
    @MessageLog                   = @MessageLog OUTPUT;
END TRY
BEGIN CATCH
  IF ERROR_NUMBER() <> 266 THROW;
END CATCH;
IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
SELECT
  @ModuleInstanceId AS [Metadata.ModuleInstanceId],
  @ModuleInstanceStartTimestamp AS [Metadata.ModuleInstanceStartTimestamp],
  COALESCE(@MessageLog, N'[]') AS [Metadata.MessageLog],
  COALESCE(@SuccessIndicator, N'N') AS SuccessIndicator
FOR JSON PATH, WITHOUT_ARRAY_WRAPPER;
""",
)

_PROC_MODULE_EVALUATION: Final[DirectProcedure] = DirectProcedure(
    name='omd.ModuleEvaluation',
    query="""
DECLARE @InternalProcessingStatusCode NVARCHAR(100);
DECLARE @RollbackStatement NVARCHAR(MAX);
DECLARE @SuccessIndicator CHAR(1);
DECLARE @MessageLog NVARCHAR(MAX);
EXEC [omd].[ModuleEvaluation]
  @ModuleInstanceId             = ?,
  @ModuleInstanceIdColumnName   = ?,
  @ExecuteRollbackIndicator     = ?,
  @Debug                        = ?,
  @InternalProcessingStatusCode = @InternalProcessingStatusCode OUTPUT,
  @RollbackStatement            = @RollbackStatement OUTPUT,
  @SuccessIndicator             = @SuccessIndicator OUTPUT,
  @MessageLog                   = @MessageLog OUTPUT;
SELECT
  COALESCE(@SuccessIndicator, N'N') AS SuccessIndicator,
  COALESCE(@InternalProcessingStatusCode, N'') AS [Metadata.InternalProcessingStatusCode],
  @RollbackStatement AS [Metadata.RollbackStatement],
  COALESCE(@MessageLog, N'[]') AS [Metadata.MessageLog]
FOR JSON PATH, WITHOUT_ARRAY_WRAPPER;
""",
)

_PROC_UPDATE_MODULE_INSTANCE: Final[DirectProcedure] = DirectProcedure(
    name='omd.UpdateModuleInstance',
    query="""
DECLARE @SuccessIndicator CHAR(1);
DECLARE @MessageLog NVARCHAR(MAX);
EXEC [omd].[UpdateModuleInstance]
  @ModuleInstanceId  = ?,
  @EventCode         = ?,
  @RowCountSelect    = ?,
  @RowCountInsert    = ?,
  @RowCountUpdated   = ?,
  @RowCountDeleted   = ?,
  @RowCountDiscarded = ?,
  @RowCountRejected  = ?,
  @EndTimestamp      = ?,
  @Debug             = ?,
  @SuccessIndicator  = @SuccessIndicator OUTPUT,
  @MessageLog        = @MessageLog OUTPUT;
SELECT
  COALESCE(@SuccessIndicator, N'N') AS SuccessIndicator,
  COALESCE(@MessageLog, N'[]') AS [Metadata.MessageLog]
FOR JSON PATH, WITHOUT_ARRAY_WRAPPER;
""",
)

_PROC_CREATE_LOAD_WINDOW: Final[DirectProcedure] = DirectProcedure(
    name='omd.CreateLoadWindow',
    query="""
DECLARE @StartValue NVARCHAR(100);
DECLARE @EndValue NVARCHAR(100);
DECLARE @SuccessIndicator CHAR(1);
DECLARE @MessageLog NVARCHAR(MAX);
EXEC [omd].[CreateLoadWindow]
  @ModuleInstanceId           = ?,
  @LoadWindowAttributeName    = ?,
  @ModuleInstanceIdColumnName = ?,
  @Debug                      = ?,
  @StartValue                 = @StartValue OUTPUT,
  @EndValue                   = @EndValue OUTPUT,
  @SuccessIndicator           = @SuccessIndicator OUTPUT,
  @MessageLog                 = @MessageLog OUTPUT;
SELECT
  @StartValue AS StartValue,
  @EndValue AS EndValue,
  COALESCE(@SuccessIndicator, N'N') AS SuccessIndicator,
  COALESCE(@MessageLog, N'[]') AS [Metadata.MessageLog]
FOR JSON PATH, WITHOUT_ARRAY_WRAPPER;
""",
)

_PROC_GET_SOURCE_CONTROL_VALUES: Final[DirectProcedure] = DirectProcedure(
    name='omd.GetSourceControlValues',
    query="""
DECLARE @SourceControlId BIGINT;
DECLARE @StartValue NVARCHAR(100);
DECLARE @EndValue NVARCHAR(100);
DECLARE @SuccessIndicator CHAR(1);
DECLARE @MessageLog NVARCHAR(MAX);
EXEC [omd].[GetSourceControlValues]
  @ModuleInstanceId = ?,
  @ModuleId         = ?,
  @ModuleCode       = ?,
  @Debug            = ?,
  @SourceControlId  = @SourceControlId OUTPUT,
  @StartValue       = @StartValue OUTPUT,
  @EndValue         = @EndValue OUTPUT,
  @SuccessIndicator = @SuccessIndicator OUTPUT,
  @MessageLog       = @MessageLog OUTPUT;
SELECT
  @SourceControlId AS SourceControlId,
  @StartValue AS StartValue,
  @EndValue AS EndValue,
  COALESCE(@SuccessIndicator, N'N') AS SuccessIndicator,
  COALESCE(@MessageLog, N'[]') AS [Metadata.MessageLog]
FOR JSON PATH, WITHOUT_ARRAY_WRAPPER;
""",
)

_PROC_SET_SOURCE_CONTROL_VALUES: Final[DirectProcedure] = DirectProcedure(
    name='omd.SetSourceControlValues',
    query="""
DECLARE @SourceControlId BIGINT;
DECLARE @SuccessIndicator CHAR(1);
DECLARE @MessageLog NVARCHAR(MAX);
EXEC [omd].[SetSourceControlValues]
  @ModuleInstanceId = ?,
  @StartValue       = ?,
  @EndValue         = ?,
  @Debug            = ?,
  @SourceControlId  = @SourceControlId OUTPUT,
  @SuccessIndicator = @SuccessIndicator OUTPUT,
  @MessageLog       = @MessageLog OUTPUT;
SELECT
  @SourceControlId AS SourceControlId,
  COALESCE(@SuccessIndicator, N'N') AS SuccessIndicator,
  COALESCE(@MessageLog, N'[]') AS [Metadata.MessageLog]
FOR JSON PATH, WITHOUT_ARRAY_WRAPPER;
""",
)

"""Watermark stores: remember how far each pipeline source has been loaded.

An incremental load asks a store for its next window, loads the rows in it, and commits the new watermark only after
the write succeeded, so a failed run repeats the same window instead of skipping rows::

    start, end = store.window('sales', 'orders', overlap=timedelta(minutes=5)).unwrap()
    batch = filter_watermark(source_df, window=(start, end), column='modified_ts')
    ...  # write batch
    store.commit('sales', 'orders', end, start=start)

Two stores share that interface (:class:`WatermarkStoreProtocol`):

- :class:`WatermarkStore` keeps the watermarks in a Delta control table, by default
  ``<MetadataConfig.control_schema>.watermarks``. Commits are blind appends, which never conflict with each other, so
  notebooks that commit different sources at the same moment all succeed; reads take the newest row per key and
  :meth:`WatermarkStore.compact` removes superseded rows.
- :class:`DirectWatermarkStore` keeps them in the ``omd.SOURCE_CONTROL`` table of a DIRECT database.

This module imports PySpark only inside the Delta store's methods, so :class:`DirectWatermarkStore` also works in a
Fabric Python notebook.
"""

from __future__ import annotations

import logging
import time
import uuid
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

from ..lakehouse.catalog import TableName, quote_identifier, split_identifier
from ..lakehouse.tables import TablePolicy, ensure_table
from ..metadata_conventions import active_config
from ..result import Result
from ..utils._retry import RetryPolicy, is_delta_conflict, retry_call
from ..utils._spark import require_spark_session

if TYPE_CHECKING:
    from collections.abc import Callable

    from pyspark.sql import Column, DataFrame, SparkSession

    from ..direct_interface.orchestrator import DirectOrchestrator
    from ..metadata_conventions import MetadataConfig

logger = logging.getLogger(__name__)

__all__ = ['DirectWatermarkStore', 'WatermarkStore', 'WatermarkStoreProtocol']

#: Table name of the Delta store inside ``MetadataConfig.control_schema``.
DEFAULT_TABLE = 'watermarks'

#: Table policy of the control table: every commit is a small append, so compact them as they land.
CONTROL_TABLE_POLICY = TablePolicy(auto_compact=True)

#: Columns of the Delta control table, in order.
_COLUMNS: tuple[tuple[str, str], ...] = (
    ('pipeline', 'STRING NOT NULL'),
    ('source', 'STRING NOT NULL'),
    ('value', 'STRING NOT NULL'),
    ('start_value', 'STRING'),
    ('committed_ts', 'TIMESTAMP NOT NULL'),
    ('run_id', 'STRING'),
    ('commit_id', 'STRING NOT NULL'),
)

#: Start value DIRECT itself records for a module's first window (``omd.CreateLoadWindow``).
DIRECT_FIRST_START = '0001-01-01'
#: Start of the message ``omd.GetSourceControlValues`` logs when a module has no window yet.
DIRECT_NO_WINDOW_MESSAGE = 'No existing source control values found'


def _sleep(seconds: float) -> None:
    """Sleep between retries (a module-level function so tests can replace it)."""
    time.sleep(seconds)


def _check_text(label: str, value: Any) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f'{label} must be a non-empty string, got {value!r}')
    return value


def _check_optional_text(label: str, value: Any) -> str | None:
    if value is not None and not isinstance(value, str):
        raise ValueError(f'{label} must be a string or None, got {type(value).__name__}')
    return value


def _check_retries(retries: Any) -> int:
    if isinstance(retries, bool) or not isinstance(retries, int) or retries < 0:
        raise ValueError(f'retries must be an integer >= 0, got {retries!r}')
    return retries


def _next_window(last: str | None, *, overlap: timedelta, now: datetime | None) -> Result[tuple[str | None, str]]:
    """Return ``(last - overlap, now)``; ``start`` stays ``None`` when nothing was committed."""
    if not isinstance(overlap, timedelta) or overlap < timedelta(0):
        return Result.failed(f'overlap must be a timedelta >= 0, got {overlap!r}')
    if now is not None and now.tzinfo is None:
        return Result.failed('now must be timezone-aware; pass datetime.now(UTC) or a value with tzinfo')
    try:
        end = (now or datetime.now(UTC)).astimezone(UTC).isoformat()
    except OverflowError as exc:
        return Result.failed(f'now {now!r} cannot be expressed in UTC', exception=exc)
    if last is None or not overlap:
        return Result.ok((last, end))
    try:
        parsed = datetime.fromisoformat(last)
    except ValueError:
        return Result.failed(f'watermark {last!r} is not an ISO 8601 timestamp, so an overlap cannot apply to it')
    try:
        start = parsed - overlap
    except OverflowError as exc:
        return Result.failed(
            f'watermark {last!r} minus overlap {overlap} is before the earliest datetime', exception=exc
        )
    return Result.ok((start.isoformat(), end))


def _is_direct_no_window(res: Result[Any]) -> bool:
    """Return whether a failed ``omd.GetSourceControlValues`` call means only "no window recorded".

    DIRECT also answers ``SuccessIndicator = 'N'`` when the procedure caught a database error and
    ``THROW_ON_FAILURE`` is off; that path logs a ``CRITICAL`` entry. Only the procedure's own
    not-found message with no ``CRITICAL`` entry counts as an empty store; anything else is a failure.
    """
    if res.exception is not None or not isinstance(res.data, dict):
        return False
    if res.metadata.get('success_indicator') != 'N':
        return False
    log = res.metadata.get('MessageLog')
    if not isinstance(log, list):
        return False
    entries = [item for item in log if isinstance(item, dict)]
    if any(str(item.get('severity', '')).upper() == 'CRITICAL' for item in entries):
        return False
    return any(str(item.get('message', '')).startswith(DIRECT_NO_WINDOW_MESSAGE) for item in entries)


@runtime_checkable
class WatermarkStoreProtocol(Protocol):
    """The interface every watermark store offers.

    Code that loads incrementally should accept this protocol, so the same notebook runs against the Delta store or
    the DIRECT store.
    """

    def get(self, pipeline: str, source: str, default: str | None = None) -> Result[str | None]:
        """Return the last committed watermark, or *default* when none was committed."""
        ...

    def window(
        self,
        pipeline: str,
        source: str,
        *,
        overlap: timedelta = timedelta(0),
        now: datetime | None = None,
    ) -> Result[tuple[str | None, str]]:
        """Return ``(start, end)`` for the next load."""
        ...

    def commit(
        self,
        pipeline: str,
        source: str,
        value: str,
        *,
        start: str | None = None,
        run_id: str | None = None,
    ) -> Result[None]:
        """Store *value* as the new watermark."""
        ...


class WatermarkStore:
    """Watermarks in a Delta control table, so an incremental load can resume where it stopped.

    Every :meth:`commit` appends one row; :meth:`get` returns the newest row per ``(pipeline, source)``. Appends never
    conflict with each other, so concurrent notebooks committing different sources all succeed, and the table keeps
    the history of every window that was loaded. Run :meth:`compact` now and then (for example from a nightly
    maintenance notebook) to remove superseded rows.

    Two commits of the same key at the same moment do not fail; the one with the later commit time wins. Give each
    source to one pipeline at a time.

    Parameters
    ----------
    spark : SparkSession | None
        Session to use; the active session when ``None``.
    table : str | TableName | None
        Control table. Defaults to ``<config.control_schema>.watermarks`` (``meta.watermarks``). A two-part name is
        ``schema.table`` in a schema-enabled lakehouse; create the schema first.
    config : MetadataConfig | None
        Supplies ``control_schema`` for the default table name (the active config when ``None``).
    retries : int
        Retries of a Delta write conflict in :meth:`commit` and :meth:`compact`.

    Examples
    --------
    >>> store = WatermarkStore(spark)  # doctest: +SKIP
    >>> store.ensure_table().unwrap()  # doctest: +SKIP
    '`meta`.`watermarks`'
    >>> start, end = store.window('sales', 'orders').unwrap()  # doctest: +SKIP
    >>> # ... load the rows in [start, end) and write them ...
    >>> store.commit('sales', 'orders', end, start=start).success  # doctest: +SKIP
    True
    """

    def __init__(
        self,
        spark: SparkSession | None = None,
        table: str | TableName | None = None,
        *,
        config: MetadataConfig | None = None,
        retries: int = 3,
    ) -> None:
        cfg = config if config is not None else active_config()
        self.spark = require_spark_session(spark)
        if table is None:
            name = TableName.parse(quote_identifier(*split_identifier(cfg.control_schema), DEFAULT_TABLE))
        elif isinstance(table, TableName):
            name = table
        else:
            name = TableName.parse(table)
        self.table: TableName = name
        self.retries = _check_retries(retries)

    def __repr__(self) -> str:
        """Return a short description with the table name."""
        return f'WatermarkStore({self.table.sql})'

    def _retry[T](self, func: Callable[[], T], description: str) -> T:
        policy = RetryPolicy(max_attempts=self.retries + 1, sleep=lambda seconds: _sleep(seconds))
        return retry_call(
            lambda _attempt: func(), policy=policy, description=description, is_retryable=is_delta_conflict
        )

    def _frame(self) -> DataFrame:
        return self.spark.table(self.table.sql)

    @staticmethod
    def _newest_first() -> list[Column]:
        from pyspark.sql import functions as F

        return [F.col('committed_ts').desc(), F.col('commit_id').desc()]

    def ensure_table(self) -> Result[str]:
        """Create the control table if it does not exist, with auto compaction on (:data:`CONTROL_TABLE_POLICY`).

        The schema (and lakehouse) in the table name must already exist; create it with
        :func:`~fabric_utils.lakehouse.tables.ensure_schema`.

        Returns
        -------
        Result[str]
            The quoted table name.

        Examples
        --------
        >>> WatermarkStore(spark, 'meta.watermarks').ensure_table().unwrap()  # doctest: +SKIP
        '`meta`.`watermarks`'
        """
        columns = ', '.join(f'{quote_identifier(name)} {kind}' for name, kind in _COLUMNS)
        res = ensure_table(
            self.spark,
            self.table,
            columns,
            policy=CONTROL_TABLE_POLICY,
            comment='fabric_utils watermark store: one row per commit, newest row per (pipeline, source) wins',
        )
        if not res.success:
            return Result.failed(res.error_message or f'could not create {self.table.sql}', exception=res.exception)
        return Result.ok(self.table.sql)

    def get(self, pipeline: str, source: str, default: str | None = None) -> Result[str | None]:
        """Return the last committed watermark, or *default* when nothing was committed.

        Parameters
        ----------
        pipeline, source : str
            Identify the watermark.
        default : str | None
            Returned when the key has no row.

        Returns
        -------
        Result[str | None]
            Failed when the table cannot be read.

        Examples
        --------
        >>> store.get('sales', 'orders', default='1900-01-01').unwrap()  # doctest: +SKIP
        '2026-11-14T00:00:00+00:00'
        """

        def _run() -> str | None:
            from pyspark.sql import functions as F

            _check_text('pipeline', pipeline)
            _check_text('source', source)
            rows = (
                self._frame()
                .where((F.col('pipeline') == F.lit(pipeline)) & (F.col('source') == F.lit(source)))
                .orderBy(*self._newest_first())
                .select('value')
                .limit(1)
                .collect()
            )
            return rows[0][0] if rows else default

        return Result.wrap(_run)

    def window(
        self,
        pipeline: str,
        source: str,
        *,
        overlap: timedelta = timedelta(0),
        now: datetime | None = None,
    ) -> Result[tuple[str | None, str]]:
        """Return ``(start, end)`` for the next load: the last watermark minus *overlap*, and now in UTC.

        The window suits :func:`~fabric_utils.patterns.transforms.filter_watermark` (inclusive start, exclusive end).
        ``start`` is ``None`` on the first run, so the first load reads everything up to ``end``.

        Parameters
        ----------
        pipeline, source : str
            Identify the watermark.
        overlap : timedelta
            Re-read this much before the last watermark to catch late-arriving rows. Needs an ISO 8601 timestamp as
            the committed value; the rows read twice must be safe to load again (a merge, not an append).
        now : datetime | None
            End of the window (timezone-aware); defaults to the current UTC time.

        Returns
        -------
        Result[tuple[str | None, str]]
            ISO 8601 strings. Failed when the table cannot be read, or an overlap meets a value that is not a
            timestamp.

        Examples
        --------
        >>> store.window('sales', 'orders', overlap=timedelta(minutes=5)).unwrap()  # doctest: +SKIP
        ('2026-11-13T23:55:00+00:00', '2026-11-14T06:00:00.123456+00:00')
        """
        last = self.get(pipeline, source)
        if not last.success:
            return Result.failed(last.error_message or 'could not read the watermark', exception=last.exception)
        return _next_window(last.data, overlap=overlap, now=now)

    def commit(
        self,
        pipeline: str,
        source: str,
        value: str,
        *,
        start: str | None = None,
        run_id: str | None = None,
    ) -> Result[None]:
        """Append *value* as the new watermark; call it only after the load succeeded.

        Parameters
        ----------
        pipeline, source : str
            Identify the watermark.
        value : str
            The new watermark, usually the ``end`` from :meth:`window`.
        start : str | None
            Start of the window that was loaded; recorded in ``start_value`` for audit.
        run_id : str | None
            Recorded in ``run_id``, for example the notebook run id.

        Returns
        -------
        Result[None]
            Failed for invalid arguments, a missing table or a Delta error that outlasted the retries.

        Examples
        --------
        >>> store.commit('sales', 'orders', '2026-11-14T06:00:00+00:00', run_id='run-42').success  # doctest: +SKIP
        True
        """
        commit_id = uuid.uuid4().hex

        def _run() -> None:
            from pyspark.sql import types as T

            row = (
                _check_text('pipeline', pipeline),
                _check_text('source', source),
                _check_text('value', value),
                _check_optional_text('start', start),
                datetime.now(UTC),
                _check_optional_text('run_id', run_id),
                commit_id,
            )
            schema = T.StructType(
                [
                    T.StructField('pipeline', T.StringType(), False),
                    T.StructField('source', T.StringType(), False),
                    T.StructField('value', T.StringType(), False),
                    T.StructField('start_value', T.StringType(), True),
                    T.StructField('committed_ts', T.TimestampType(), False),
                    T.StructField('run_id', T.StringType(), True),
                    T.StructField('commit_id', T.StringType(), False),
                ]
            )
            frame = self.spark.createDataFrame([row], schema)
            # writeTo().append() needs the table to exist, so a typo never creates a second store. A retry after an
            # ambiguous failure can append the same commit twice; both rows carry one commit_id and read the same.
            self._retry(lambda: frame.writeTo(self.table.sql).append(), f'watermark commit to {self.table.sql}')
            logger.info('Committed watermark %s/%s = %s to %s', pipeline, source, value, self.table.sql)

        return Result.wrap(_run)

    def compact(self) -> Result[int]:
        """Delete every row except the newest per ``(pipeline, source)``.

        Runs one ``MERGE``. A commit that lands while it runs is either kept (it is newer than every row the merge
        deletes) or makes the merge conflict and retry.

        Returns
        -------
        Result[int]
            The number of rows deleted.

        Examples
        --------
        >>> store.compact().unwrap()  # doctest: +SKIP
        41
        """

        def _run() -> int:
            from delta.tables import DeltaTable
            from pyspark.sql import functions as F
            from pyspark.sql.window import Window

            def _merge() -> int:
                newest = (
                    self._frame()
                    .withColumn(
                        '_rank',
                        F.row_number().over(Window.partitionBy('pipeline', 'source').orderBy(*self._newest_first())),
                    )
                    .where(F.col('_rank') == 1)
                    .select('pipeline', 'source', 'committed_ts', 'commit_id')
                )
                older = (F.col('t.committed_ts') < F.col('s.committed_ts')) | (
                    (F.col('t.committed_ts') == F.col('s.committed_ts')) & (F.col('t.commit_id') < F.col('s.commit_id'))
                )
                matched = (
                    (F.col('t.pipeline') == F.col('s.pipeline')) & (F.col('t.source') == F.col('s.source')) & older
                )
                result = (
                    DeltaTable.forName(self.spark, self.table.sql)
                    .alias('t')
                    .merge(newest.alias('s'), matched)
                    .whenMatchedDelete()
                    .execute()
                )
                row = result.first() if result is not None else None
                return int((row.asDict().get('num_deleted_rows') if row is not None else 0) or 0)

            deleted = self._retry(_merge, f'watermark compaction of {self.table.sql}')
            logger.info('Compacted %s: %d superseded rows deleted', self.table.sql, deleted)
            return deleted

        return Result.wrap(_run)


class DirectWatermarkStore:
    """Watermarks in the ``omd.SOURCE_CONTROL`` table of a DIRECT database.

    DIRECT keys a load window by module, so *source* is the DIRECT module code and *pipeline* (for example the
    batch code) is accepted for the shared interface but not used to look anything up. :meth:`commit` records the
    window for one module instance with ``omd.SetSourceControlValues``; :meth:`get` reads the module's newest window
    with ``omd.GetSourceControlValues``.

    ``omd.CreateLoadWindow`` is not used: it records the window when the run starts, so a failed run would still move
    the watermark, and it derives the window from a source object inside the DIRECT database, not from Lakehouse
    data.

    DIRECT answers an unknown module code the same way as a module that has never been loaded, so a misspelt code
    reads as a first run (``start`` is ``None``). Check the code before the first load.

    Parameters
    ----------
    orchestrator : DirectOrchestrator
        Client for the DIRECT database (anything with ``get_source_control_values`` and
        ``set_source_control_values``).
    module_instance_id : int | None
        Module instance that :meth:`commit` records the window for, unless a ``run_id`` is passed there.

    Examples
    --------
    >>> from fabric_utils.direct_interface import DirectOrchestrator  # doctest: +SKIP
    >>> orchestrator = DirectOrchestrator()  # doctest: +SKIP
    >>> store = DirectWatermarkStore(orchestrator, module_instance_id=1234)  # doctest: +SKIP
    >>> start, end = store.window('BATCH_SALES', 'MOD_ORDERS').unwrap()  # doctest: +SKIP
    >>> store.commit('BATCH_SALES', 'MOD_ORDERS', end, start=start).success  # doctest: +SKIP
    True
    """

    def __init__(self, orchestrator: DirectOrchestrator, *, module_instance_id: int | None = None) -> None:
        if module_instance_id is not None and (
            isinstance(module_instance_id, bool) or not isinstance(module_instance_id, int) or module_instance_id <= 0
        ):
            raise ValueError(f'module_instance_id must be a positive integer, got {module_instance_id!r}')
        self.orchestrator = orchestrator
        self.module_instance_id = module_instance_id

    def __repr__(self) -> str:
        """Return a short description with the module instance id."""
        return f'DirectWatermarkStore(module_instance_id={self.module_instance_id!r})'

    def get(self, pipeline: str, source: str, default: str | None = None) -> Result[str | None]:
        """Return the end of the module's newest window, or *default* when it has none.

        Parameters
        ----------
        pipeline : str
            Not used for the lookup (DIRECT module codes are unique).
        source : str
            DIRECT module code.
        default : str | None
            Returned when the module has no window.

        Returns
        -------
        Result[str | None]
            Failed when the database call fails, returns no payload, or answers ``SuccessIndicator = 'N'`` for any
            reason other than DIRECT's "no source control values found" message (for example a database error
            caught by the procedure).

        Examples
        --------
        >>> store.get('BATCH_SALES', 'MOD_ORDERS').unwrap()  # doctest: +SKIP
        '2026-11-14T00:00:00+00:00'
        """
        try:
            _check_text('pipeline', pipeline)
            _check_text('source', source)
        except ValueError as exc:
            return Result.from_exception(exc)
        res = self.orchestrator.get_source_control_values(module_code=source)
        if res.success:
            data = res.data if isinstance(res.data, dict) else {}
            value = data.get('EndValue')
            return Result.ok(str(value) if value is not None else default)
        if _is_direct_no_window(res):
            return Result.ok(default)
        return Result.failed(
            res.error_message or f'could not read the source control values of {source!r}', exception=res.exception
        )

    def window(
        self,
        pipeline: str,
        source: str,
        *,
        overlap: timedelta = timedelta(0),
        now: datetime | None = None,
    ) -> Result[tuple[str | None, str]]:
        """Return ``(start, end)`` for the next load: the module's last window end minus *overlap*, and now in UTC.

        Parameters
        ----------
        pipeline : str
            Not used for the lookup.
        source : str
            DIRECT module code.
        overlap : timedelta
            Re-read this much before the last watermark; needs an ISO 8601 timestamp as the stored value.
        now : datetime | None
            End of the window (timezone-aware); defaults to the current UTC time.

        Returns
        -------
        Result[tuple[str | None, str]]
            ISO 8601 strings; ``start`` is ``None`` when the module has no window yet.

        Examples
        --------
        >>> store.window('BATCH_SALES', 'MOD_ORDERS').unwrap()  # doctest: +SKIP
        (None, '2026-11-14T06:00:00.123456+00:00')
        """
        last = self.get(pipeline, source)
        if not last.success:
            return Result.failed(last.error_message or 'could not read the watermark', exception=last.exception)
        return _next_window(last.data, overlap=overlap, now=now)

    def commit(
        self,
        pipeline: str,
        source: str,
        value: str,
        *,
        start: str | None = None,
        run_id: str | None = None,
    ) -> Result[None]:
        """Record ``[start, value]`` as the window of the module instance; call it only after the load succeeded.

        Parameters
        ----------
        pipeline : str
            Not used.
        source : str
            DIRECT module code; when *start* is ``None`` its last window end becomes the start.
        value : str
            End of the window that was loaded.
        start : str | None
            Start of the window that was loaded. Defaults to the module's last window end, or ``'0001-01-01'``
            (DIRECT's own first start) when it has none.
        run_id : str | None
            Module instance id to record the window for; defaults to ``module_instance_id``.

        Returns
        -------
        Result[None]
            Failed for invalid arguments, a missing instance id or a failed database call.

        Examples
        --------
        >>> store.commit('BATCH_SALES', 'MOD_ORDERS', '2026-11-14T06:00:00+00:00').success  # doctest: +SKIP
        True
        """
        try:
            _check_text('pipeline', pipeline)
            _check_text('source', source)
            _check_text('value', value)
            _check_optional_text('start', start)
            instance_id = self._instance_id(run_id)
        except ValueError as exc:
            return Result.from_exception(exc)
        if start is None:
            last = self.get(pipeline, source)
            if not last.success:
                return Result.failed(last.error_message or 'could not read the watermark', exception=last.exception)
            start = last.data if last.data is not None else DIRECT_FIRST_START
        res = self.orchestrator.set_source_control_values(instance_id, start, value)
        if not res.success:
            return Result.failed(
                res.error_message or f'could not record the window of module instance {instance_id}',
                exception=res.exception,
            )
        logger.info('Recorded DIRECT window [%s, %s] for module instance %s (%s)', start, value, instance_id, source)
        return Result.ok(None)

    def _instance_id(self, run_id: str | None) -> int:
        if run_id is None:
            if self.module_instance_id is None:
                raise ValueError('commit needs a module instance id: pass run_id= or module_instance_id= to the store')
            return self.module_instance_id
        try:
            instance_id = int(run_id)
        except (TypeError, ValueError):
            raise ValueError(f'run_id must be a DIRECT module instance id (an integer), got {run_id!r}') from None
        if instance_id <= 0:
            raise ValueError(f'run_id must be a positive module instance id, got {run_id!r}')
        return instance_id

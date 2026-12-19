"""Delta Lake 4.2 table maintenance for Microsoft Fabric Runtime 2.0.

Per-table operations (``optimize_table``, ``vacuum_table``,
``purge_deletion_vectors``, ``set_liquid_clustering``, ``table_health``)
accept either a catalog name (``schema.table``, ``lakehouse.schema.table``)
or a storage path (``abfss://…/Tables/x``, ``Tables/x``) and return
:class:`~fabric_utils.result.Result` envelopes. Workspace-wide operations
discover tables through :mod:`fabric_utils.lakehouse.catalog` and default to
``dry_run=True``; destructive drops additionally require ``confirm=True``.

Guidance baked in:

* Liquid clustering (``CLUSTER BY``) is the recommended layout; partitioning
  is never recommended and ``OPTIMIZE … FULL`` reclusters clustered tables.
* ``VACUUM`` never shortens retention silently: anything below
  :data:`VACUUM_MINIMUM_RETENTION_HOURS` is refused unless ``force=True``.
* Nothing here prints; progress is logged and results are returned as data
  (render with :meth:`MaintenanceResult.render`).
"""

from __future__ import annotations

import logging
import re
import threading
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Final

from fabric_utils.result import Result
from fabric_utils.utils._spark import require_spark_session

from .catalog import (
    LakehouseInfo,
    TableName,
    TableRef,
    current_workspace_id,
    current_workspace_name,
    get_all_lakehouses,
    is_current_workspace,
    list_all_tables,
    quote_identifier,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from pyspark.sql import SparkSession

__all__ = [
    'VACUUM_MINIMUM_RETENTION_HOURS',
    'MaintenanceError',
    'MaintenanceResult',
    'TableHealth',
    'TableRowCount',
    'count_all_table_rows',
    'drop_tables_by_pattern',
    'optimize_all_tables',
    'optimize_table',
    'purge_deletion_vectors',
    'set_liquid_clustering',
    'table_health',
    'target_identifier',
    'vacuum_all_tables',
    'vacuum_table',
]

logger = logging.getLogger(__name__)

#: Delta's default ``delta.deletedFileRetentionDuration`` (7 days). The single place this number lives.
VACUUM_MINIMUM_RETENTION_HOURS: Final[int] = 168

_RETENTION_CHECK_KEY: Final[str] = 'spark.databricks.delta.retentionDurationCheck.enabled'
#: Serialises the set-and-restore of the retention check across threads of one Python process.
_RETENTION_CHECK_LOCK: Final[threading.Lock] = threading.Lock()
_SMALL_FILE_BYTES: Final[int] = 32 * 1024 * 1024
_SMALL_FILE_COUNT_THRESHOLD: Final[int] = 20
_PATH_PREFIXES: Final[tuple[str, ...]] = ('abfss://', 'abfs://', 'file:', '/')
_INTERVAL_RX: Final[re.Pattern[str]] = re.compile(
    r'^\s*(?:interval\s+)?(\d+(?:\.\d+)?)\s*(week|day|hour|minute|second)s?\s*$', re.IGNORECASE
)
_UNIT_HOURS: Final[dict[str, float]] = {
    'week': 168.0,
    'day': 24.0,
    'hour': 1.0,
    'minute': 1 / 60,
    'second': 1 / 3600,
}


def _parse_interval_hours(text: str | None) -> float | None:
    """Parse a Delta interval such as ``'interval 7 days'`` into hours."""
    if not text:
        return None
    match = _INTERVAL_RX.match(text)
    if match is None:
        return None
    return float(match.group(1)) * _UNIT_HOURS[match.group(2).lower()]


def _retention_floor_hours(spark: SparkSession, ident: str) -> float:
    """Read the table's deleted-file retention duration, falling back to Delta's 168-hour default."""
    try:
        rows = spark.sql(f'DESCRIBE DETAIL {ident}').collect()
        if not rows:
            return float(VACUUM_MINIMUM_RETENTION_HOURS)
        row = rows[0]
        if isinstance(row, dict):
            detail = row
        elif hasattr(row, 'asDict'):
            detail = row.asDict(recursive=True)
        else:
            return float(VACUUM_MINIMUM_RETENTION_HOURS)
        if not isinstance(detail, dict):
            return float(VACUUM_MINIMUM_RETENTION_HOURS)
    except Exception:
        return float(VACUUM_MINIMUM_RETENTION_HOURS)
    properties = detail.get('properties') or {}
    if not isinstance(properties, dict):
        return float(VACUUM_MINIMUM_RETENTION_HOURS)
    retention = _parse_interval_hours(properties.get('delta.deletedFileRetentionDuration'))
    return retention if retention is not None else float(VACUUM_MINIMUM_RETENTION_HOURS)


# ── Result types ──────────────────────────────────────────────────────────


@dataclass(frozen=True)
class TableHealth:
    """Snapshot of a Delta table's physical layout (from ``DESCRIBE DETAIL`` + ``DESCRIBE HISTORY``)."""

    target: str
    location: str
    num_files: int
    size_bytes: int
    avg_file_bytes: float
    deletion_vectors_estimate: int | None
    clustering_columns: tuple[str, ...]
    partition_columns: tuple[str, ...]
    min_reader_version: int | None
    min_writer_version: int | None
    table_features: tuple[str, ...]
    last_modified: datetime | None
    properties: dict[str, str] = field(default_factory=dict)
    recommendations: tuple[str, ...] = ()

    @property
    def is_clustered(self) -> bool:
        """Return ``True`` when liquid clustering is configured."""
        return bool(self.clustering_columns)

    def as_dict(self) -> dict[str, Any]:
        """Return a JSON-friendly dictionary."""
        return {
            'target': self.target,
            'location': self.location,
            'num_files': self.num_files,
            'size_bytes': self.size_bytes,
            'avg_file_bytes': self.avg_file_bytes,
            'deletion_vectors_estimate': self.deletion_vectors_estimate,
            'clustering_columns': list(self.clustering_columns),
            'partition_columns': list(self.partition_columns),
            'min_reader_version': self.min_reader_version,
            'min_writer_version': self.min_writer_version,
            'table_features': list(self.table_features),
            'last_modified': self.last_modified.isoformat() if self.last_modified else None,
            'properties': dict(self.properties),
            'recommendations': list(self.recommendations),
        }


@dataclass(frozen=True)
class MaintenanceError:
    """One failed table-level operation inside a workspace-wide run."""

    lakehouse: str
    schema: str | None
    table: str | None
    operation: str
    error: str
    ts: str


@dataclass(frozen=True)
class TableRowCount:
    """Row count of one table (``row_count == -1`` when counting failed)."""

    lakehouse: str
    schema: str | None
    table: str | None
    row_count: int
    error: str | None = None


@dataclass
class MaintenanceResult:
    """Aggregate outcome of a workspace-wide maintenance run."""

    operation: str
    tables_processed: int = 0
    tables_skipped: int = 0
    statements: list[str] = field(default_factory=list)
    errors: list[MaintenanceError] = field(default_factory=list)
    skipped_reasons: list[str] = field(default_factory=list)
    dry_run: bool = False

    @property
    def has_errors(self) -> bool:
        """Return ``True`` when at least one table failed."""
        return bool(self.errors)

    def log_error(self, ref: TableRef, operation: str, exc: Exception) -> None:
        """Record a table-level failure."""
        self.errors.append(
            MaintenanceError(ref.lakehouse, ref.schema, ref.table, operation, str(exc), datetime.now(UTC).isoformat())
        )

    def render(self) -> str:
        """Return a human-readable summary (render with ``utils.print`` helpers)."""
        prefix = '[DRY RUN] ' if self.dry_run else ''
        lines = [
            f'{prefix}{self.operation} complete.',
            f'  Processed: {self.tables_processed}  Skipped: {self.tables_skipped}  Errors: {len(self.errors)}',
        ]
        if self.dry_run and self.statements:
            lines.append('  Statements:')
            lines.extend(f'    {stmt}' for stmt in self.statements)
        if self.skipped_reasons:
            lines.append('  Skipped tables:')
            lines.extend(f'    {reason}' for reason in self.skipped_reasons)
        if self.errors:
            lines.append('  Error summary:')
            for e in self.errors:
                lines.append(f'    {e.ts} | {e.operation} | {e.lakehouse}/{e.schema}/{e.table}')
                lines.append(f'      {e.error}')
        return '\n'.join(lines)


# ── Target identifiers ────────────────────────────────────────────────────


def _is_path(target: str) -> bool:
    lowered = target.lower()
    if lowered.startswith(_PATH_PREFIXES) or lowered.startswith('tables/'):
        return True
    # A slash inside a backtick-quoted part belongs to a catalog name, not to a path.
    return '/' in target and '`' not in target


def target_identifier(table_or_path: str | TableName) -> str:
    """Return the SQL identifier for a catalog name or storage path.

    Dotted catalog names (one to four parts) are parsed with backtick awareness
    and quoted part by part; a :class:`~fabric_utils.lakehouse.catalog.TableName`
    renders as its ``.sql``; a path becomes ``delta.`<path>``. Backticks are not
    valid in paths.
    """
    if isinstance(table_or_path, TableName):
        return table_or_path.sql
    target = table_or_path.strip()
    if not target:
        raise ValueError('table_or_path must not be empty')
    if _is_path(target):
        if '`' in target:
            raise ValueError('Backticks are not supported in Delta storage paths')
        return f'delta.{quote_identifier(target)}'
    return TableName.parse(target).sql


def _column_list(columns: Sequence[str]) -> str:
    if isinstance(columns, str):
        # A bare string would be read character by character: 'id' would become (`i`, `d`).
        raise ValueError(f'columns must be a list of column names, not the string {columns!r}')
    return ', '.join(quote_identifier(column) for column in columns)


def _run(spark: SparkSession, statement: str, *, operation: str) -> Result[str]:
    """Execute ``statement``, returning it as the Result payload (with metrics rows in metadata)."""
    logger.info('%s: %s', operation, statement)
    try:
        rows = spark.sql(statement).collect()
    except Exception as exc:
        logger.warning('%s failed: %s', operation, exc)
        return Result.failed(f'{operation} failed: {exc}', data=statement, exception=exc)
    metadata: dict[str, Any] = {'operation': operation}
    if rows:
        try:
            metadata['rows'] = [row.asDict(recursive=True) for row in rows]
        except Exception:  # pragma: no cover - non-Row results from mocks
            metadata['rows'] = list(rows)
    return Result.ok(statement, metadata=metadata)


# ── Per-table operations ──────────────────────────────────────────────────


def optimize_table(
    spark: SparkSession,
    table_or_path: str | TableName,
    *,
    zorder_by: Sequence[str] | None = None,
    vorder: bool | None = None,
    full: bool = False,
) -> Result[str]:
    """Compact small files of a Delta table so reads are faster (``OPTIMIZE``).

    Parameters
    ----------
    spark : SparkSession
        Session to run the statement on.
    table_or_path : str | TableName
        ``schema.table`` / ``lakehouse.schema.table`` or a storage path.
    zorder_by : Sequence[str] | None
        ``ZORDER BY`` columns for tables that do not use liquid clustering.
        Incompatible with liquid-clustered tables and with ``full``; liquid
        clustering is the recommended layout on Runtime 2.0.
    vorder : bool | None
        ``True`` appends Fabric's ``VORDER`` clause; ``None``/``False`` leaves
        the session default in charge.
    full : bool
        ``OPTIMIZE … FULL`` — recluster every file of a liquid-clustered table.

    Returns
    -------
    Result[str]
        The executed statement; ``metadata['rows']`` carries the OPTIMIZE metrics.

    Examples
    --------
    >>> res = optimize_table(spark, 'dbo.sales')  # doctest: +SKIP
    >>> res.success  # doctest: +SKIP
    True
    >>> optimize_table(spark, 'dbo.sales', zorder_by=['id'], full=True).success  # doctest: +SKIP
    False
    """
    if zorder_by and full:
        return Result.failed('zorder_by and full are mutually exclusive: FULL applies to liquid-clustered tables.')
    try:
        ident = target_identifier(table_or_path)
        zorder_clause = f' ZORDER BY ({_column_list(zorder_by)})' if zorder_by else ''
    except ValueError as exc:
        return Result.failed(str(exc), exception=exc)
    statement = f'OPTIMIZE {ident}'
    if full:
        statement += ' FULL'
    statement += zorder_clause
    if vorder:
        statement += ' VORDER'
    return _run(spark, statement, operation='OPTIMIZE')


def vacuum_table(
    spark: SparkSession,
    table_or_path: str | TableName,
    *,
    retention_hours: int | None = None,
    dry_run: bool = False,
    force: bool = False,
) -> Result[str]:
    """Delete old unreferenced files to reclaim storage (``VACUUM``), using the table retention by default.

    An explicit retention below the table's ``delta.deletedFileRetentionDuration``
    is refused unless ``force=True``. When omitted, Delta uses the table property.

    Parameters
    ----------
    spark : SparkSession
        Session to run the statement on.
    table_or_path : str | TableName
        ``schema.table`` or a storage path.
    retention_hours : int | None
        Explicit retention in hours. ``None`` leaves the table's retention unchanged.
    dry_run : bool
        Append ``DRY RUN`` so Delta lists the files it would delete.
    force : bool
        Allow retention below the Delta minimum (time travel to older versions breaks).

    Notes
    -----
    ``force=True`` switches ``spark.databricks.delta.retentionDurationCheck.enabled`` off for the statement and
    restores the previous value afterwards. The set-and-restore is guarded by a module-level
    :class:`threading.Lock`, so concurrent forced vacuums in one Python process do not clobber each other's saved
    value. The setting itself is session-wide while the statement runs: other code using the same Spark session
    (for example ``runMultiple`` children) could see the check switched off. Whether such notebooks share
    session settings has not been verified in a Fabric workspace.

    Examples
    --------
    >>> vacuum_table(spark, 'dbo.sales', dry_run=True).success  # lists files only  # doctest: +SKIP
    True
    >>> vacuum_table(spark, 'dbo.sales', retention_hours=1).success  # refused: below retention  # doctest: +SKIP
    False
    """
    if retention_hours is not None and retention_hours < 0:
        return Result.failed('retention_hours must be >= 0')
    try:
        ident = target_identifier(table_or_path)
    except ValueError as exc:
        return Result.failed(str(exc), exception=exc)
    retention_floor = _retention_floor_hours(spark, ident) if retention_hours is not None else None
    if retention_hours is not None and retention_floor is not None and retention_hours < retention_floor and not force:
        return Result.failed(
            f'retention_hours={retention_hours} is below the table retention of {retention_floor:g} hours for '
            f'{ident}; pass force=True to override (time travel to older versions will break).'
        )
    statement = f'VACUUM {ident}'
    if retention_hours is not None:
        statement += f' RETAIN {int(retention_hours)} HOURS'
    if dry_run:
        statement += ' DRY RUN'

    force_retention = retention_hours is not None and retention_floor is not None and retention_hours < retention_floor
    if not force_retention:
        return _run(spark, statement, operation='VACUUM')

    with _RETENTION_CHECK_LOCK:
        previous = _conf_get(spark, _RETENTION_CHECK_KEY)
        spark.conf.set(_RETENTION_CHECK_KEY, 'false')
        try:
            result = _run(spark, statement, operation='VACUUM')
        finally:
            if previous is None:
                spark.conf.unset(_RETENTION_CHECK_KEY)
            else:
                spark.conf.set(_RETENTION_CHECK_KEY, previous)
    return result.set_metadata(forced=True)


def purge_deletion_vectors(spark: SparkSession, table_or_path: str | TableName) -> Result[str]:
    """Rewrite files carrying deletion vectors (``REORG TABLE … APPLY (PURGE)``).

    ``OPTIMIZE`` already purges files above the deleted-rows threshold; use this when deleted rows must be
    removed from the data files, for example for compliance.

    Parameters
    ----------
    spark : SparkSession
        Session that runs the statement.
    table_or_path : str | TableName
        Table name (one to four parts), a :class:`~fabric_utils.lakehouse.catalog.TableName`, or a storage path.

    Returns
    -------
    Result[str]
        The statement that ran; a failed result carries the error.
    """
    try:
        ident = target_identifier(table_or_path)
    except ValueError as exc:
        return Result.failed(str(exc), exception=exc)
    return _run(spark, f'REORG TABLE {ident} APPLY (PURGE)', operation='REORG PURGE')


def set_liquid_clustering(spark: SparkSession, table_or_path: str | TableName, columns: Sequence[str]) -> Result[str]:
    """Enable (or, with an empty ``columns``, remove) liquid clustering via ``ALTER TABLE … CLUSTER BY``.

    Run :func:`optimize_table` with ``full=True`` afterwards to recluster existing data.

    Parameters
    ----------
    spark : SparkSession
        Session that runs the statement.
    table_or_path : str | TableName
        Table name (one to four parts), a :class:`~fabric_utils.lakehouse.catalog.TableName`, or a storage path.
    columns : Sequence[str]
        Clustering columns, as a list; an empty list removes clustering. A bare string is refused.

    Returns
    -------
    Result[str]
        The statement that ran; a failed result carries the error.
    """
    try:
        ident = target_identifier(table_or_path)
        clause = f'({_column_list(columns)})' if columns else 'NONE'
    except ValueError as exc:
        return Result.failed(str(exc), exception=exc)
    return _run(spark, f'ALTER TABLE {ident} CLUSTER BY {clause}', operation='CLUSTER BY')


def _conf_get(spark: SparkSession, key: str) -> str | None:
    try:
        return spark.conf.get(key, None)
    except Exception:  # pragma: no cover - defensive
        return None


def _to_int(value: Any) -> int | None:
    try:
        return int(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def _deletion_vectors_estimate(spark: SparkSession, ident: str) -> int | None:
    """Approximate the live deletion-vector count from ``DESCRIBE HISTORY`` metrics.

    ``DESCRIBE DETAIL`` does not expose deletion vectors, so this sums the
    ``numDeletionVectorsAdded/Removed`` operation metrics over the retained
    history. Returns ``None`` when the history is unavailable.
    """
    try:
        rows = spark.sql(f'DESCRIBE HISTORY {ident}').select('operationMetrics').collect()
    except Exception as exc:
        logger.debug('DESCRIBE HISTORY failed for %s: %s', ident, exc)
        return None
    total = 0
    for row in rows:
        metrics = row[0] or {}
        total += _to_int(metrics.get('numDeletionVectorsAdded')) or 0
        total -= _to_int(metrics.get('numDeletionVectorsRemoved')) or 0
    return max(total, 0)


def _recommendations(
    *, num_files: int, avg_file_bytes: float, dv_estimate: int | None, partition_columns: Sequence[str]
) -> tuple[str, ...]:
    notes: list[str] = []
    if num_files > _SMALL_FILE_COUNT_THRESHOLD and avg_file_bytes < _SMALL_FILE_BYTES:
        notes.append(f'{num_files} files averaging {avg_file_bytes / 1024 / 1024:.1f} MiB: run optimize_table().')
    if dv_estimate:
        notes.append(
            f'About {dv_estimate} deletion vectors recorded in history. OPTIMIZE rewrites files above the '
            'deleted-rows threshold; run purge_deletion_vectors() only when deleted rows must be physically removed '
            '(for example for compliance).'
        )
    if partition_columns:
        notes.append(
            f'Partitioned by {list(partition_columns)}: prefer liquid clustering (set_liquid_clustering) over '
            'partitioning on Runtime 2.0.'
        )
    return tuple(notes)


def table_health(spark: SparkSession, table_or_path: str | TableName) -> Result[TableHealth]:
    """Check whether a Delta table needs maintenance: file layout, deletion vectors, clustering and protocol.

    Parameters
    ----------
    spark : SparkSession
        Session that runs the statement.
    table_or_path : str | TableName
        Table name (one to four parts), a :class:`~fabric_utils.lakehouse.catalog.TableName`, or a storage path.

    Returns
    -------
    Result[TableHealth]
        The figures read from ``DESCRIBE DETAIL`` and the table properties.

    Examples
    --------
    >>> health = table_health(spark, 'dbo.sales').unwrap()  # doctest: +SKIP
    >>> health.num_files, health.is_clustered  # doctest: +SKIP
    (12, False)
    """
    try:
        ident = target_identifier(table_or_path)
    except ValueError as exc:
        return Result.failed(str(exc), exception=exc)

    def _execute() -> TableHealth:
        detail = spark.sql(f'DESCRIBE DETAIL {ident}').collect()[0].asDict()
        num_files = _to_int(detail.get('numFiles')) or 0
        size_bytes = _to_int(detail.get('sizeInBytes')) or 0
        avg = (size_bytes / num_files) if num_files else 0.0
        clustering = tuple(str(c) for c in (detail.get('clusteringColumns') or ()))
        partitions = tuple(str(c) for c in (detail.get('partitionColumns') or ()))
        dv_estimate = _deletion_vectors_estimate(spark, ident)
        return TableHealth(
            target=str(table_or_path),
            location=str(detail.get('location') or ''),
            num_files=num_files,
            size_bytes=size_bytes,
            avg_file_bytes=avg,
            deletion_vectors_estimate=dv_estimate,
            clustering_columns=clustering,
            partition_columns=partitions,
            min_reader_version=_to_int(detail.get('minReaderVersion')),
            min_writer_version=_to_int(detail.get('minWriterVersion')),
            table_features=tuple(str(f) for f in (detail.get('tableFeatures') or ())),
            last_modified=detail.get('lastModified'),
            properties={str(k): str(v) for k, v in (detail.get('properties') or {}).items()},
            recommendations=_recommendations(
                num_files=num_files, avg_file_bytes=avg, dv_estimate=dv_estimate, partition_columns=partitions
            ),
        )

    return Result.wrap(_execute)


# ── Workspace-wide operations ─────────────────────────────────────────────


def _discover_tables(
    workspace_name: str | None,
    workspace_id: str | None,
    *,
    exclude_lakehouses: Sequence[str] | None,
    include_lakehouses: Sequence[str] | None = None,
    spark: SparkSession,
) -> tuple[list[tuple[LakehouseInfo, TableRef]], list[MaintenanceError]]:
    """Discover all tables across all lakehouses in a workspace."""
    if not is_current_workspace(workspace_id):
        raise ValueError('workspace-wide maintenance can only target the current workspace; pass workspace_id=None')
    current_name = current_workspace_name()
    if workspace_name and (not current_name or workspace_name.casefold() != current_name.casefold()):
        raise ValueError('workspace-wide maintenance can only target the current workspace; pass workspace_id=None')
    excluded = {name.casefold() for name in (exclude_lakehouses or [])}
    included = {name.casefold() for name in include_lakehouses} if include_lakehouses is not None else None
    ws_id = workspace_id or current_workspace_id()
    tables: list[tuple[LakehouseInfo, TableRef]] = []
    errors: list[MaintenanceError] = []
    for lh in get_all_lakehouses(ws_id):
        normalized_name = lh.display_name.casefold()
        if normalized_name in excluded or (included is not None and normalized_name not in included):
            continue
        try:
            for ref in list_all_tables(lh.display_name, workspace_name, ws_id, spark=spark):
                tables.append((lh, ref))
        except Exception as exc:
            logger.warning('Table discovery failed for lakehouse %r: %s', lh.display_name, exc)
            errors.append(
                MaintenanceError(lh.display_name, None, None, 'discovery', str(exc), datetime.now(UTC).isoformat())
            )
    return tables, errors


def _table_kind(spark: SparkSession, ref: TableRef) -> tuple[str, str]:
    """Return the extended table ``Type`` and ``Provider`` from Spark metadata."""
    rows = spark.sql(f'DESCRIBE TABLE EXTENDED {ref.qualified_name}').collect()
    details: dict[str, str] = {}
    for row in rows:
        if hasattr(row, 'asDict'):
            values = row.asDict(recursive=True)
            name, value = values.get('col_name'), values.get('data_type')
        elif isinstance(row, dict):
            name, value = row.get('col_name'), row.get('data_type')
        else:
            name, value = row[0], row[1]
        if name is not None and value is not None:
            details[str(name).strip().casefold()] = str(value).strip()
    table_type = details.get('type')
    provider = details.get('provider', '')
    if table_type is None:
        raise ValueError(f'DESCRIBE TABLE EXTENDED did not report Type for {ref.qualified_name}')
    return table_type, provider


def _run_workspace_operation(
    operation: str,
    workspace_name: str | None,
    workspace_id: str | None,
    *,
    exclude_lakehouses: Sequence[str] | None,
    include_lakehouses: Sequence[str] | None = None,
    dry_run: bool,
    spark: SparkSession | None,
    statement_for: Callable[[TableRef], str | None],
    delta_only: bool = False,
    max_tables: int | None = None,
    strict: bool = False,
) -> Result[MaintenanceResult]:
    """Discover tables, build one statement per table and execute (or list) them."""

    def _execute() -> MaintenanceResult:
        session = require_spark_session(spark)
        result = MaintenanceResult(operation=operation, dry_run=dry_run)
        tables, discovery_errors = _discover_tables(
            workspace_name,
            workspace_id,
            exclude_lakehouses=exclude_lakehouses,
            include_lakehouses=include_lakehouses,
            spark=session,
        )
        result.errors.extend(discovery_errors)
        candidates: list[tuple[TableRef, str]] = []
        for _lh, ref in tables:
            if delta_only:
                try:
                    table_type, provider = _table_kind(session, ref)
                except Exception as exc:
                    result.log_error(ref, operation, exc)
                    continue
                normalized_type = table_type.strip().upper()
                if normalized_type == 'VIEW' or 'MATERIALIZED' in normalized_type:
                    result.tables_skipped += 1
                    reason = 'view' if normalized_type == 'VIEW' else 'materialized view'
                    result.skipped_reasons.append(f'{ref.qualified_name}: {reason}')
                    continue
                if provider.casefold() != 'delta':
                    result.tables_skipped += 1
                    result.skipped_reasons.append(f'{ref.qualified_name}: provider {provider or "unknown"}')
                    continue
            statement = statement_for(ref)
            if statement is None:
                result.tables_skipped += 1
                continue
            candidates.append((ref, statement))

        if max_tables is not None and not dry_run and len(candidates) > max_tables:
            raise ValueError(
                f'{len(candidates)} tables match the drop patterns; max_tables={max_tables} prevents destructive DROP.'
            )

        for ref, statement in candidates:
            result.statements.append(statement)
            if dry_run:
                logger.info('[DRY RUN] %s', statement)
            else:
                try:
                    session.sql(statement).collect()
                    logger.info('%s: %s', operation, ref.qualified_name)
                except Exception as exc:
                    result.log_error(ref, operation, exc)
                    continue
            result.tables_processed += 1
        logger.info(result.render())
        return result

    outcome = Result.wrap(_execute)
    if strict and outcome.success and outcome.data is not None and outcome.data.has_errors:
        count = len(outcome.data.errors)
        outcome.success = False
        outcome.error_message = f'{operation} finished with {count} table error(s); see data.errors.'
    return outcome


def optimize_all_tables(
    workspace_name: str | None = None,
    workspace_id: str | None = None,
    *,
    exclude_lakehouses: Sequence[str] | None = None,
    vorder: bool | None = None,
    dry_run: bool = True,
    strict: bool = False,
    spark: SparkSession | None = None,
) -> Result[MaintenanceResult]:
    """Run ``OPTIMIZE`` on every Delta table in every lakehouse of a workspace.

    Parameters
    ----------
    workspace_name, workspace_id : str | None
        Workspace to scan; both default to the current workspace.
    exclude_lakehouses : Sequence[str] | None
        Lakehouse display names to skip.
    vorder : bool | None
        ``True`` appends ``VORDER`` to every statement.
    dry_run : bool
        ``True`` (default) only collects the statements that would run.
    strict : bool
        ``True`` returns a failed ``Result`` when any table errored; the :class:`MaintenanceResult` stays in
        ``result.data``. The default returns a successful ``Result`` even then; check ``result.data.has_errors``.
    spark : SparkSession | None
        Session; resolved automatically when omitted.
    """
    suffix = ' VORDER' if vorder else ''
    return _run_workspace_operation(
        'OPTIMIZE',
        workspace_name,
        workspace_id,
        exclude_lakehouses=exclude_lakehouses,
        dry_run=dry_run,
        spark=spark,
        statement_for=lambda ref: f'OPTIMIZE {ref.qualified_name}{suffix}',
        delta_only=True,
        strict=strict,
    )


def vacuum_all_tables(
    workspace_name: str | None = None,
    workspace_id: str | None = None,
    *,
    retention_hours: int | None = None,
    exclude_lakehouses: Sequence[str] | None = None,
    dry_run: bool = True,
    strict: bool = False,
    spark: SparkSession | None = None,
) -> Result[MaintenanceResult]:
    """Run ``VACUUM`` on every Delta table using table retention by default.

    An explicit retention below :data:`VACUUM_MINIMUM_RETENTION_HOURS` is
    refused up front (use :func:`vacuum_table` with ``force=True`` for individual tables).

    With ``strict=True`` a run in which any table errored returns a failed ``Result`` that still carries the
    :class:`MaintenanceResult` in ``result.data``; the default returns a successful ``Result``, so check
    ``result.data.has_errors``.
    """
    if retention_hours is not None and retention_hours < VACUUM_MINIMUM_RETENTION_HOURS:
        return Result.failed(
            f'retention_hours={retention_hours} is below the Delta minimum of {VACUUM_MINIMUM_RETENTION_HOURS}.'
        )

    def statement_for(ref: TableRef) -> str:
        statement = f'VACUUM {ref.qualified_name}'
        if retention_hours is not None:
            statement += f' RETAIN {int(retention_hours)} HOURS'
        return statement

    return _run_workspace_operation(
        'VACUUM',
        workspace_name,
        workspace_id,
        exclude_lakehouses=exclude_lakehouses,
        dry_run=dry_run,
        spark=spark,
        statement_for=statement_for,
        delta_only=True,
        strict=strict,
    )


def drop_tables_by_pattern(
    workspace_name: str | None = None,
    workspace_id: str | None = None,
    *,
    suffix_patterns: Sequence[str] | None = None,
    include_lakehouses: Sequence[str] | None = None,
    max_tables: int = 50,
    exclude_lakehouses: Sequence[str] | None = None,
    dry_run: bool = True,
    confirm: bool = False,
    strict: bool = False,
    spark: SparkSession | None = None,
) -> Result[MaintenanceResult]:
    """Drop tables whose names end with one of ``suffix_patterns`` (default ``['_bkp']``).

    Executing (``dry_run=False``) additionally requires ``confirm=True`` and
    refuses to drop more than *max_tables*. Preview with
    ``print(result.data.render())`` because dry-run statements are only logged
    at INFO otherwise.

    With ``strict=True`` a run in which any table errored returns a failed ``Result`` that still carries the
    :class:`MaintenanceResult` in ``result.data``; the default returns a successful ``Result``, so check
    ``result.data.has_errors``.
    """
    if not dry_run and not confirm:
        return Result.failed('drop_tables_by_pattern(dry_run=False) requires confirm=True to execute DROP TABLE.')
    if suffix_patterns is None:
        suffix_patterns = ('_bkp',)
    if isinstance(suffix_patterns, str):
        return Result.failed('suffix_patterns must be a sequence of strings, not a bare str.')
    if not suffix_patterns:
        return Result.failed('suffix_patterns must not be empty.')
    if any(not isinstance(p, str) or not p.strip() for p in suffix_patterns):
        return Result.failed('suffix_patterns must not contain empty or whitespace-only patterns.')
    if max_tables < 1:
        return Result.failed('max_tables must be at least 1.')
    patterns = tuple(p.lower() for p in suffix_patterns)

    def _statement(ref: TableRef) -> str | None:
        if not ref.table.lower().endswith(patterns):
            return None
        return f'DROP TABLE IF EXISTS {ref.qualified_name}'

    return _run_workspace_operation(
        'DROP BY PATTERN',
        workspace_name,
        workspace_id,
        exclude_lakehouses=exclude_lakehouses,
        include_lakehouses=include_lakehouses,
        dry_run=dry_run,
        spark=spark,
        statement_for=_statement,
        delta_only=True,
        max_tables=max_tables,
        strict=strict,
    )


def count_all_table_rows(
    workspace_name: str | None = None,
    workspace_id: str | None = None,
    *,
    exclude_lakehouses: Sequence[str] | None = None,
    spark: SparkSession | None = None,
) -> Result[list[TableRowCount]]:
    """Count rows in every table of every lakehouse in a workspace.

    Discovery failures and per-table count failures are returned as entries
    with ``row_count == -1`` and an ``error`` message rather than raised.
    """

    def _execute() -> list[TableRowCount]:
        session = require_spark_session(spark)
        tables, discovery_errors = _discover_tables(
            workspace_name, workspace_id, exclude_lakehouses=exclude_lakehouses, spark=session
        )
        counts: list[TableRowCount] = [
            TableRowCount(err.lakehouse, None, None, -1, err.error) for err in discovery_errors
        ]
        for _lh, ref in tables:
            try:
                row_count = int(session.table(ref.qualified_name).count())
                counts.append(TableRowCount(ref.lakehouse, ref.schema, ref.table, row_count))
                logger.info('%s: %s rows', ref.qualified_name, f'{row_count:,}')
            except Exception as exc:
                counts.append(TableRowCount(ref.lakehouse, ref.schema, ref.table, -1, str(exc)))
                logger.warning('%s: count failed: %s', ref.qualified_name, exc)
        return counts

    return Result.wrap(_execute)

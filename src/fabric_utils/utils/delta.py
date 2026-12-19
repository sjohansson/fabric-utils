"""Delta Lake helpers for Microsoft Fabric Runtime 2.0 (Spark 4.1, Delta 4.2).

What lives here:

* :func:`table_exists_and_has_rows` — catalog + data presence probe.
* :func:`refresh_delta_table_stats` and the materialized-lake-view helpers
  (:func:`create_psa_current_mlv`, :func:`refresh_mlv`) returning ``Result``.

PySpark and Delta are imported inside functions so the module can be imported
without a Spark session.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from textwrap import dedent
from typing import TYPE_CHECKING

from fabric_utils.lakehouse.catalog import (
    TableName,
    quote_identifier,
    relative_table_path,
    sql_string_literal,
)
from fabric_utils.metadata_conventions import active_config
from fabric_utils.result import Result
from fabric_utils.utils._notebookutils_stub import lazy_notebookutils
from fabric_utils.utils._spark import require_spark_session

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

    from fabric_utils.metadata_conventions import MetadataConfig

notebookutils = lazy_notebookutils()

__all__ = [
    'TableExistenceCheck',
    'create_psa_current_mlv',
    'refresh_delta_table_stats',
    'refresh_mlv',
    'table_exists_and_has_rows',
]

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class TableExistenceCheck:
    """Aggregate status about a Lakehouse table."""

    schema: str
    table: str
    schema_exists: bool
    table_exists: bool
    table_has_rows: bool
    filesystem_path_exists: bool
    lakehouse: str | None = None

    @property
    def qualified_name(self) -> str:
        """Return the Spark-qualified table identifier (``[lakehouse.]schema.table``)."""
        return TableName(None, self.lakehouse, self.schema, self.table).sql

    @property
    def table_path(self) -> str:
        """Return the managed Lakehouse path for the table."""
        return relative_table_path(self.table, self.schema)


def _fs_exists(path: str) -> bool:
    fs = getattr(notebookutils, 'fs', None)
    if fs is None or not hasattr(fs, 'exists'):
        return False
    try:
        return bool(fs.exists(path))
    except Exception:  # pragma: no cover - Fabric specific surface
        return False


def _table_exists(session: SparkSession, identifier: str) -> bool:
    """Return ``True`` when the quoted table identifier is in the catalog (single-string form; never ``(db, table)``)."""
    try:
        return bool(session.catalog.tableExists(identifier))
    except Exception:
        logger.debug(
            'Could not check whether table %s exists',
            identifier,
            exc_info=True,
        )
        return False


def _as_name(name: str | TableName) -> TableName:
    return name if isinstance(name, TableName) else TableName.parse(name)


def _safe_count(df: DataFrame) -> int:
    from fabric_utils.utils.frames import safe_count

    return safe_count(df)


def table_exists_and_has_rows(
    schema_name: str | TableName,
    table_name: str | None = None,
    *,
    lakehouse: str | None = None,
    check_rows: bool = True,
    spark: SparkSession | None = None,
) -> TableExistenceCheck:
    """Check a schema-enabled lakehouse table and optionally probe for a row.

    Call it as ``table_exists_and_has_rows('dbo', 'sales')`` for the default lakehouse,
    add ``lakehouse='other'`` for another lakehouse in the workspace, or pass a
    :class:`~fabric_utils.lakehouse.catalog.TableName` as the only positional argument.

    Parameters
    ----------
    schema_name : str | TableName
        Schema name, or a complete ``TableName`` (``schema`` required, no ``workspace``;
        then ``table_name`` and ``lakehouse`` must be omitted).
    table_name : str | None
        Table name (required unless ``schema_name`` is a ``TableName``).
    lakehouse : str | None
        Lakehouse to probe; ``None`` uses the default lakehouse.
    check_rows : bool, default True
        Probe for at least one row.
    spark : SparkSession, optional
        Session to use. Defaults to the active session.

    Notes
    -----
    ``filesystem_path_exists`` checks the default lakehouse's relative ``Tables/...`` path and is
    ``False`` whenever ``lakehouse`` is given.

    Examples
    --------
    >>> table_exists_and_has_rows('dbo', 'sales').table_exists  # doctest: +SKIP
    True
    >>> table_exists_and_has_rows(TableName.parse('lh.dbo.sales')).table_has_rows  # doctest: +SKIP
    True
    """
    if isinstance(schema_name, TableName):
        if table_name is not None or lakehouse is not None:
            raise ValueError('pass either a TableName or schema_name/table_name/lakehouse, not both')
        name = schema_name
    else:
        if table_name is None:
            raise ValueError('table_name is required')
        name = TableName(None, lakehouse, schema_name, table_name)
    if name.workspace:
        raise ValueError('table_exists_and_has_rows cannot probe other workspaces')
    if not name.schema:
        raise ValueError('a schema is required (schema-enabled lakehouse)')
    schema, table = name.schema, name.table
    session = require_spark_session(spark)
    fs_exists = False if name.lakehouse else _fs_exists(name.relative_path)

    def result(schema_exists: bool, exists: bool, has_rows: bool) -> TableExistenceCheck:
        return TableExistenceCheck(schema, table, schema_exists, exists, has_rows, fs_exists, name.lakehouse)

    schema_identifier = quote_identifier(*[p for p in (name.lakehouse, schema) if p])
    try:
        schema_exists = bool(session.catalog.databaseExists(schema_identifier if name.lakehouse else schema))
    except Exception:
        logger.debug('Could not check whether schema %s exists', schema, exc_info=True)
        schema_exists = False

    if not schema_exists:
        return result(False, False, False)

    qualified_name = name.sql
    if not _table_exists(session, qualified_name):
        return result(True, False, False)

    if not check_rows:
        return result(True, True, False)

    try:
        table_has_rows = bool(session.table(qualified_name).limit(1).take(1))
    except Exception:
        logger.debug('Could not probe rows of %s', qualified_name, exc_info=True)
        table_has_rows = False

    return result(True, True, table_has_rows)


# ── Statistics and maintenance ────────────────────────────────────────────


def refresh_delta_table_stats(
    schema_qualified_table_name: str | TableName,
    *,
    spark: SparkSession | None = None,
) -> Result[str]:
    """Refresh Delta or catalog statistics, returning the first supported statement.

    Tries ``ANALYZE TABLE ... COMPUTE DELTA STATISTICS`` first and falls back to
    ``ANALYZE TABLE ... COMPUTE STATISTICS``.

    Returns
    -------
    Result[str]
        The statement that succeeded. ``metadata['attempted']`` lists the
        statements tried in order and ``metadata['errors']`` the
        ``'statement: error'`` text of each one that failed, on success and
        on failure alike.
    """
    try:
        identifier = _as_name(schema_qualified_table_name).sql
    except ValueError as exc:
        return Result.failed(str(exc), exception=exc)
    try:
        session = require_spark_session(spark)
    except RuntimeError as exc:
        return Result.failed(str(exc), exception=exc)
    attempts = [
        f'ANALYZE TABLE {identifier} COMPUTE DELTA STATISTICS',
        f'ANALYZE TABLE {identifier} COMPUTE STATISTICS',
    ]
    attempted: list[str] = []
    errors: list[str] = []
    for statement in attempts:
        attempted.append(statement)
        try:
            session.sql(statement).collect()
        except Exception as exc:
            errors.append(f'{statement}: {exc}')
            continue
        return Result.ok(statement, metadata={'attempted': attempted, 'errors': errors})
    return Result.failed(
        f'ANALYZE TABLE not supported for {identifier}', metadata={'attempted': attempted, 'errors': errors}
    )


# ── Materialized lake views ───────────────────────────────────────────────


def create_psa_current_mlv(
    schema_qualified_mlv_name: str | TableName,
    schema_qualified_psa_table_name: str | TableName,
    business_key_column_name: str,
    psa_change_type_column_name: str | None = None,
    psa_effective_start_column_name: str | None = None,
    *,
    partition_column_name: str | None = None,
    tiebreak_column_name: str | None = None,
    tiebreak: bool = True,
    recreate: bool = False,
    spark: SparkSession | None = None,
    config: MetadataConfig | None = None,
) -> Result[str]:
    """Create a PSA current-state materialized lake view.

    The view keeps the latest version of each business key and drops keys whose
    latest change type is the delete marker. A NULL change type is not a delete,
    so those rows stay in the view.

    Parameters
    ----------
    schema_qualified_mlv_name : str | TableName
        ``schema.view`` name (or a ``TableName``) of the view to create. Fabric treats materialized
        lake view names as case-insensitive and stores them in lowercase.
    schema_qualified_psa_table_name : str | TableName
        ``schema.table`` name (or a ``TableName``) of the PSA source table.
    business_key_column_name : str
        Column that identifies one entity; the window partitions by it.
    psa_change_type_column_name : str, optional
        Change-type column. Defaults to ``config.psa_change_type``.
    psa_effective_start_column_name : str, optional
        Version start column. Defaults to ``config.psa_effective_from``.
    partition_column_name : str, optional
        Column for ``PARTITIONED BY``.
    tiebreak_column_name : str, optional
        Second ordering key used when two versions share the same effective
        start. Defaults to ``config.psa_audit_id``.
    tiebreak : bool, default True
        Set to ``False`` to order by the effective start column only.
    recreate : bool, default False
        Issue ``CREATE OR REPLACE`` instead of ``CREATE ... IF NOT EXISTS``.
    spark : SparkSession, optional
        Session to use. Defaults to the active session.
    config : MetadataConfig, optional
        Naming configuration. Defaults to ``active_config()``.

    Returns
    -------
    Result[str]
        The executed ``CREATE`` statement on success.

    Notes
    -----
    The ``ROW_NUMBER() OVER`` window forces a full refresh on every run.
    Microsoft recommends scheduling refreshes from the lakehouse lineage view
    instead of notebooks.
    """
    cfg = config if config is not None else active_config()
    change_type_col = psa_change_type_column_name or cfg.psa_change_type
    effective_start_col = psa_effective_start_column_name or cfg.psa_effective_from
    try:
        mlv_ident = _as_name(schema_qualified_mlv_name).sql
        psa_ident = _as_name(schema_qualified_psa_table_name).sql
        business_key_ident = quote_identifier(business_key_column_name)
        change_type_ident = quote_identifier(change_type_col)
        effective_start_ident = quote_identifier(effective_start_col)
        order_by = f'{effective_start_ident} DESC'
        if tiebreak:
            tiebreak_col = tiebreak_column_name if tiebreak_column_name is not None else cfg.psa_audit_id
            order_by += f', {quote_identifier(tiebreak_col)} DESC'
        partition_clause = (
            f'PARTITIONED BY ({quote_identifier(partition_column_name)})' if partition_column_name is not None else ''
        )
    except ValueError as exc:
        return Result.failed(str(exc), exception=exc)
    try:
        session = require_spark_session(spark)
    except RuntimeError as exc:
        return Result.failed(str(exc), exception=exc)
    delete_marker = sql_string_literal(cfg.change_type_delete)

    comment_text = f'Current PSA snapshot per {business_key_column_name} from {schema_qualified_psa_table_name}'
    comment_literal = sql_string_literal(comment_text)

    create_head = (
        'CREATE OR REPLACE MATERIALIZED LAKE VIEW' if recreate else 'CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS'
    )

    sql_statement = dedent(
        f"""
        {create_head} {mlv_ident}
        {partition_clause}
        COMMENT {comment_literal}
        AS
        SELECT s.t.*
        FROM (
            SELECT
                struct(*) AS t,
                ROW_NUMBER() OVER (
                    PARTITION BY {business_key_ident}
                    ORDER BY {order_by}
                ) AS rn
            FROM {psa_ident}
        ) AS s
        WHERE s.rn = 1
            AND NOT (s.t.{change_type_ident} <=> {delete_marker})
        """
    ).strip()

    try:
        session.sql(sql_statement)
    except Exception as exc:
        logger.warning('Creating materialized lake view %s failed: %s', schema_qualified_mlv_name, exc)
        return Result.from_exception(
            exc, error_message=f'Error creating PSA materialized lake view {schema_qualified_mlv_name}: {exc}'
        )
    return Result.ok(sql_statement, metadata={'recreated': recreate})


def refresh_mlv(
    schema_qualified_mlv_name: str | TableName,
    *,
    full_refresh: bool = False,
    spark: SparkSession | None = None,
) -> Result[str]:
    """Refresh an existing materialized lake view.

    Optimal refresh falls back to full refresh automatically when needed.
    Microsoft recommends scheduling refreshes from the lakehouse lineage
    view instead of notebooks.
    """
    try:
        identifier = _as_name(schema_qualified_mlv_name).sql
    except ValueError as exc:
        return Result.failed(str(exc), exception=exc)
    try:
        session = require_spark_session(spark)
    except RuntimeError as exc:
        return Result.failed(str(exc), exception=exc)
    full_clause = ' FULL' if full_refresh else ''
    sql_statement = f'REFRESH MATERIALIZED LAKE VIEW {identifier}{full_clause}'

    try:
        session.sql(sql_statement)
    except Exception as exc:
        logger.warning('Refreshing materialized lake view %s failed: %s', schema_qualified_mlv_name, exc)
        return Result.from_exception(
            exc, error_message=f'Error refreshing materialized lake view {schema_qualified_mlv_name}: {exc}'
        )
    return Result.ok(sql_statement)

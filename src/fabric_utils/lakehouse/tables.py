"""Create Delta tables with clustering and table properties, and check that Fabric readers can read them.

A first load should need no hand-written DDL:

* :class:`TablePolicy` holds the layout and the table properties, with presets per layer
  (:meth:`TablePolicy.bronze`, :meth:`~TablePolicy.silver`, :meth:`~TablePolicy.gold`).
* :func:`ensure_schema` and :func:`ensure_table` create what is missing and leave existing objects alone;
  :func:`ensure_table_for` derives the columns from a DataFrame, checks them with
  :func:`~fabric_utils.utils.schema_validate.validate_schema` and adds the audit columns the merge patterns need.
* :func:`apply_policy` brings an existing table in line with a policy.
* :func:`describe_table_features` and :func:`assert_fabric_compatible` read the protocol, the table features and the
  properties, and fail when the SQL analytics endpoint or Direct Lake cannot read the table.

Every preset sets ``delta.autoOptimize.autoCompact`` as a **table** property, so compaction does not
depend on the session that writes. PySpark is imported inside the functions only, so importing this module stays
Spark-free.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Final

from fabric_utils.metadata_conventions import active_config
from fabric_utils.result import Result

from .catalog import TableName, quote_identifier, split_identifier, sql_string_literal
from .maintenance import _parse_interval_hours

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.types import DataType, StructField, StructType

    from fabric_utils.metadata_conventions import MetadataConfig

__all__ = [
    'TableFeatures',
    'TablePolicy',
    'apply_policy',
    'assert_fabric_compatible',
    'describe_table_features',
    'ensure_schema',
    'ensure_table',
    'ensure_table_for',
]

logger = logging.getLogger(__name__)

# ── Fabric reader limits ──────────────────────────────────────────────────

#: Page the reader limits below are taken from.
FABRIC_COMPATIBILITY_SOURCE: Final[str] = 'https://learn.microsoft.com/fabric/fundamentals/delta-lake-interoperability'
#: Date the limits were last compared with :data:`FABRIC_COMPATIBILITY_SOURCE`.
FABRIC_COMPATIBILITY_CHECKED: Final[str] = '2026-11-16'

_SPARK_ONLY = 'a Delta 4 feature that only Spark notebooks and jobs read in Fabric'

#: Delta table features that the SQL analytics endpoint or Direct Lake cannot read, and why.
FABRIC_UNSUPPORTED_FEATURES: Final[Mapping[str, str]] = MappingProxyType(
    {
        'timestampNtz': 'TIMESTAMP_NTZ columns: neither the SQL analytics endpoint nor Direct Lake reads them',
        'variantType': f'VARIANT columns: {_SPARK_ONLY}',
        'variantType-preview': f'VARIANT columns: {_SPARK_ONLY}',
        'variantShredding-preview': f'shredded VARIANT columns: {_SPARK_ONLY}',
        'collations': f'collated string columns: {_SPARK_ONLY}',
        'collations-preview': f'collated string columns: {_SPARK_ONLY}',
        'coordinatedCommits-preview': f'coordinated commits: {_SPARK_ONLY}',
    }
)

#: Table property values that the SQL analytics endpoint or Direct Lake cannot read, and why.
FABRIC_UNSUPPORTED_PROPERTIES: Final[Mapping[tuple[str, str], str]] = MappingProxyType(
    {
        ('delta.columnMapping.mode', 'id'): (
            'column mapping by id: the SQL analytics endpoint cannot read it (Direct Lake can; mode name works for both)'
        ),
    }
)

# ── Table properties ──────────────────────────────────────────────────────

_PROPERTY_KEYS: Final[Mapping[str, str]] = MappingProxyType(
    {
        'change_data_feed': 'delta.enableChangeDataFeed',
        'vorder': 'delta.parquet.vorder.enabled',
        'auto_compact': 'delta.autoOptimize.autoCompact',
        'deletion_vectors': 'delta.enableDeletionVectors',
        'deleted_file_retention': 'delta.deletedFileRetentionDuration',
        'log_retention': 'delta.logRetentionDuration',
    }
)


def _check_flag(label: str, value: Any) -> None:
    if value is not None and not isinstance(value, bool):
        raise TypeError(f'{label} must be True, False or None, got {value!r}')


def _check_interval(label: str, value: Any) -> None:
    if value is None:
        return
    if not isinstance(value, str) or _parse_interval_hours(value) is None:
        raise ValueError(f"{label} must be a Delta interval such as 'interval 7 days', got {value!r}")


def _cluster_columns(columns: Sequence[str]) -> tuple[str, ...]:
    """Return *columns* as a tuple, refusing a bare string (``tuple('id')`` would cluster by ``'i'`` and ``'d'``)."""
    if isinstance(columns, str):
        raise TypeError(f'cluster_by takes a list of column names, got the string {columns!r}; pass [{columns!r}]')
    return tuple(columns)


@dataclass(frozen=True, slots=True)
class TablePolicy:
    """Layout and table properties for a Delta table.

    ``None`` leaves a property out, so the Delta or Runtime 2.0 default applies (deletion vectors are on by default in
    Runtime 2.0). V-Order slows every write; turn it on only for tables that Direct Lake reads.

    Parameters
    ----------
    cluster_by : Sequence[str]
        Liquid clustering columns (top-level names). Empty means no clustering when a table is created, and "leave the
        clustering alone" in :func:`apply_policy`.
    change_data_feed : bool | None
        ``delta.enableChangeDataFeed``: record row changes, so later layers and materialized lake views can read only
        what changed.
    vorder : bool | None
        ``delta.parquet.vorder.enabled``: V-Order for tables read by Direct Lake.
    auto_compact : bool | None
        ``delta.autoOptimize.autoCompact``: compact small files after writes, whichever session writes.
    deletion_vectors : bool | None
        ``delta.enableDeletionVectors``.
    deleted_file_retention : str | None
        ``delta.deletedFileRetentionDuration`` (for example ``'interval 7 days'``): how long ``VACUUM`` keeps removed
        files, and so how far back time travel and the change data feed reach.
    log_retention : str | None
        ``delta.logRetentionDuration`` (for example ``'interval 30 days'``): how long the table history is kept.

    Examples
    --------
    >>> TablePolicy.silver(cluster_by=['customer_id']).properties()
    {'delta.enableChangeDataFeed': 'true', 'delta.autoOptimize.autoCompact': 'true'}
    >>> TablePolicy(deleted_file_retention='interval 14 days').properties()
    {'delta.deletedFileRetentionDuration': 'interval 14 days'}
    """

    cluster_by: tuple[str, ...] = field(default=())
    change_data_feed: bool | None = None
    vorder: bool | None = None
    auto_compact: bool | None = None
    deletion_vectors: bool | None = None
    deleted_file_retention: str | None = None
    log_retention: str | None = None

    def __post_init__(self) -> None:
        """Normalise ``cluster_by`` to a tuple and validate every field."""
        columns = _cluster_columns(self.cluster_by)
        if any(not isinstance(c, str) or not c for c in columns):
            raise ValueError(f'cluster_by must hold non-empty column names, got {columns!r}')
        if len({c.casefold() for c in columns}) != len(columns):
            raise ValueError(f'cluster_by names a column twice: {columns!r}')
        object.__setattr__(self, 'cluster_by', columns)
        for label in ('change_data_feed', 'vorder', 'auto_compact', 'deletion_vectors'):
            _check_flag(label, getattr(self, label))
        _check_interval('deleted_file_retention', self.deleted_file_retention)
        _check_interval('log_retention', self.log_retention)

    @classmethod
    def bronze(cls, *, cluster_by: Sequence[str] = ()) -> TablePolicy:
        """Return the bronze preset: auto compaction for frequent small appends.

        Examples
        --------
        >>> TablePolicy.bronze().properties()
        {'delta.autoOptimize.autoCompact': 'true'}
        """
        return cls(cluster_by=_cluster_columns(cluster_by), auto_compact=True)

    @classmethod
    def silver(cls, *, cluster_by: Sequence[str] = ()) -> TablePolicy:
        """Return the silver preset: auto compaction and the change data feed for the layers downstream.

        Examples
        --------
        >>> TablePolicy.silver().change_data_feed
        True
        """
        return cls(cluster_by=_cluster_columns(cluster_by), change_data_feed=True, auto_compact=True)

    @classmethod
    def gold(cls, *, cluster_by: Sequence[str] = ()) -> TablePolicy:
        """Return the gold preset: the silver preset plus V-Order, for tables that Direct Lake reads.

        Examples
        --------
        >>> TablePolicy.gold().vorder
        True
        """
        return cls(cluster_by=_cluster_columns(cluster_by), change_data_feed=True, vorder=True, auto_compact=True)

    def properties(self) -> dict[str, str]:
        """Return the table properties this policy sets, as ``TBLPROPERTIES`` keys and values.

        Examples
        --------
        >>> TablePolicy(vorder=False).properties()
        {'delta.parquet.vorder.enabled': 'false'}
        """
        result: dict[str, str] = {}
        for attr, key in _PROPERTY_KEYS.items():
            value = getattr(self, attr)
            if value is None:
                continue
            result[key] = ('true' if value else 'false') if isinstance(value, bool) else str(value)
        return result


@dataclass(frozen=True, slots=True)
class TableFeatures:
    """Protocol, table features, properties and clustering of a Delta table (from ``DESCRIBE DETAIL``).

    Attributes
    ----------
    name : str
        Quoted table name.
    min_reader_version, min_writer_version : int | None
        Delta protocol versions.
    features : tuple[str, ...]
        Delta table features, for example ``('appendOnly', 'deletionVectors', 'invariants')``.
    properties : Mapping[str, str]
        Table properties.
    clustering_columns : tuple[str, ...]
        Liquid clustering columns as Delta reports them.

    Examples
    --------
    >>> TableFeatures('`t`', 3, 7, ('timestampNtz',), {}, ()).fabric_issues()
    ['timestampNtz: TIMESTAMP_NTZ columns: neither the SQL analytics endpoint nor Direct Lake reads them']
    """

    name: str
    min_reader_version: int | None
    min_writer_version: int | None
    features: tuple[str, ...]
    properties: Mapping[str, str]
    clustering_columns: tuple[str, ...]

    def fabric_issues(self) -> list[str]:
        """Return why the SQL analytics endpoint or Direct Lake cannot read the table (empty when they can)."""
        issues = [
            f'{name}: {FABRIC_UNSUPPORTED_FEATURES[name]}'
            for name in self.features
            if name in FABRIC_UNSUPPORTED_FEATURES
        ]
        lowered = {str(k).casefold(): str(v).casefold() for k, v in self.properties.items()}
        for (key, value), reason in FABRIC_UNSUPPORTED_PROPERTIES.items():
            if lowered.get(key.casefold()) == value.casefold():
                issues.append(f'{key}={value}: {reason}')
        return issues


# ── DDL rendering ─────────────────────────────────────────────────────────


def _table_name(name: str | TableName) -> TableName:
    if isinstance(name, TableName):
        return name
    if not isinstance(name, str):
        raise TypeError(f'table name must be a string or a TableName, got {type(name).__name__}')
    return TableName.parse(name)


def _comment_sql(value: Any) -> str:
    return f' COMMENT {sql_string_literal(str(value))}' if value else ''


def _field_sql(item: StructField, *, nested: bool, keep_not_null: bool) -> str:
    separator = ': ' if nested else ' '
    not_null = ' NOT NULL' if keep_not_null and not item.nullable else ''
    comment = _comment_sql((item.metadata or {}).get('comment'))
    return f'{quote_identifier(item.name)}{separator}{_type_sql(item.dataType, keep_not_null)}{not_null}{comment}'


def _type_sql(data_type: DataType, keep_not_null: bool) -> str:
    """Return *data_type* as Spark SQL DDL, quoting nested field names (``simpleString`` does not)."""
    from pyspark.sql import types as T

    if isinstance(data_type, T.StructType):
        inner = ', '.join(_field_sql(f, nested=True, keep_not_null=keep_not_null) for f in data_type.fields)
        return f'STRUCT<{inner}>'
    if isinstance(data_type, T.ArrayType):
        return f'ARRAY<{_type_sql(data_type.elementType, keep_not_null)}>'
    if isinstance(data_type, T.MapType):
        return f'MAP<{_type_sql(data_type.keyType, keep_not_null)}, {_type_sql(data_type.valueType, keep_not_null)}>'
    return data_type.simpleString()


def _columns_sql(schema: StructType | str, *, keep_not_null: bool = True) -> str:
    if isinstance(schema, str):
        if not schema.strip():
            raise ValueError('schema must not be empty')
        return schema.strip()
    if not schema.fields:
        raise ValueError('schema has no columns')
    return ', '.join(_field_sql(f, nested=False, keep_not_null=keep_not_null) for f in schema.fields)


def _properties_sql(properties: Mapping[str, str]) -> str:
    return ', '.join(f'{sql_string_literal(k)} = {sql_string_literal(v)}' for k, v in properties.items())


def _check_cluster_columns(schema: StructType | str, columns: Sequence[str]) -> None:
    if isinstance(schema, str) or not columns:
        return
    available = {f.name.casefold() for f in schema.fields}
    missing = [c for c in columns if c.casefold() not in available]
    if missing:
        raise ValueError(f'cluster_by columns {missing} are not in the schema {[f.name for f in schema.fields]}')


def _create_statement(ident: str, columns: str, policy: TablePolicy, comment: str | None) -> str:
    statement = f'CREATE TABLE IF NOT EXISTS {ident} ({columns}) USING DELTA'
    if policy.cluster_by:
        statement += f' CLUSTER BY ({", ".join(quote_identifier(c) for c in policy.cluster_by)})'
    statement += _comment_sql(comment)
    properties = policy.properties()
    if properties:
        statement += f' TBLPROPERTIES ({_properties_sql(properties)})'
    return statement


def _table_exists(spark: SparkSession, ident: str) -> bool | None:
    try:
        return bool(spark.catalog.tableExists(ident))
    except Exception as exc:  # the catalog may not resolve every name form; CREATE ... IF NOT EXISTS still decides
        logger.debug('tableExists(%s) failed: %s', ident, exc)
        return None


# ── Public API ────────────────────────────────────────────────────────────


def ensure_schema(spark: SparkSession, name: str) -> Result[str]:
    """Create a schema if it does not exist (``CREATE SCHEMA IF NOT EXISTS``).

    Parameters
    ----------
    spark : SparkSession
        Active session.
    name : str
        ``schema``, ``lakehouse.schema`` or ``workspace.lakehouse.schema`` (backtick-aware). The lakehouse must be
        schema-enabled.

    Returns
    -------
    Result[str]
        The quoted schema name; failed for an invalid name or a Spark error.

    Examples
    --------
    >>> ensure_schema(spark, 'silver').unwrap()  # doctest: +SKIP
    '`silver`'
    """
    try:
        if not isinstance(name, str):
            raise TypeError(f'schema name must be a string, got {type(name).__name__}')
        parts = split_identifier(name)
        if len(parts) > 3:
            raise ValueError(f'Schema name {name!r} has more than three parts (workspace.lakehouse.schema)')
        ident = quote_identifier(*parts)
    except (TypeError, ValueError) as exc:
        return Result.from_exception(exc)
    statement = f'CREATE SCHEMA IF NOT EXISTS {ident}'
    logger.info('ensure_schema: %s', statement)
    try:
        spark.sql(statement)
    except Exception as exc:
        return Result.from_exception(exc, error_message=f'could not create schema {ident}: {exc}')
    return Result.ok(ident, metadata={'statement': statement})


def ensure_table(
    spark: SparkSession,
    name: str | TableName,
    schema: StructType | str,
    *,
    policy: TablePolicy | None = None,
    comment: str | None = None,
) -> Result[str]:
    """Create a Delta table with clustering and table properties if it does not exist.

    Runs one ``CREATE TABLE IF NOT EXISTS ... USING DELTA [CLUSTER BY ...] [COMMENT ...] [TBLPROPERTIES ...]``. An
    existing table is left as it is, even when its columns or properties differ; use :func:`apply_policy` to change
    its properties and clustering.

    Parameters
    ----------
    spark : SparkSession
        Active session.
    name : str | TableName
        Table name (one to four parts, backtick-aware). The schema must exist (:func:`ensure_schema`).
    schema : StructType | str
        Columns. A ``StructType`` keeps its ``NOT NULL`` fields and column comments; a string is used as the column
        list as written (``'id INT NOT NULL, name STRING'``).
    policy : TablePolicy | None
        Clustering and properties (default: none, so Delta's defaults apply).
    comment : str | None
        Table comment.

    Returns
    -------
    Result[str]
        The quoted table name. ``metadata['created']`` is ``True`` when the table was created, ``False`` when it
        existed, and ``None`` when the catalog could not tell; ``metadata['statement']`` holds the SQL.

    Examples
    --------
    >>> from pyspark.sql import types as T
    >>> schema = T.StructType([T.StructField('id', T.IntegerType(), False), T.StructField('name', T.StringType())])
    >>> ensure_table(spark, 'silver.customers', schema, policy=TablePolicy.silver(cluster_by=['id'])).unwrap()  # doctest: +SKIP
    '`silver`.`customers`'
    """
    try:
        ident = _table_name(name).sql
    except (TypeError, ValueError) as exc:
        return Result.from_exception(exc)
    return _create(spark, ident, schema, policy, comment, keep_not_null=True)


def _create(
    spark: SparkSession,
    ident: str,
    schema: StructType | str,
    policy: TablePolicy | None,
    comment: str | None,
    *,
    keep_not_null: bool,
    metadata: dict[str, Any] | None = None,
) -> Result[str]:
    """Run ``CREATE TABLE IF NOT EXISTS`` for :func:`ensure_table` and :func:`ensure_table_for`."""
    try:
        effective = policy if policy is not None else TablePolicy()
        if not isinstance(effective, TablePolicy):
            raise TypeError(f'policy must be a TablePolicy, got {type(effective).__name__}')
        _check_cluster_columns(schema, effective.cluster_by)
        statement = _create_statement(ident, _columns_sql(schema, keep_not_null=keep_not_null), effective, comment)
    except (TypeError, ValueError) as exc:
        return Result.from_exception(exc)
    existed = _table_exists(spark, ident)
    logger.info('ensure_table: %s', statement)
    try:
        spark.sql(statement)
    except Exception as exc:
        return Result.from_exception(exc, error_message=f'could not create {ident}: {exc}', metadata=metadata)
    if existed:
        logger.info('ensure_table: %s already exists and was left unchanged', ident)
    created = None if existed is None else not existed
    return Result.ok(ident, metadata={**(metadata or {}), 'created': created, 'statement': statement})


def _audit_fields(columns: Sequence[str], *, scd2: bool, cfg: MetadataConfig) -> list[StructField]:
    from pyspark.sql import types as T

    wanted: list[tuple[str, DataType]] = [(cfg.row_checksum, T.StringType())]
    if scd2:
        wanted += [
            (cfg.row_is_current, T.StringType()),
            (cfg.row_effective_start_ts, T.TimestampType()),
            (cfg.row_effective_end_ts, T.TimestampType()),
            (cfg.row_change_type, T.StringType()),
        ]
    present = {c.casefold() for c in columns}
    for column, _ in wanted:
        # The merge helpers match audit columns by exact name, so a differently cased one would be left NULL.
        clash = [c for c in columns if c.casefold() == column.casefold() and c != column]
        if clash:
            raise ValueError(f'column {clash[0]!r} differs from the audit column {column!r} only in case; rename it')
    added: list[StructField] = []
    for column, data_type in wanted:
        if column.casefold() not in present:
            present.add(column.casefold())
            added.append(T.StructField(column, data_type, True))
    return added


def ensure_table_for(
    df: DataFrame,
    name: str | TableName,
    *,
    policy: TablePolicy | None = None,
    audit: bool = True,
    scd2: bool = False,
    comment: str | None = None,
    config: MetadataConfig | None = None,
) -> Result[str]:
    """Create the target table of a first load from the DataFrame you are about to write.

    The columns come from ``df.schema``, all nullable (a DataFrame often marks literal columns ``NOT NULL``, which
    would reject later loads). The audit columns the merge patterns fill are added when *df* lacks them, so the table
    accepts :func:`~fabric_utils.patterns.merge.scd1_upsert` or :func:`~fabric_utils.patterns.merge.scd2_merge`
    without hand-written DDL. Before anything is created, :func:`~fabric_utils.utils.schema_validate.validate_schema`
    checks the columns; an error (an unsafe column name, a void column, ...) fails the call.

    Add only what the writes fill: Delta's ``UPDATE *`` and ``INSERT *`` fail when the table has a column the source
    lacks, so a column that no merge writes would break :func:`~fabric_utils.patterns.merge.merge_into`.

    Parameters
    ----------
    df : DataFrame
        The rows of the first load (only the schema is read; nothing is written).
    name : str | TableName
        Table to create (one to four parts, backtick-aware); left alone when it exists.
    policy : TablePolicy | None
        Clustering and properties, for example :meth:`TablePolicy.silver`.
    audit : bool
        Add ``config.row_checksum`` (``STRING``), which ``merge_into(when_matched='update_changed')`` and
        ``scd1_upsert`` compare and compute on the source.
    scd2 : bool
        Also add ``row_is_current``, ``row_effective_start_ts``, ``row_effective_end_ts`` and ``row_change_type``,
        the columns :func:`~fabric_utils.patterns.merge.scd2_merge` maintains. Implies the checksum.
    comment : str | None
        Table comment.
    config : MetadataConfig | None
        Naming conventions for the audit columns (default: the active config).

    Returns
    -------
    Result[str]
        As :func:`ensure_table`; ``metadata['validation']`` holds the
        :class:`~fabric_utils.utils.schema_validate.ValidationReport`. Failed, with nothing created, when validation
        found errors or when a column of *df* differs from an audit column only in case; warnings are only logged.

    Examples
    --------
    >>> res = ensure_table_for(df, 'silver.dim_customer', policy=TablePolicy.silver(), scd2=True)  # doctest: +SKIP
    >>> res.metadata['created']  # doctest: +SKIP
    True
    """
    from pyspark.sql import types as T

    from fabric_utils.utils.schema_validate import Severity, validate_schema

    cfg = config if config is not None else active_config()
    try:
        ident = _table_name(name).sql
    except (TypeError, ValueError) as exc:
        return Result.from_exception(exc)
    fields = list(df.schema.fields)
    if audit or scd2:
        try:
            fields += _audit_fields([f.name for f in fields], scd2=scd2, cfg=cfg)
        except ValueError as exc:
            return Result.failed(f'{ident} was not created: {exc}')
    schema = T.StructType(fields)
    report = validate_schema(schema, ident)
    if report.error_count:
        errors = '; '.join(f'{i.column}: {i.message}' for i in report.issues if i.severity is Severity.ERROR)
        return Result.failed(
            f'{ident} was not created: the schema has {report.error_count} error(s): {errors}',
            metadata={'validation': report},
        )
    for issue in report.issues:
        if issue.severity is Severity.WARNING:
            logger.warning('ensure_table_for %s: %s (%s): %s', ident, issue.column, issue.rule, issue.message)
    return _create(
        df.sparkSession, ident, schema, policy, comment, keep_not_null=False, metadata={'validation': report}
    )


def _detail(spark: SparkSession, ident: str) -> dict[str, Any]:
    rows = spark.sql(f'DESCRIBE DETAIL {ident}').collect()
    if not rows:
        raise RuntimeError(f'DESCRIBE DETAIL {ident} returned no row')
    row = rows[0]
    return dict(row.asDict(recursive=True) if hasattr(row, 'asDict') else row)


def _optional_int(value: Any) -> int | None:
    try:
        return int(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def describe_table_features(spark: SparkSession, name: str | TableName) -> Result[TableFeatures]:
    """Read the protocol versions, table features, properties and clustering of a Delta table.

    Parameters
    ----------
    spark : SparkSession
        Active session.
    name : str | TableName
        Table name (one to four parts, backtick-aware).

    Returns
    -------
    Result[TableFeatures]
        Failed for an invalid name or when ``DESCRIBE DETAIL`` fails.

    Examples
    --------
    >>> describe_table_features(spark, 'silver.customers').unwrap().features  # doctest: +SKIP
    ('appendOnly', 'changeDataFeed', 'clustering', 'deletionVectors', 'domainMetadata', 'invariants')
    """
    try:
        ident = _table_name(name).sql
    except (TypeError, ValueError) as exc:
        return Result.from_exception(exc)

    def _run() -> TableFeatures:
        detail = _detail(spark, ident)
        return TableFeatures(
            name=ident,
            min_reader_version=_optional_int(detail.get('minReaderVersion')),
            min_writer_version=_optional_int(detail.get('minWriterVersion')),
            features=tuple(str(f) for f in (detail.get('tableFeatures') or ())),
            properties=MappingProxyType({str(k): str(v) for k, v in (detail.get('properties') or {}).items()}),
            clustering_columns=tuple(str(c) for c in (detail.get('clusteringColumns') or ())),
        )

    return Result.wrap(_run)


def assert_fabric_compatible(spark: SparkSession, name: str | TableName) -> Result[TableFeatures]:
    """Fail when the SQL analytics endpoint or Direct Lake cannot read a table.

    Checks the table features and properties against :data:`FABRIC_UNSUPPORTED_FEATURES` and
    :data:`FABRIC_UNSUPPORTED_PROPERTIES` (``TIMESTAMP_NTZ``, ``VARIANT``, collations, coordinated commits and column
    mapping by id), taken from :data:`FABRIC_COMPATIBILITY_SOURCE` on :data:`FABRIC_COMPATIBILITY_CHECKED`. Liquid
    clustering, deletion vectors, type widening and column mapping by name are readable and pass.

    Parameters
    ----------
    spark : SparkSession
        Active session.
    name : str | TableName
        Table name (one to four parts, backtick-aware).

    Returns
    -------
    Result[TableFeatures]
        Successful when both readers can read the table. Failed with one reason per problem otherwise; ``data`` still
        holds the :class:`TableFeatures` and ``metadata['issues']`` the reasons.

    Examples
    --------
    >>> res = assert_fabric_compatible(spark, 'gold.sales')  # doctest: +SKIP
    >>> res.success  # doctest: +SKIP
    True
    """
    described = describe_table_features(spark, name)
    if not described.success or described.data is None:
        return described
    issues = described.data.fabric_issues()
    if not issues:
        return described
    return Result.failed(
        f'{described.data.name} cannot be read by the SQL analytics endpoint or Direct Lake: ' + '; '.join(issues),
        data=described.data,
        metadata={'issues': issues, 'source': FABRIC_COMPATIBILITY_SOURCE, 'checked': FABRIC_COMPATIBILITY_CHECKED},
    )


def _same_columns(current: Sequence[str], wanted: Sequence[str]) -> bool:
    def _norm(column: str) -> str:
        try:
            return '.'.join(split_identifier(column)).casefold()
        except ValueError:
            return column.casefold()

    return [_norm(c) for c in current] == [c.casefold() for c in wanted]


def apply_policy(spark: SparkSession, name: str | TableName, policy: TablePolicy) -> Result[list[str]]:
    """Bring an existing table in line with *policy*: change only the properties and clustering that differ.

    Runs at most one ``ALTER TABLE ... SET TBLPROPERTIES`` and one ``ALTER TABLE ... CLUSTER BY``. Properties the
    policy leaves at ``None`` and an empty ``cluster_by`` are not touched. A new clustering applies to new writes; run
    :func:`~fabric_utils.lakehouse.maintenance.optimize_table` with ``full=True`` to recluster existing data.

    Parameters
    ----------
    spark : SparkSession
        Active session.
    name : str | TableName
        Existing Delta table (one to four parts, backtick-aware).
    policy : TablePolicy
        Wanted properties and clustering.

    Returns
    -------
    Result[list[str]]
        The statements that ran (empty when the table already matches). Failed for an invalid name or policy, or
        when a statement fails; ``data`` then lists the statements that ran before it.

    Examples
    --------
    >>> apply_policy(spark, 'gold.sales', TablePolicy.gold(cluster_by=['sale_date'])).unwrap()  # doctest: +SKIP
    ["ALTER TABLE `gold`.`sales` SET TBLPROPERTIES ('delta.parquet.vorder.enabled' = 'true')"]
    """
    try:
        ident = _table_name(name).sql
        if not isinstance(policy, TablePolicy):
            raise TypeError(f'policy must be a TablePolicy, got {type(policy).__name__}')
    except (TypeError, ValueError) as exc:
        return Result.from_exception(exc)
    try:
        detail = _detail(spark, ident)
    except Exception as exc:
        return Result.from_exception(exc, error_message=f'could not read {ident}: {exc}')
    current = {str(k): str(v) for k, v in (detail.get('properties') or {}).items()}
    changed = {k: v for k, v in policy.properties().items() if current.get(k, '').casefold() != v.casefold()}
    statements: list[str] = []
    if changed:
        statements.append(f'ALTER TABLE {ident} SET TBLPROPERTIES ({_properties_sql(changed)})')
    clustering = [str(c) for c in (detail.get('clusteringColumns') or ())]
    if policy.cluster_by and not _same_columns(clustering, policy.cluster_by):
        statements.append(
            f'ALTER TABLE {ident} CLUSTER BY ({", ".join(quote_identifier(c) for c in policy.cluster_by)})'
        )
    done: list[str] = []
    for statement in statements:
        logger.info('apply_policy: %s', statement)
        try:
            spark.sql(statement)
        except Exception as exc:
            return Result.failed(f'apply_policy failed on {ident}: {exc}', data=done, exception=exc)
        done.append(statement)
    return Result.ok(done)

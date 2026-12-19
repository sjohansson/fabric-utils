"""DataFrame transformation functions for ETL patterns.

All functions accept a ``MetadataConfig`` to drive column naming. Hashing is
delegated to :mod:`fabric_utils.patterns.hashing` so checksums and keys agree
with every other helper in the library.
"""

from __future__ import annotations

import logging
import math
import re
from datetime import date, datetime
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import TYPE_CHECKING

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from ..lakehouse.catalog import quote_identifier
from ..metadata_conventions import active_config
from . import hashing

logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    from collections.abc import Callable

    from pyspark.sql import DataFrame
    from pyspark.sql.column import Column
    from pyspark.sql.types import DataType

    from ..metadata_conventions import MetadataConfig

__all__ = [
    'add_operational_metadata',
    'calculate_row_checksum',
    'deduplicate',
    'enrich',
    'enrich_raw',
    'filter_watermark',
    'flatten_json',
    'top_one_with_ties',
]


def _temporary_column_name(columns: list[str], base: str) -> str:
    """Return *base*, prefixed as needed to avoid colliding with an input column."""
    existing_columns = {column.lower() for column in columns}
    candidate = base
    while candidate.lower() in existing_columns:
        candidate = f'_{candidate}'
    return candidate


def calculate_row_checksum(
    df: DataFrame,
    *,
    config: MetadataConfig | None = None,
    exclude: list[str] | None = None,
    column_name: str | None = None,
    allow_empty: bool = False,
) -> DataFrame:
    """Add the canonical row checksum column, to detect changed rows when merging.

    Delegates to :func:`fabric_utils.patterns.hashing.with_row_hash`: every
    column except ``config.non_hash_columns()`` and *exclude* is canonicalised
    and digested. A frame with no hashable columns raises unless *allow_empty* is true.

    Parameters
    ----------
    df : DataFrame
        Input DataFrame.
    config : MetadataConfig
        Naming and hashing conventions.
    exclude : list[str] | None
        Additional column names to exclude from the hash.
    column_name : str | None
        Override checksum column name (defaults to ``config.row_checksum``).
    allow_empty : bool
        If true, add a NULL checksum when no hashable columns remain.

    Returns
    -------
    DataFrame
        DataFrame with the checksum column added.

    Examples
    --------
    >>> df = spark.createDataFrame([(1, 'a')], ['id', 'name'])  # doctest: +SKIP
    >>> calculate_row_checksum(df, exclude=['id']).columns  # doctest: +SKIP
    ['id', 'name', '__row_checksum']
    """
    cfg = config if config is not None else active_config()
    checksum_col = column_name or cfg.row_checksum
    if not hashing.hashable_columns(df.columns, cfg, exclude=exclude or ()):
        if not allow_empty:
            excluded = sorted(set(cfg.non_hash_columns()) | set(exclude or ()))
            raise ValueError(f'No hashable columns left after excluding: {excluded}')
        return df.withColumn(checksum_col, F.lit(None).cast('string'))
    return hashing.with_row_hash(df, config=cfg, exclude=exclude or (), output_column=checksum_col)


def add_operational_metadata(
    df: DataFrame,
    *,
    operation_id: str,
    effective_expr: str | Column | None = None,
    key_columns: list[str] | None = None,
    config: MetadataConfig | None = None,
) -> DataFrame:
    """Stamp rows with the standard audit columns, so every table records when and by which run a row changed.

    Adds inserted/updated timestamps and run ids, the current flag
    (``config.current_flag_true``), the effective window when
    *effective_expr* is given, and — with *key_columns* — the readable key
    column (not collision-safe), hashed business key and a deterministic surrogate key.

    Parameters
    ----------
    df : DataFrame
        Input DataFrame.
    operation_id : str
        Batch/activity ID for audit trail.
    effective_expr : str | Column | None
        Expression for the effective timestamp (column name or Column).
    key_columns : list[str] | None
        Business key columns for hash generation.
    config : MetadataConfig
        Naming conventions.

    Returns
    -------
    DataFrame
        DataFrame with audit columns added.

    Examples
    --------
    >>> df = spark.createDataFrame([(1, 'a')], ['id', 'name'])  # doctest: +SKIP
    >>> out = add_operational_metadata(df, operation_id='run-42', key_columns=['id'])  # doctest: +SKIP
    >>> out.first()['__inserted_run_id'], out.first()['__is_current']  # doctest: +SKIP
    ('run-42', 'Y')
    """
    cfg = config if config is not None else active_config()
    now = F.current_timestamp()
    # One withColumns call per group of independent columns: same output as chained withColumn calls, fewer
    # projections in the plan. Groups stay separate where a column reads one added before it.
    result = df.withColumns(
        {
            cfg.row_inserted_ts: now,
            cfg.row_updated_ts: F.lit(None).cast('timestamp'),
            cfg.row_inserted_run_id: F.lit(operation_id),
            cfg.row_updated_run_id: F.lit(None).cast('string'),
            cfg.row_is_current: F.lit(cfg.current_flag_true),
        }
    )

    if effective_expr is not None:
        effective = F.col(quote_identifier(effective_expr)) if isinstance(effective_expr, str) else effective_expr
        result = result.withColumns(
            {
                cfg.row_effective_start_ts: effective.cast('timestamp'),
                cfg.row_effective_end_ts: F.lit(cfg.end_of_time).cast('timestamp'),
            }
        )

    tail: dict[str, Column] = {}
    if key_columns:
        key_parts = [
            F.coalesce(F.col(quote_identifier(c)).cast('string'), F.lit(cfg.null_replacement)) for c in key_columns
        ]
        result = result.withColumn(cfg.row_key_column, F.concat_ws(cfg.string_concatenator, *key_parts))
        result = hashing.with_business_key(result, key_columns, config=cfg)
        effective_from = (
            F.col(cfg.row_effective_start_ts)
            if cfg.row_effective_start_ts in result.columns
            else F.lit(cfg.start_of_time).cast('timestamp')
        )
        tail[cfg.row_surrogate_key] = hashing.surrogate_key_expr(F.col(cfg.row_business_key), effective_from, cfg)
    tail[cfg.row_last_seen] = now
    return result.withColumns(tail)


def enrich(
    df: DataFrame,
    *,
    operation_id: str,
    effective_expr: str | Column | None = None,
    key_columns: list[str] | None = None,
    config: MetadataConfig | None = None,
    exclude_from_checksum: list[str] | None = None,
    allow_empty: bool = False,
) -> DataFrame:
    """Prepare a DataFrame for loading by adding audit metadata and the row checksum in one call.

    Combines :func:`add_operational_metadata` and :func:`calculate_row_checksum`.

    Parameters
    ----------
    df : DataFrame
        Input DataFrame.
    operation_id : str
        Batch/activity ID.
    effective_expr : str | Column | None
        Effective timestamp expression.
    key_columns : list[str] | None
        Business key columns.
    config : MetadataConfig
        Naming conventions.
    exclude_from_checksum : list[str] | None
        Extra columns left out of the checksum (e.g. soft-delete ignore columns).
    allow_empty : bool
        Allow a checksum over no columns. By default a frame with nothing left to hash raises ``ValueError``.

    Returns
    -------
    DataFrame
        Enriched DataFrame.

    Examples
    --------
    >>> df = spark.createDataFrame([(1, 'a')], ['id', 'name'])  # doctest: +SKIP
    >>> out = enrich(df, operation_id='run-42', key_columns=['id'])  # doctest: +SKIP
    >>> '__row_checksum' in out.columns and '__business_key' in out.columns  # doctest: +SKIP
    True
    """
    cfg = config if config is not None else active_config()
    result = add_operational_metadata(
        df,
        operation_id=operation_id,
        effective_expr=effective_expr,
        key_columns=key_columns,
        config=cfg,
    )
    return calculate_row_checksum(result, config=cfg, exclude=exclude_from_checksum, allow_empty=allow_empty)


def enrich_raw(
    df: DataFrame,
    *,
    operation_id: str,
    effective_expr: str | Column | None = None,
    key_columns: list[str] | None = None,
    config: MetadataConfig | None = None,
) -> DataFrame:
    """Keep lineage for files you ingest: add the source file path and metadata, then the audit columns.

    Uses the hidden ``_metadata`` column of file sources (``_metadata.file_path``
    and the full struct as JSON); frames not read from files get NULLs.

    Parameters
    ----------
    df : DataFrame
        Input DataFrame (typically from ``spark.read`` on raw files).
    operation_id : str
        Batch/activity ID.
    effective_expr : str | Column | None
        Effective timestamp expression.
    key_columns : list[str] | None
        Business key columns.
    config : MetadataConfig
        Naming conventions.

    Returns
    -------
    DataFrame
        Enriched DataFrame with source file metadata.

    Examples
    --------
    >>> raw = spark.read.json('Files/raw/orders/')  # doctest: +SKIP
    >>> out = enrich_raw(raw, operation_id='run-42', key_columns=['order_id'])  # doctest: +SKIP
    >>> out.select('__source_file_name').first()[0]  # doctest: +SKIP
    'abfss://.../Files/raw/orders/part-0000.json'
    """
    cfg = config if config is not None else active_config()
    from pyspark.errors import AnalysisException

    try:
        result = df.select(
            '*',
            F.col('_metadata.file_path').alias(cfg.row_source_file_name),
            F.to_json(F.col('_metadata')).alias(cfg.row_source_file_metadata),
        )
        result.schema  # noqa: B018 - force analysis so a missing _metadata column fails here
    except AnalysisException as exc:
        condition = exc.getCondition() or ''
        if not condition.startswith(('UNRESOLVED_COLUMN', 'FIELD_NOT_FOUND')):
            raise
        logger.info('Source file metadata is unavailable; adding NULL lineage columns (%s)', condition)
        result = df.withColumn(cfg.row_source_file_name, F.lit(None).cast('string')).withColumn(
            cfg.row_source_file_metadata, F.lit(None).cast('string')
        )

    return enrich(
        result,
        operation_id=operation_id,
        effective_expr=effective_expr,
        key_columns=key_columns,
        config=cfg,
    )


def top_one_with_ties(
    df: DataFrame,
    *,
    config: MetadataConfig | None = None,
    order_by: list[str] | None = None,
) -> DataFrame:
    """Reduce a frame to the latest record(s) per business key, keeping ties instead of choosing one.

    Uses ``rank()`` partitioned by ``config.row_business_key`` and ordered
    descending by *order_by* (default ``config.row_last_seen``), so rows that
    share the top ordering value are all kept. Use :func:`deduplicate` for
    exactly one row per key.

    Parameters
    ----------
    df : DataFrame
        Input DataFrame (must have the business key column).
    config : MetadataConfig
        Naming conventions.
    order_by : list[str] | None
        Ordering columns (descending).

    Returns
    -------
    DataFrame
        Filtered DataFrame.

    Examples
    --------
    >>> df = spark.createDataFrame([(1, 'a', 1), (1, 'b', 2), (2, 'c', 1)], ['id', 'name', 'v'])  # doctest: +SKIP
    >>> df = with_business_key(df, ['id'])  # doctest: +SKIP
    >>> sorted(r['name'] for r in top_one_with_ties(df, order_by=['v']).collect())  # doctest: +SKIP
    ['b', 'c']
    """
    cfg = config if config is not None else active_config()
    bk = cfg.row_business_key
    if bk not in df.columns:
        raise ValueError(f'top_one_with_ties needs the business key column {bk}; call with_business_key() first')
    order = order_by or [cfg.row_last_seen]
    absent = [c for c in order if c not in df.columns]
    if absent:
        raise ValueError(f'top_one_with_ties ordering columns not in frame: {absent}; pass order_by')
    rank_column = _temporary_column_name(df.columns, '_rank')
    window = Window.partitionBy(F.col(quote_identifier(bk))).orderBy(
        *[F.col(quote_identifier(c)).desc_nulls_last() for c in order]
    )
    return (
        df.withColumn(rank_column, F.rank().over(window))
        .filter(F.col(quote_identifier(rank_column)) == 1)
        .drop(rank_column)
    )


def deduplicate(
    df: DataFrame,
    key_columns: list[str],
    order_by: list[str] | None = None,
    descending: bool = True,
    *,
    config: MetadataConfig | None = None,
) -> DataFrame:
    """Remove duplicate rows by keeping exactly one row per key, chosen by a deterministic ordering.

    *order_by* defaults to the composite of every present column among
    ``config.int_sequence_number``, ``row_effective_start_ts``, ``row_inserted_ts``
    and ``row_last_seen``, in that order. Ties are broken arbitrarily by
    ``row_number()``. When none is available a ``ValueError`` is raised rather
    than ordering by the key columns, which would pick an arbitrary row.

    Parameters
    ----------
    df : DataFrame
        Input DataFrame.
    key_columns : list[str]
        Columns to partition by.
    order_by : list[str] | None
        Columns to order by within each partition.
    descending : bool
        If True (default) the highest ordering value is kept (latest).
    config : MetadataConfig
        Naming conventions used to derive the default ordering.

    Returns
    -------
    DataFrame
        Deduplicated DataFrame.

    Examples
    --------
    >>> df = spark.createDataFrame([(1, 'old', 1), (1, 'new', 2)], ['id', 'name', 'seq'])  # doctest: +SKIP
    >>> deduplicate(df, ['id'], order_by=['seq']).collect()  # doctest: +SKIP
    [Row(id=1, name='new', seq=2)]
    """
    cfg = config if config is not None else active_config()
    if not key_columns:
        raise ValueError('deduplicate requires at least one key column')
    case_sensitive_setting = df.sparkSession.conf.get('spark.sql.caseSensitive', 'false')
    case_sensitive = (case_sensitive_setting or 'false').lower() == 'true'
    available_keys = set(df.columns) if case_sensitive else {column.lower() for column in df.columns}
    missing_keys = [
        column for column in key_columns if (column if case_sensitive else column.lower()) not in available_keys
    ]
    if missing_keys:
        raise ValueError(f'key_columns not in DataFrame: {missing_keys}; available columns: {sorted(df.columns)}')
    sort_cols = order_by or [
        c
        for c in (
            cfg.int_sequence_number,
            cfg.row_effective_start_ts,
            cfg.row_inserted_ts,
            cfg.row_last_seen,
        )
        if (c if case_sensitive else c.lower()) in available_keys
    ]
    if not sort_cols:
        looked_for = [
            cfg.int_sequence_number,
            cfg.row_effective_start_ts,
            cfg.row_inserted_ts,
            cfg.row_last_seen,
        ]
        raise ValueError(
            f'deduplicate needs an ordering column; none of {looked_for} is in the frame. '
            'Pass order_by=[...] or add one of these columns.'
        )
    missing = [c for c in sort_cols if (c if case_sensitive else c.lower()) not in available_keys]
    if missing:
        raise ValueError(f'order_by columns not in DataFrame: {missing}')
    order_exprs = [
        F.col(quote_identifier(column)).desc_nulls_last()
        if descending
        else F.col(quote_identifier(column)).asc_nulls_last()
        for column in sort_cols
    ]
    rank_column = _temporary_column_name(df.columns, '_dedup_rank')
    window = Window.partitionBy(*[F.col(quote_identifier(column)) for column in key_columns]).orderBy(*order_exprs)
    return (
        df.withColumn(rank_column, F.row_number().over(window))
        .filter(F.col(quote_identifier(rank_column)) == 1)
        .drop(rank_column)
    )


def filter_watermark(
    df: DataFrame,
    start: str | None = None,
    end: str | None = None,
    *,
    column: str | None = None,
    config: MetadataConfig | None = None,
    missing_ok: bool = False,
    window: tuple[str | None, str | None] | None = None,
) -> DataFrame:
    """Read only the rows of one incremental load window ``[start, end)`` on a watermark column.

    Bounds are cast to the column's data type so timestamp columns compare as
    timestamps, not strings. Invalid bounds raise instead of silently filtering
    out every row. Bounds without an offset are interpreted in the session
    timezone (UTC after ``init()``).

    Parameters
    ----------
    df : DataFrame
        Input DataFrame.
    start : str | None
        Inclusive start. If None, no lower bound.
    end : str | None
        Exclusive end. If None, no upper bound.
    column : str | None
        Column to filter on. Defaults to ``config.row_watermark``.
    config : MetadataConfig
        Naming conventions.
    missing_ok : bool
        Return the input unchanged when the watermark column is missing.
    window : tuple[str | None, str | None] | None
        ``(start, end)`` as returned by :meth:`~fabric_utils.patterns.watermark.WatermarkStore.window`; use it in
        place of *start* and *end*, not together with them.

    Returns
    -------
    DataFrame
        Filtered DataFrame.

    Raises
    ------
    ValueError
        When the column is missing (unless *missing_ok*), a bound does not cast to the column type, or *window* is
        combined with *start* or *end*.

    Examples
    --------
    >>> df = spark.createDataFrame([(1, '2025-01-01'), (2, '2025-02-01')], ['id', 'ts'])  # doctest: +SKIP
    >>> df = df.withColumn('ts', F.col('ts').cast('timestamp'))  # doctest: +SKIP
    >>> filter_watermark(df, '2025-01-01', '2025-02-01', column='ts').select('id').collect()  # doctest: +SKIP
    [Row(id=1)]
    >>> filter_watermark(df, window=('2025-01-01', None), column='ts').count()  # doctest: +SKIP
    2
    """
    if window is not None:
        if start is not None or end is not None:
            raise ValueError('pass either window= or start/end to filter_watermark, not both')
        if not isinstance(window, tuple) or len(window) != 2:
            raise ValueError(f'window must be a (start, end) tuple, got {window!r}')
        start, end = window
    cfg = config if config is not None else active_config()
    wm_col = column or cfg.row_watermark
    if wm_col not in df.columns:
        if missing_ok:
            return df
        raise ValueError(f'Watermark column {wm_col!r} not in DataFrame; available columns: {sorted(df.columns)}')
    data_type = df.schema[wm_col].dataType
    result = df
    if start:
        _require_castable_bound(df, 'start', start, data_type)
        result = result.filter(F.col(quote_identifier(wm_col)) >= F.lit(start).cast(data_type))
    if end:
        _require_castable_bound(df, 'end', end, data_type)
        result = result.filter(F.col(quote_identifier(wm_col)) < F.lit(end).cast(data_type))
    return result


_INTEGRAL_RANGES = {'tinyint': 8, 'smallint': 16, 'int': 32, 'bigint': 64}
_INTEGER_RE = re.compile(r'[+-]?\d+', re.ASCII)
_FRACTIONAL_RE = re.compile(r'[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?', re.ASCII)
_DATE_RE = re.compile(r'\d{4}-\d{2}-\d{2}')
_TIMESTAMP_RE = re.compile(r'\d{4}-\d{2}-\d{2}(?:[ T]\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?)?(?P<zone>Z|[+-]\d{2}:\d{2})?')


def _bound_castable_in_python(value: str, data_type: DataType) -> bool:
    """Return True when *value* certainly casts to *data_type* in Spark; False means "ask Spark".

    Only plain forms that Spark always accepts are recognised (integers in range, decimal and float literals, ISO
    dates and ISO timestamps with an optional ``Z`` or ``+hh:mm`` offset). Anything else goes to the Spark check, so
    this never rejects a bound that Spark accepts.
    """
    name = data_type.simpleString()
    if name in _INTEGRAL_RANGES:
        if _INTEGER_RE.fullmatch(value) is None:
            return False
        bits = _INTEGRAL_RANGES[name]
        return -(2 ** (bits - 1)) <= int(value) < 2 ** (bits - 1)
    if name in {'float', 'double'}:
        return _FRACTIONAL_RE.fullmatch(value) is not None and math.isfinite(float(value))
    if name.startswith('decimal('):
        if _FRACTIONAL_RE.fullmatch(value) is None:
            return False
        precision, scale = getattr(data_type, 'precision', None), getattr(data_type, 'scale', None)
        if not isinstance(precision, int) or not isinstance(scale, int):
            return False
        try:
            rounded = Decimal(value).quantize(Decimal(1).scaleb(-scale), rounding=ROUND_HALF_UP)
        except InvalidOperation:
            return False
        return abs(rounded) < Decimal(10) ** (precision - scale)
    if name == 'date':
        return _DATE_RE.fullmatch(value) is not None and _parses(date.fromisoformat, value)
    if name in {'timestamp', 'timestamp_ntz'}:
        match = _TIMESTAMP_RE.fullmatch(value)
        if match is None or (name == 'timestamp_ntz' and match.group('zone')):
            return False
        zone = match.group('zone')
        if zone and zone != 'Z':
            hours, minutes = int(zone[1:3]), int(zone[4:6])
            if hours > 18 or minutes > 59 or (hours == 18 and minutes != 0):
                return False
        return _parses(datetime.fromisoformat, value)
    return False


def _parses(parse: Callable[[str], object], value: str) -> bool:
    try:
        parse(value)
    except ValueError:
        return False
    return True


def _require_castable_bound(df: DataFrame, label: str, value: str, data_type: DataType) -> None:
    """Raise ``ValueError`` when the watermark bound cannot be cast to the column type.

    Plain ISO and numeric bounds are checked in Python; only other forms cost a Spark job.
    """
    if _bound_castable_in_python(value, data_type):
        return
    row = df.sparkSession.range(1).select(F.lit(value).try_cast(data_type)).first()
    if row is None or row[0] is None:
        raise ValueError(f'{label} bound {value!r} cannot be cast to {data_type.simpleString()}')


def flatten_json(df: DataFrame, ignore_elements: list[str] | None = None) -> DataFrame:
    """Turn nested struct columns (for example parsed JSON) into flat columns that are easy to query.

    Only ``StructType`` fields are flattened; arrays, maps and variants remain
    unchanged. ``ignore_elements`` is matched at each level, including flattened
    names such as ``a_b``.

    Parameters
    ----------
    df : DataFrame
        Input DataFrame with struct columns.
    ignore_elements : list[str] | None
        Column names to skip during flattening.

    Returns
    -------
    DataFrame
        Flattened DataFrame.

    Examples
    --------
    >>> df = spark.createDataFrame([((1, 'x'),)], 'a struct<b:int,c:string>')  # doctest: +SKIP
    >>> flatten_json(df).columns  # doctest: +SKIP
    ['a_b', 'a_c']
    """
    from pyspark.sql.types import StructType

    ignore = set(ignore_elements or [])

    def _has_structs(schema: StructType) -> bool:
        return any(isinstance(f.dataType, StructType) and f.name not in ignore for f in schema.fields)

    result = df
    source_paths = {column: column for column in df.columns}
    while _has_structs(result.schema):
        projected: list[tuple[str, Column, str]] = []
        for field in result.schema.fields:
            if isinstance(field.dataType, StructType) and field.name not in ignore:
                for nested in field.dataType.fields:
                    alias = f'{field.name}_{nested.name}'
                    source_path = f'{source_paths[field.name]}.{nested.name}'
                    projected.append(
                        (alias, F.col(quote_identifier(field.name, nested.name)).alias(alias), source_path)
                    )
            else:
                projected.append((field.name, F.col(quote_identifier(field.name)), source_paths[field.name]))

        sources_by_alias: dict[str, list[str]] = {}
        for alias, _, source_path in projected:
            sources_by_alias.setdefault(alias.lower(), []).append(source_path)
        collisions = {alias: paths for alias, paths in sources_by_alias.items() if len(paths) > 1}
        if collisions:
            detail = '; '.join(f'{alias!r} from {paths}' for alias, paths in sorted(collisions.items()))
            raise ValueError(f'flatten_json generated case-insensitive column alias collisions: {detail}')

        result = result.select(*(expression for _, expression, _ in projected))
        source_paths = {alias: source_path for alias, _, source_path in projected}

    return result

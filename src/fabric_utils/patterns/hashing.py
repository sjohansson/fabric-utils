"""Canonical row hashing, business keys and surrogate keys.

This is the **only** implementation of checksum / key hashing in the library.
``patterns.transforms`` builds on it, so every row hashed through the library
agrees with a row hashed by a direct call.

Canonicalisation rules (all driven by :class:`MetadataConfig`):

* Every column is encoded as ``<char length>:<canonical text>`` (length-prefixed), so no
    value can imitate a separator or a neighbouring column; NULL and NaN are both encoded
    as ``-1:<config.null_replacement>`` (an intentional collision).
* ``-0.0`` is normalised to ``0.0``; nested map entries are sorted by key before JSON encoding.
    Map keys containing floating-point or nested-map fields are rejected when normalizing them could collapse keys.
* Timestamps are rendered as ``yyyy-MM-dd HH:mm:ss.SSSSSS`` in UTC regardless of session
    timezone; dates use ``yyyy-MM-dd``; binary uses upper-case hex; struct/array/map use canonical JSON.
* Every other type is cast to string, so ``DECIMAL(10,2)`` renders with its
  scale and booleans render as ``true``/``false``.
* Columns are joined with ``config.hash_separator`` in sorted-name order so a
    schema reorder never changes a checksum.
* The digest is ``sha2(…, config.hash_bits)`` or ``xxhash64`` per
  ``config.hash_algorithm``.

PySpark is imported inside functions so the module can be imported without a
session.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Final

from ..metadata_conventions import active_config

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

    from pyspark.sql import Column, DataFrame
    from pyspark.sql.types import DataType, StructType

    from ..metadata_conventions import MetadataConfig

TIMESTAMP_FORMAT = 'yyyy-MM-dd HH:mm:ss.SSSSSS'
DATE_FORMAT = 'yyyy-MM-dd'
_JSON_OPTIONS: Final[dict[str, str]] = {
    'timestampFormat': TIMESTAMP_FORMAT,
    'timestampNTZFormat': TIMESTAMP_FORMAT,
    'dateFormat': DATE_FORMAT,
    'timeZone': 'UTC',
    'ignoreNullFields': 'true',
}


def _utc_timestamp_text(col: Column) -> Column:
    """Render a timestamp as UTC text independent of the Spark session zone."""
    from pyspark.sql import functions as F

    return F.get_json_object(F.to_json(F.struct(col.alias('v')), _JSON_OPTIONS), '$.v')


def _needs_normalising(data_type: DataType) -> bool:
    """Return True when *data_type* contains floats or maps at any depth."""
    from pyspark.sql import types as T

    if isinstance(data_type, (T.FloatType, T.DoubleType, T.MapType)):
        return True
    if isinstance(data_type, T.ArrayType):
        return _needs_normalising(data_type.elementType)
    if isinstance(data_type, T.StructType):
        return any(_needs_normalising(field.dataType) for field in data_type.fields)
    return False


def _normalise(col: Column, data_type: DataType) -> Column:
    """Normalize NaN, negative zero and map order recursively without changing types.

    Map keys containing floating-point or map fields are rejected: canonicalizing
    those keys can collapse distinct map keys (for example, NaN and NULL).
    """
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    if not _needs_normalising(data_type):
        return col
    if isinstance(data_type, (T.FloatType, T.DoubleType)):
        zero = F.lit(0).cast(data_type)
        return F.when(F.isnan(col), F.lit(None).cast(data_type)).when(col == zero, zero).otherwise(col)
    if isinstance(data_type, T.ArrayType):
        element_type = data_type.elementType
        return F.transform(col, lambda value: _normalise(value, element_type))
    if isinstance(data_type, T.StructType):
        fields = [_normalise(col.getField(field.name), field.dataType).alias(field.name) for field in data_type.fields]
        return F.when(col.isNull(), F.lit(None).cast(data_type)).otherwise(F.struct(*fields))

    if isinstance(data_type, T.MapType):
        if _needs_normalising(data_type.keyType):
            raise ValueError(
                f'Map key type {data_type.keyType.simpleString()} contains values that can normalize to key collisions; '
                'floating-point and nested-map key fields are unsupported'
            )
        value_type = data_type.valueType
        entries = F.map_entries(col)
        if _needs_normalising(value_type):
            entries = F.transform(
                entries,
                lambda entry: F.struct(
                    entry['key'].alias('key'), _normalise(entry['value'], value_type).alias('value')
                ),
            )
        ordered = F.array_sort(
            entries,
            lambda left, right: F.when(left['key'] < right['key'], -1).when(left['key'] > right['key'], 1).otherwise(0),
        )
        return F.map_from_entries(ordered)
    return col


def canonical_text_expr(name: str, data_type: DataType, config: MetadataConfig | None = None) -> Column:
    """Return the bare canonical text of column *name* for hashing (no length prefix).

    NULL stays NULL; NaN (floating types) becomes NULL and therefore hashes like NULL;
    ``-0.0`` is normalised to ``0.0``; nested map entries are sorted by key. Map keys with
    floating-point or nested-map fields are rejected because normalization could collapse
    distinct keys. Timestamp text uses UTC and the configured microsecond format.
    :func:`canonical_column_expr` wraps this with the length prefix and the NULL sentinel.
    """
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    col = F.col('`' + name.replace('`', '``') + '`')  # a backtick inside a name is doubled, or the reference breaks
    if isinstance(data_type, (T.TimestampType, T.TimestampNTZType)):
        return _utc_timestamp_text(col)
    if isinstance(data_type, T.DateType):
        return F.date_format(col, DATE_FORMAT)
    if isinstance(data_type, T.BinaryType):
        return F.hex(col)
    if isinstance(data_type, (T.StructType, T.ArrayType, T.MapType)):
        return F.to_json(_normalise(col, data_type), _JSON_OPTIONS)
    if isinstance(data_type, (T.FloatType, T.DoubleType)):
        return _normalise(col, data_type).cast('string')
    return col.cast('string')


def canonical_column_expr(name: str, data_type: DataType, config: MetadataConfig | None = None) -> Column:
    """Return the canonical, length-prefixed string form of column *name* for hashing.

    The result is ``<len>:<text>`` for a value and ``-1:<null_replacement>`` for NULL, which
    makes a concatenation of several columns unambiguous regardless of the data.
    """
    from pyspark.sql import functions as F

    cfg = config if config is not None else active_config()
    text = canonical_text_expr(name, data_type, cfg)
    return F.when(text.isNull(), F.lit(f'-1:{cfg.null_replacement}')).otherwise(
        F.concat(F.length(text).cast('string'), F.lit(':'), text)
    )


def hashable_columns(
    columns: Sequence[str],
    config: MetadataConfig | None = None,
    *,
    exclude: Iterable[str] = (),
) -> list[str]:
    """Return *columns* minus system/audit columns and *exclude*, in hashing order.

    Spark and Delta resolve column names case-insensitively, so both rules ignore letter case: a column is dropped
    when its name matches a system column or an *exclude* entry in any case, and the kept columns are ordered by
    ``(name.casefold(), name)``. ``Amount, Name, city`` and ``amount, city, name`` therefore hash in the same
    order; the second key only makes the order deterministic when two names differ in case alone.

    Examples
    --------
    >>> hashable_columns(['b', 'A', '__ROW_CHECKSUM', 'c'])
    ['A', 'b', 'c']
    """
    cfg = config if config is not None else active_config()
    drop = {name.casefold() for name in (*cfg.non_hash_columns(), *exclude)}
    kept = [c for c in columns if c.casefold() not in drop]
    return sorted(kept, key=lambda name: (name.casefold(), name))


def digest_expr(text: Column, config: MetadataConfig | None = None) -> Column:
    """Apply the configured digest to an already-canonicalised string column."""
    from pyspark.sql import functions as F

    cfg = config if config is not None else active_config()
    if cfg.hash_algorithm == 'xxhash64':
        return F.xxhash64(text).cast('string')
    return F.sha2(text, cfg.hash_bits)


def row_hash_expr(
    schema: StructType,
    columns: Sequence[str] | None = None,
    config: MetadataConfig | None = None,
    *,
    exclude: Iterable[str] = (),
) -> Column:
    """Return the row checksum Column for *columns* (default: every hashable column in *schema*).

    System columns from ``config.non_hash_columns()`` are dropped even when
    they are included in an explicit *columns* list.
    """
    from pyspark.sql import functions as F

    cfg = config if config is not None else active_config()
    types = {f.name: f.dataType for f in schema.fields}
    if columns is not None:
        missing = sorted(set(columns).difference(types))
        if missing:
            raise ValueError(f'Hash columns not in schema: {missing}; available: {sorted(types)}')
    selected = hashable_columns(list(columns) if columns is not None else list(types), cfg, exclude=exclude)
    if not selected:
        excluded = sorted(set(cfg.non_hash_columns()) | set(exclude))
        raise ValueError(f'No hashable columns left after excluding: {excluded}')
    parts = [canonical_column_expr(c, types[c], cfg) for c in selected]
    return digest_expr(F.concat_ws(cfg.hash_separator, *parts), cfg)


def business_key_expr(
    schema: StructType,
    key_columns: Sequence[str],
    config: MetadataConfig | None = None,
) -> Column:
    """Return the hashed business key Column built from *key_columns* in the given order."""
    from pyspark.sql import functions as F

    cfg = config if config is not None else active_config()
    if not key_columns:
        raise ValueError('business_key_expr requires at least one key column')
    types = {f.name: f.dataType for f in schema.fields}
    missing = [k for k in key_columns if k not in types]
    if missing:
        raise ValueError(f'Key columns not in schema: {missing}')
    parts = [canonical_column_expr(k, types[k], cfg) for k in key_columns]
    return digest_expr(F.concat_ws(cfg.string_concatenator, *parts), cfg)


def surrogate_key_expr(
    business_key: Column,
    effective_from: Column,
    config: MetadataConfig | None = None,
) -> Column:
    """Build a stable surrogate key for SCD2 rows: digest of business key + effective start.

    *business_key* must be the fixed-width digest returned by
    :func:`business_key_expr`. Deterministic keys make SCD2 re-runs idempotent,
    unlike ``uuid()`` which is re-evaluated on every action.

    Examples
    --------
    >>> df = spark.createDataFrame([(1, '2025-01-01')], ['id', 'eff'])  # doctest: +SKIP
    >>> df = df.withColumn('eff', F.col('eff').cast('timestamp'))  # doctest: +SKIP
    >>> df = with_business_key(df, ['id'])  # doctest: +SKIP
    >>> sk = surrogate_key_expr(F.col('__business_key'), F.col('eff'))  # doctest: +SKIP
    >>> len(df.withColumn('sk', sk).first()['sk'])  # a 256-bit hex digest  # doctest: +SKIP
    64
    """
    from pyspark.sql import functions as F

    cfg = config if config is not None else active_config()
    business_key_text = F.coalesce(
        business_key.cast('string'),
        F.lit(f'-1:{cfg.null_replacement}'),
    )
    text = F.concat_ws(
        cfg.string_concatenator,
        business_key_text,
        F.coalesce(_utc_timestamp_text(effective_from), F.lit(cfg.null_replacement)),
    )
    return digest_expr(text, cfg)


def with_row_hash(
    df: DataFrame,
    *,
    config: MetadataConfig | None = None,
    columns: Sequence[str] | None = None,
    exclude: Iterable[str] = (),
    output_column: str | None = None,
) -> DataFrame:
    """Detect changed rows by adding a checksum over all business columns (adds or replaces the column).

    System columns from ``config.non_hash_columns()`` and *exclude* are left out. The same input always gives the
    same checksum.

    Examples
    --------
    >>> df = spark.createDataFrame([(1, 'a')], ['id', 'name'])  # doctest: +SKIP
    >>> with_row_hash(df).columns  # doctest: +SKIP
    ['id', 'name', '__row_checksum']
    >>> with_row_hash(df, columns=['name'], output_column='h').columns  # doctest: +SKIP
    ['id', 'name', 'h']
    """
    cfg = config if config is not None else active_config()
    target = output_column or cfg.row_checksum
    return df.withColumn(target, row_hash_expr(df.schema, columns, cfg, exclude=exclude))


def with_business_key(
    df: DataFrame,
    key_columns: Sequence[str],
    *,
    config: MetadataConfig | None = None,
    output_column: str | None = None,
) -> DataFrame:
    """Identify a record by hashing its business key columns (adds or replaces the column).

    Examples
    --------
    >>> df = spark.createDataFrame([(1, 'a')], ['id', 'name'])  # doctest: +SKIP
    >>> with_business_key(df, ['id']).columns  # doctest: +SKIP
    ['id', 'name', '__business_key']
    """
    cfg = config if config is not None else active_config()
    target = output_column or cfg.row_business_key
    return df.withColumn(target, business_key_expr(df.schema, key_columns, cfg))


__all__ = [
    'DATE_FORMAT',
    'TIMESTAMP_FORMAT',
    'business_key_expr',
    'canonical_column_expr',
    'canonical_text_expr',
    'digest_expr',
    'hashable_columns',
    'row_hash_expr',
    'surrogate_key_expr',
    'with_business_key',
    'with_row_hash',
]

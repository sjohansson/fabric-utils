"""Change detection between an incoming snapshot and the current state of a table.

:func:`detect_changes` full-outer joins the two frames on the business key and tags every row as an insert, update,
delete or unchanged row in ``config.row_change_type``. Nothing is written; the result feeds a merge, an audit or a
report. Checksums come from :mod:`fabric_utils.patterns.hashing`.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from pyspark.sql import functions as F

from ..lakehouse.catalog import quote_identifier
from ..metadata_conventions import active_config
from . import hashing

if TYPE_CHECKING:
    from collections.abc import Sequence

    from pyspark.sql import Column, DataFrame

    from ..metadata_conventions import MetadataConfig

__all__ = ['detect_changes']

# Internal column names after the side projections. Business columns are renamed by position (``i0``, ``c0``), so no
# business column name can collide with each other, with the hash (``ih``, ``ch``) or with the markers (``ip``, ``cp``).
_IN = 'i'
_CUR = 'c'
_HASH = 'h'
_PRESENT = 'p'


def _check_keys(keys: Sequence[str]) -> list[str]:
    if isinstance(keys, str):
        raise ValueError(f'keys= takes a list of column names, got the string {keys!r}; pass [{keys!r}]')
    keys = list(keys)
    if not keys:
        raise ValueError('keys= needs at least one key column')
    return keys


def _column_map(columns: Sequence[str]) -> dict[str, str]:
    """Map the case-folded name of each column to its actual name (Spark resolves names case-insensitively)."""
    return {c.casefold(): c for c in columns}


def _resolve(side: str, columns: Sequence[str], wanted: Sequence[str]) -> list[str]:
    """Return the actual names of *wanted* in *columns*, matched case-insensitively; raise when any is missing."""
    by_fold = _column_map(columns)
    missing = [c for c in wanted if c.casefold() not in by_fold]
    if missing:
        raise ValueError(f'{side} frame is missing column(s) {missing}; it has {sorted(columns)}')
    return [by_fold[c.casefold()] for c in wanted]


def _duplicates(frame: DataFrame, keys: Sequence[str], side: str) -> DataFrame:
    """Return at most one row, holding *side*, when two rows of *frame* share a key (NULL keys group together)."""
    # Positional aliases, so no key name can collide with the count column.
    return (
        frame.select(*[F.col(quote_identifier(k)).alias(f'k{i}') for i, k in enumerate(keys)])
        .groupBy(*[f'k{i}' for i in range(len(keys))])
        .agg(F.count(F.lit(1)).alias('n'))
        .filter(F.col('n') > 1)
        .select(F.lit(side).alias('side'))
        .limit(1)
    )


def _require_unique(incoming: DataFrame, in_keys: Sequence[str], current: DataFrame, cur_keys: Sequence[str]) -> None:
    """Raise when either frame has a key more than once; one Spark job checks both sides."""
    found = _duplicates(incoming, in_keys, 'incoming').unionByName(_duplicates(current, cur_keys, 'current')).collect()
    if found:
        sides = sorted({row['side'] for row in found})
        raise ValueError(
            f'The {" and ".join(sides)} frame(s) have more than one row for the same value of {list(in_keys)}. '
            'detect_changes needs one row per key on each side; reduce them first, for example with '
            'patterns.deduplicate, or pass the current rows only (filter on the current flag).'
        )


def detect_changes(
    incoming: DataFrame,
    current: DataFrame,
    *,
    keys: Sequence[str],
    config: MetadataConfig | None = None,
    include_unchanged: bool = False,
    detect_deletes: bool = True,
    validate_unique: bool = True,
) -> DataFrame:
    """Compare *incoming* with *current* and tag each row as an insert, update, delete or unchanged row.

    The frames are full-outer joined on *keys*, compared null-safe, so a NULL key part matches a NULL key part. The
    result has the columns of *incoming* plus ``config.row_change_type`` holding one of ``change_type_insert``,
    ``change_type_update``, ``change_type_delete`` or ``change_type_unchanged``. Inserts, updates and unchanged rows
    carry the incoming values; deletes carry the current values, with NULL in columns that *current* lacks. Column
    names are matched case-insensitively, as Spark does. Every row has the column types of *incoming*: a column of
    *current* with another type is cast before it is compared or returned. Spark's cast rules apply, so a narrower
    incoming type (fewer decimal places, a smaller integer) can round or lose the current values it cannot hold.

    Rows are compared by checksum:

    - When both frames carry ``config.row_checksum``, the stored checksums are compared.
    - Otherwise both sides are hashed afresh with :func:`~fabric_utils.patterns.hashing.row_hash_expr` over the
      hashable columns of *incoming*, so extra columns in *current* (audit columns, history columns) never count as a
      change. A column that *current* lacks counts as NULL there. The result then carries the fresh checksum in
      ``config.row_checksum`` when *incoming* had none.

    A row is unchanged only when both checksums are present and equal: a NULL stored checksum cannot prove that a row
    is unchanged, so it makes the row an update. Pass only the current version of each key, for example the rows of an
    SCD2 dimension whose current flag is set. Nothing is computed until the result is used, except the duplicate-key
    check, which runs one Spark job unless ``validate_unique=False``.

    Parameters
    ----------
    incoming : DataFrame
        The new snapshot.
    current : DataFrame
        The existing state, for example the current rows of a dimension.
    keys : Sequence[str]
        Business key columns present in both frames.
    config : MetadataConfig | None
        Naming and vocabulary conventions (default: the active config).
    include_unchanged : bool
        Keep rows tagged ``change_type_unchanged`` (dropped by default).
    detect_deletes : bool
        Tag keys missing from *incoming* as ``change_type_delete`` (dropped when false, for partial snapshots).
    validate_unique : bool
        Check that each key occurs at most once on each side (default). Pass ``False`` when the keys are known to be
        unique, to save the Spark job; duplicate keys then give one output row per matching pair.

    Returns
    -------
    DataFrame
        The tagged rows.

    Raises
    ------
    ValueError
        If *keys* is empty or a string, a key column is missing on either side, there is no hashable column, or a key
        occurs twice on either side.

    Examples
    --------
    >>> cur = spark.createDataFrame([(1, 'a'), (2, 'b'), (3, 'c')], 'id int, name string')  # doctest: +SKIP
    >>> inc = spark.createDataFrame([(1, 'a'), (2, 'B'), (4, 'd')], 'id int, name string')  # doctest: +SKIP
    >>> out = detect_changes(inc, cur, keys=['id'])  # doctest: +SKIP
    >>> sorted((r['id'], r['__change_type']) for r in out.collect())  # doctest: +SKIP
    [(2, 'U'), (3, 'D'), (4, 'I')]
    """
    cfg = config or active_config()
    keys = _check_keys(keys)
    in_keys = _resolve('incoming', incoming.columns, keys)
    cur_keys = _resolve('current', current.columns, in_keys)
    change_fold = cfg.row_change_type.casefold()
    if any(k.casefold() == change_fold for k in in_keys):
        raise ValueError(f'{cfg.row_change_type!r} is the change-type column detect_changes writes; it cannot be a key')
    if validate_unique:
        _require_unique(incoming, in_keys, current, cur_keys)

    out_cols = [c for c in incoming.columns if c.casefold() != change_fold]
    in_types = {f.name: f.dataType for f in incoming.schema.fields}
    cur_names = _column_map(current.columns)

    cur_types = {f.name: f.dataType for f in current.schema.fields}

    def _aligned(name: str) -> Column:
        actual = cur_names.get(name.casefold())
        if actual is None:
            return F.lit(None).cast(in_types[name])
        column = F.col(quote_identifier(actual))
        return column if cur_types[actual] == in_types[name] else column.cast(in_types[name])

    # Align current to the incoming names and types: a column it lacks is NULL, and a column of another type (say
    # DECIMAL(10,2) against DECIMAL(10,1)) is cast, so both sides hash the same text and every output row has the
    # incoming schema and a checksum that matches its values.
    aligned = current.select(*[_aligned(c).alias(c) for c in out_cols])

    checksum_fold = cfg.row_checksum.casefold()
    in_checksum = next((c for c in out_cols if c.casefold() == checksum_fold), None)
    if in_checksum is not None and checksum_fold in cur_names:
        in_hash: Column = F.col(quote_identifier(in_checksum))
        cur_hash: Column = F.col(quote_identifier(in_checksum))
    else:
        hash_cols = hashing.hashable_columns(out_cols, cfg)
        in_hash = hashing.row_hash_expr(incoming.schema, hash_cols, cfg)
        cur_hash = hashing.row_hash_expr(aligned.schema, hash_cols, cfg)

    position = {c: i for i, c in enumerate(out_cols)}
    inc = incoming.select(
        *[F.col(quote_identifier(c)).alias(f'{_IN}{i}') for i, c in enumerate(out_cols)],
        in_hash.alias(_IN + _HASH),
        F.lit(True).alias(_IN + _PRESENT),
    )
    cur = aligned.select(
        *[F.col(quote_identifier(c)).alias(f'{_CUR}{i}') for i, c in enumerate(out_cols)],
        cur_hash.alias(_CUR + _HASH),
        F.lit(True).alias(_CUR + _PRESENT),
    )
    cond = F.lit(True)
    for k in in_keys:
        cond = cond & F.col(f'{_IN}{position[k]}').eqNullSafe(F.col(f'{_CUR}{position[k]}'))
    joined = inc.join(cur, cond, 'full_outer')

    # Presence comes from explicit markers: a key part or a stored checksum can legitimately be NULL.
    in_present = F.col(_IN + _PRESENT).isNotNull()
    cur_present = F.col(_CUR + _PRESENT).isNotNull()
    in_h, cur_h = F.col(_IN + _HASH), F.col(_CUR + _HASH)
    tag = (
        F.when(~cur_present, F.lit(cfg.change_type_insert))
        .when(~in_present, F.lit(cfg.change_type_delete))
        .when(in_h.isNull() | cur_h.isNull() | (in_h != cur_h), F.lit(cfg.change_type_update))
        .otherwise(F.lit(cfg.change_type_unchanged))
    )
    columns = [
        F.when(in_present, F.col(f'{_IN}{i}')).otherwise(F.col(f'{_CUR}{i}')).alias(c) for i, c in enumerate(out_cols)
    ]
    if in_checksum is None:
        columns.append(F.when(in_present, in_h).otherwise(cur_h).alias(cfg.row_checksum))
    result = joined.select(*columns, tag.alias(cfg.row_change_type))

    change = F.col(quote_identifier(cfg.row_change_type))
    if not detect_deletes:
        result = result.filter(change != cfg.change_type_delete)
    if not include_unchanged:
        result = result.filter(change != cfg.change_type_unchanged)
    return result

"""Delta change data feed: turn it on, find which versions to read, read the changes and replay them on a table.

A load that reads changes instead of snapshots keeps the last commit version it processed, for example in a
:class:`~fabric_utils.patterns.watermark.WatermarkStore`. :func:`version_window` turns that value into the next
range of versions, :func:`read_changes` reads them with the library's change-type vocabulary, and
:func:`apply_changes` replays them on another table with one ``MERGE``. Commit the window's end only after the write
succeeded::

    last = store.get('gold', 'silver.customers').unwrap()
    window = version_window(spark, 'silver.customers', after=last).unwrap()
    if window is not None:
        start, end = window
        changes = read_changes(spark, 'silver.customers', from_version=start, to_version=end)
        apply_changes(spark, changes, 'gold.customers', keys=['customer_id']).unwrap()
        store.commit('gold', 'silver.customers', str(end)).unwrap()

``VACUUM`` removes change data files together with the data files, so the table's deleted-file retention bounds how
far back changes can be read. Tables are names (one to four parts, backtick-aware) or a
:class:`~fabric_utils.lakehouse.catalog.TableName`.
"""

from __future__ import annotations

import json
import logging
from typing import TYPE_CHECKING, Any

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from ..lakehouse.catalog import TableName, quote_identifier
from ..metadata_conventions import active_config
from ..nb_contract import COUNTS
from ..result import Result
from .changes import _duplicates
from .merge import (
    MergeMetrics,
    _apply_counts,
    _check_keys,
    _check_retries,
    _commit_info,
    _execute,
    _is_multiple_match,
    _latest_version,
    _merge_counts,
    _optional_int,
    _require_columns,
    _target_name,
    _with_retries,
)
from .transforms import _temporary_column_name

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

    from pyspark.sql import Column, DataFrame, SparkSession

    from ..metadata_conventions import MetadataConfig
    from ..nb_contract.nb_contract import NotebookRowCounts, _CountsProxy

logger = logging.getLogger(__name__)

__all__ = ['apply_changes', 'enable_cdf', 'feed_start_version', 'read_changes', 'version_window']

#: Columns the change data feed adds to every row.
COMMIT_VERSION = '_commit_version'
COMMIT_TIMESTAMP = '_commit_timestamp'
RAW_CHANGE_TYPE = '_change_type'

#: Table property that turns the change data feed on.
CDF_PROPERTY = 'delta.enableChangeDataFeed'

_RAW_INSERT = 'insert'
_RAW_UPDATE = 'update_postimage'
_RAW_PREIMAGE = 'update_preimage'
_RAW_DELETE = 'delete'


def _ident(table: str | TableName) -> str:
    return _target_name(table).sql


def _is_true(value: Any) -> bool:
    return str(value).strip().lower() == 'true'


def _cdf_enabled(spark: SparkSession, ident: str) -> bool:
    """Return whether the table property that turns the change data feed on is true now."""
    for row in spark.sql(f'SHOW TBLPROPERTIES {ident}').collect():
        if str(row[0]).lower() == CDF_PROPERTY.lower():
            return _is_true(row[1])
    return False


def _property_change(operation: str, parameters: dict[str, Any]) -> bool | None:
    """Return how one history entry changed the feed property: ``True`` on, ``False`` off, ``None`` untouched."""
    if operation == 'UNSET TBLPROPERTIES':
        keys = parameters.get('propKeys') or parameters.get('properties') or '[]'
        try:
            names = json.loads(keys) if isinstance(keys, str) else list(keys)
        except ValueError:
            return None
        return False if any(str(name).lower() == CDF_PROPERTY.lower() for name in names) else None
    properties = parameters.get('properties')
    if properties is None:
        return None
    try:
        values = json.loads(properties) if isinstance(properties, str) else dict(properties)
    except ValueError:
        return None
    if not isinstance(values, dict):
        return None
    for name, value in values.items():
        if str(name).lower() == CDF_PROPERTY.lower():
            return _is_true(value)
    # A create or replace without the property leaves the feed off; SET TBLPROPERTIES of other keys changes nothing.
    return False if 'CREATE' in operation or 'REPLACE' in operation else None


def _feed_start_from_history(history: Iterable[tuple[int, str, dict[str, Any]]]) -> tuple[int | None, bool]:
    """Return where the latest period with the feed on starts, from ``(version, operation, parameters)`` entries.

    The second value says whether the commit that turned the feed on is in *history*. When no entry turned it on,
    the feed was on before the oldest retained entry, so that entry's version is returned. The first entry that
    turns it on wins over that assumption, because the history cannot show that the feed was on before it; a
    later entry that sets it on again changes nothing. ``None`` means the history ends with the feed off.
    """
    entries = sorted(history, key=lambda entry: entry[0])
    if not entries:
        return None, False
    start: int | None = entries[0][0]
    found = False
    for version, operation, parameters in entries:
        change = _property_change(operation, parameters)
        if change is True and not found:
            start, found = version, True
        elif change is False:
            start, found = None, False
    return start, found


def feed_start_version(spark: SparkSession, table: str | TableName) -> Result[int]:
    """Return the first commit version whose changes the change data feed of *table* can return.

    That is the commit that last turned the feed on (``CREATE TABLE ... TBLPROPERTIES``, ``ALTER TABLE ... SET
    TBLPROPERTIES`` or :func:`enable_cdf`). When the retained history no longer holds that commit, the oldest
    retained version is returned, and a warning is logged.

    Parameters
    ----------
    spark : SparkSession
        Active session.
    table : str | TableName
        Delta table.

    Returns
    -------
    Result[int]
        Failed when the feed is off, when the history cannot be read, or when the history says the feed is off
        although the property is on (pass ``from_version`` to :func:`read_changes` yourself then).

    Examples
    --------
    >>> feed_start_version(spark, 'silver.customers').unwrap()  # doctest: +SKIP
    4
    """

    def _run() -> int:
        ident = _ident(table)
        if not _cdf_enabled(spark, ident):
            raise ValueError(f'The change data feed is off on {ident}; turn it on with enable_cdf first')
        rows = spark.sql(f'DESCRIBE HISTORY {ident}').select('version', 'operation', 'operationParameters').collect()
        history = [(int(r['version']), str(r['operation']), dict(r['operationParameters'] or {})) for r in rows]
        start, found = _feed_start_from_history(history)
        if start is None:
            raise ValueError(
                f'{CDF_PROPERTY} is true on {ident}, but its history does not show the commit that turned it on; '
                'pass from_version to read_changes'
            )
        if not found:
            logger.warning(
                'The commit that turned on the change data feed of %s is older than its retained history; '
                'starting at the oldest retained version %d',
                ident,
                start,
            )
        return start

    return Result.wrap(_run)


def enable_cdf(spark: SparkSession, table: str | TableName) -> Result[int]:
    """Turn on the change data feed of *table* and return the first version it covers.

    Only commits from that version on can be read as changes. A table that has the feed on already is left as it
    is.

    Parameters
    ----------
    spark : SparkSession
        Active session.
    table : str | TableName
        Delta table.

    Returns
    -------
    Result[int]
        The version from which :func:`read_changes` can read; failed for a missing table or a Delta error.

    Examples
    --------
    >>> enable_cdf(spark, 'silver.customers').unwrap()  # doctest: +SKIP
    7
    """

    def _run() -> int:
        ident = _ident(table)
        if not _cdf_enabled(spark, ident):
            spark.sql(f'ALTER TABLE {ident} SET TBLPROPERTIES ({CDF_PROPERTY} = true)')
        return feed_start_version(spark, ident).unwrap()

    return Result.wrap(_run)


def _parse_version(label: str, value: Any) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool):
        raise ValueError(f'{label} must be a commit version (an integer >= 0), got {value!r}')
    if isinstance(value, int):
        number = value
    elif isinstance(value, str) and value.strip().isdecimal():
        number = int(value.strip())
    else:
        raise ValueError(f'{label} must be a commit version (an integer >= 0 or its decimal text), got {value!r}')
    if number < 0:
        raise ValueError(f'{label} must be a commit version (an integer >= 0), got {value!r}')
    return number


def version_window(
    spark: SparkSession, table: str | TableName, *, after: int | str | None = None
) -> Result[tuple[int, int] | None]:
    """Return the inclusive range of commit versions to read next, or ``None`` when nothing was committed since.

    Parameters
    ----------
    spark : SparkSession
        Active session.
    table : str | TableName
        Delta table with the change data feed on.
    after : int | str | None
        Last version already processed, as an integer or the decimal text a watermark store returns. ``None`` starts
        at :func:`feed_start_version`.

    Returns
    -------
    Result[tuple[int, int] | None]
        ``(start, end)``, where *end* is the table's current version: pass both to :func:`read_changes` and commit
        *end* after the write. Failed for an invalid *after*, a table without the feed, or when the feed does not
        cover the version after *after* (it was off for a while, so changes would be lost).

    Examples
    --------
    >>> version_window(spark, 'silver.customers', after='12').unwrap()  # doctest: +SKIP
    (13, 15)
    """

    def _run() -> tuple[int, int] | None:
        last = _parse_version('after', after)
        ident = _ident(table)
        first = feed_start_version(spark, ident).unwrap()
        end = _latest_version(spark, ident)
        start = first if last is None else last + 1
        if start < first:
            raise ValueError(
                f'The change data feed of {ident} starts at version {first}, after the next version to read '
                f'({start}); the changes in between are not recorded. Reload {ident} in full, then continue from {end}'
            )
        return None if start > end else (start, end)

    return Result.wrap(_run)


def _change_rank(raw: Column) -> Column:
    """Order the changes of one key within one commit: the row state after the commit sorts first."""
    return F.when(raw == _RAW_DELETE, F.lit(1)).otherwise(F.lit(0))


def read_changes(
    spark: SparkSession,
    table: str | TableName,
    *,
    from_version: int | None = None,
    from_timestamp: str | None = None,
    to_version: int | None = None,
    latest_per_key: Sequence[str] | None = None,
    config: MetadataConfig | None = None,
) -> DataFrame:
    """Read the rows that changed in *table*, labelled with the library's change-type vocabulary.

    Update pre-images are dropped. ``config.row_change_type`` holds ``change_type_insert``, ``change_type_update`` or
    ``change_type_delete``; a change type the feed adds in a later Delta version fails the query instead of being
    mislabelled. ``_commit_version`` and ``_commit_timestamp`` are kept.

    Parameters
    ----------
    spark : SparkSession
        Active session.
    table : str | TableName
        Delta table with the change data feed on.
    from_version : int | None
        Inclusive start version. With neither this nor *from_timestamp*, reading starts at
        :func:`feed_start_version` (one ``DESCRIBE HISTORY`` now), never at version 0.
    from_timestamp : str | None
        Inclusive start as a timestamp string; give at most one of the two starts.
    to_version : int | None
        Inclusive end version; defaults to the latest. Pin it (see :func:`version_window`) when the end is stored
        as a watermark, so commits made while the load runs are read next time.
    latest_per_key : Sequence[str] | None
        Keep only the newest change per these key columns. Within one commit, the row's state after the commit
        wins over its delete (an overwrite deletes and inserts the same key).
    config : MetadataConfig | None
        Naming and vocabulary conventions (default: the active config).

    Returns
    -------
    DataFrame
        The changes, read lazily.

    Raises
    ------
    ValueError
        For both starts, an invalid version, a missing key column, or when no start is given and
        :func:`feed_start_version` fails.

    Examples
    --------
    >>> changes = read_changes(spark, 'silver.customers', from_version=5, latest_per_key=['id'])  # doctest: +SKIP
    """
    cfg = config if config is not None else active_config()
    if from_version is not None and from_timestamp is not None:
        raise ValueError('give from_version or from_timestamp, not both')
    start = _parse_version('from_version', from_version)
    end = _parse_version('to_version', to_version)
    ident = _ident(table)
    if start is None and from_timestamp is None:
        resolved = feed_start_version(spark, ident)
        if not resolved.success or resolved.data is None:
            raise ValueError(resolved.error_message or f'Cannot find where the change data feed of {ident} starts')
        start = resolved.data

    reader = spark.read.option('readChangeFeed', 'true')
    if from_timestamp is not None:
        reader = reader.option('startingTimestamp', from_timestamp)
    else:
        reader = reader.option('startingVersion', str(start))
    if end is not None:
        reader = reader.option('endingVersion', str(end))

    raw = F.col(RAW_CHANGE_TYPE)
    frame = reader.table(ident).filter(raw != _RAW_PREIMAGE)
    if latest_per_key:
        _check_keys('latest_per_key', latest_per_key)
        _require_columns(ident, frame.columns, latest_per_key)
        window = Window.partitionBy(*[F.col(quote_identifier(k)) for k in latest_per_key]).orderBy(
            F.col(COMMIT_VERSION).desc(), _change_rank(raw)
        )
        rank = _temporary_column_name(frame.columns, '__cdc_rank')
        frame = frame.withColumn(rank, F.row_number().over(window)).filter(F.col(rank) == 1).drop(rank)
    label = (
        F.when(raw == _RAW_INSERT, F.lit(cfg.change_type_insert))
        .when(raw == _RAW_UPDATE, F.lit(cfg.change_type_update))
        .when(raw == _RAW_DELETE, F.lit(cfg.change_type_delete))
        .otherwise(F.raise_error(F.concat(F.lit(f'Unknown change type in the change data feed of {ident}: '), raw)))
    )
    frame = frame.withColumn(cfg.row_change_type, label)
    if cfg.row_change_type != RAW_CHANGE_TYPE:
        frame = frame.drop(RAW_CHANGE_TYPE)
    return frame


def apply_changes(
    spark: SparkSession,
    changes: DataFrame,
    target: str | TableName,
    *,
    keys: Sequence[str],
    op_column: str | None = None,
    raw_feed: bool = False,
    validate_unique: bool = True,
    retries: int = 3,
    count_source: bool = False,
    config: MetadataConfig | None = None,
    counts: NotebookRowCounts | _CountsProxy | None = COUNTS,
) -> Result[MergeMetrics]:
    """Replay *changes* (from :func:`read_changes`) on *target* with one ``MERGE``: deletes delete, the rest upsert.

    When ``_commit_version`` is present only the newest change per key is applied, so a batch that spans several
    commits is safe. Keys are compared null-safe. Columns are matched by name, ignoring case; columns of *changes*
    that *target* does not have are ignored, and target columns missing from *changes* keep their value on update
    and are NULL on insert.

    The operations are read in one vocabulary only, so a configured label that equals a raw feed value is never
    misread. By default it is the configured one: ``change_type_delete`` deletes, ``change_type_insert`` and
    ``change_type_update`` upsert, and ``change_type_unchanged`` rows are skipped, so the output of
    :func:`~fabric_utils.patterns.changes.detect_changes` replays too. With ``raw_feed=True`` it is Delta's:
    ``delete`` deletes, ``insert`` and ``update_postimage`` upsert, and ``update_preimage`` rows are skipped. Any
    other value, NULL included, fails the write.

    Parameters
    ----------
    spark : SparkSession
        Active session.
    changes : DataFrame
        Changed rows with an operation column.
    target : str | TableName
        Existing Delta table to update.
    keys : Sequence[str]
        Key columns in both frames. Without ``_commit_version`` they must be unique in *changes*.
    op_column : str | None
        Column holding the operation; defaults to ``config.row_change_type``, or to ``_change_type`` with
        *raw_feed*.
    raw_feed : bool
        Read the operations as Delta's raw change types, for changes read with ``readChangeFeed`` directly instead
        of :func:`read_changes`.
    validate_unique : bool
        Without ``_commit_version``, check with one Spark job that the keys are unique in *changes* before writing;
        ``False`` skips the check when they are known to be unique. Duplicate keys that match a target row fail the
        ``MERGE`` either way, but new duplicate keys would be inserted twice without the check.
    retries : int
        Retries after a Delta write conflict, with exponential backoff.
    count_source : bool
        Count the rows to apply with an extra Spark job. Without it ``source_rows`` comes from the commit history
        and is ``None`` when the commit cannot be identified.
    config : MetadataConfig | None
        Naming and vocabulary conventions (default: the active config).
    counts : NotebookRowCounts | None
        Counts to add this write to (default: the shared ``COUNTS``); ``None`` leaves them alone.

    Returns
    -------
    Result[MergeMetrics]
        Failed (never raised) for invalid arguments, a missing table, duplicate keys, an unknown operation or a
        Delta error.

    Examples
    --------
    >>> changes = read_changes(spark, 'silver.customers', from_version=5)  # doctest: +SKIP
    >>> apply_changes(spark, changes, 'gold.customers', keys=['id']).data.deleted  # doctest: +SKIP
    1
    """
    cfg = config if config is not None else active_config()
    op = op_column or (RAW_CHANGE_TYPE if raw_feed else cfg.row_change_type)
    if raw_feed:
        delete_label, upsert_labels, skip_label = _RAW_DELETE, (_RAW_INSERT, _RAW_UPDATE), _RAW_PREIMAGE
    else:
        delete_label = cfg.change_type_delete
        upsert_labels = (cfg.change_type_insert, cfg.change_type_update)
        skip_label = cfg.change_type_unchanged

    def _run() -> MergeMetrics:
        from delta.tables import DeltaTable

        _check_keys('keys', keys)
        _check_retries(retries)
        ident = _ident(target)
        _require_columns('changes', changes.columns, [*keys, op])
        target_columns = DeltaTable.forName(spark, ident).toDF().columns
        _require_columns(ident, target_columns, keys)

        by_lower = {c.lower(): c for c in changes.columns}
        op_name = by_lower[op.lower()]
        op_col = F.col(quote_identifier(op_name))
        frame = changes.filter(~op_col.eqNullSafe(skip_label))
        key_names = [by_lower[k.lower()] for k in keys]
        taken = [*changes.columns, *target_columns]
        if COMMIT_VERSION in frame.columns:
            order = F.when(op_col.eqNullSafe(delete_label), F.lit(1)).otherwise(F.lit(0))
            window = Window.partitionBy(*[F.col(quote_identifier(k)) for k in key_names]).orderBy(
                F.col(COMMIT_VERSION).desc(), order
            )
            rank = _temporary_column_name(taken, '__cdc_apply_rank')
            frame = frame.withColumn(rank, F.row_number().over(window)).filter(F.col(rank) == 1).drop(rank)
        elif validate_unique and _duplicates(frame, key_names, 'changes').collect():
            raise ValueError(
                f'Duplicate keys in the changes: more than one row has the same value of {list(keys)}. Keep '
                '_commit_version on the changes, pass latest_per_key to read_changes, or reduce them to one row per '
                'key first, for example with patterns.deduplicate.'
            )

        flagged = _temporary_column_name(taken, '__cdc_is_delete')
        is_delete = (
            F.when(op_col.eqNullSafe(delete_label), F.lit(True))
            .when(op_col.isin(*upsert_labels), F.lit(False))
            .otherwise(
                F.raise_error(
                    F.concat(
                        F.lit(f'apply_changes: unknown operation in {op_name!r}: '),
                        F.coalesce(op_col.cast('string'), F.lit('NULL')),
                    )
                )
            )
        )
        shared = [(t, by_lower[t.lower()]) for t in target_columns if t.lower() in by_lower]
        frame = frame.select(*[F.col(quote_identifier(s)).alias(t) for t, s in shared], is_delete.alias(flagged))
        source_rows = frame.count() if count_source else None
        condition = ' AND '.join(
            f't.{quote_identifier(t)} <=> s.{quote_identifier(t)}' for t, s in shared if s in key_names
        )
        values: dict[str, str | Column] = {quote_identifier(t): F.col(f's.{quote_identifier(t)}') for t, _ in shared}

        def _write() -> tuple[int, int, int]:
            builder = (
                DeltaTable.forName(spark, ident)
                .alias('t')
                .merge(frame.alias('s'), condition)
                .whenMatchedDelete(condition=f's.{flagged}')
                .whenMatchedUpdate(set=values)
                .whenNotMatchedInsert(condition=f'NOT s.{flagged}', values=values)
            )
            try:
                return _merge_counts(_execute(builder))
            except Exception as exc:
                if _is_multiple_match(exc):
                    raise ValueError(
                        f'Duplicate keys in the changes: more than one row matched the same row of {ident} on '
                        f'{list(keys)}. Keep _commit_version on the changes, or pass latest_per_key to read_changes.'
                    ) from exc
                raise

        before = _latest_version(spark, ident)
        inserted, updated, deleted = _with_retries(_write, retries, description=f'apply_changes {ident}')
        version, history = _commit_info(spark, ident, before, (inserted, updated, deleted))
        if source_rows is None:
            source_rows = _optional_int(history.get('numSourceRows'))
        unchanged = None if source_rows is None else max(source_rows - inserted - updated - deleted, 0)
        metrics = MergeMetrics(
            source_rows=source_rows,
            inserted=inserted,
            updated=updated,
            deleted=deleted,
            unchanged=unchanged,
            operation='apply_changes',
            version=version,
        )
        _apply_counts(counts, metrics)
        return metrics

    return Result.wrap(_run)

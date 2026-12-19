"""Delta write patterns: appends, overwrites, upserts, slowly changing dimensions and de-duplicated appends.

Every function returns a :class:`~fabric_utils.result.Result` holding :class:`MergeMetrics`, retries the
Delta write conflicts that are safe to retry (concurrent append, delete-read, delete-delete and metadata-changed
conflicts), and adds the
row counts of the write to the notebook ``COUNTS`` (pass ``counts=None`` to skip that, or your own
``NotebookRowCounts``).

Column names, flags and the change-type vocabulary come from :class:`~fabric_utils.metadata_conventions.MetadataConfig`.
The target table must already exist; create it with the same columns as the source plus the audit columns you use.
Targets are table names (one to four parts, backtick-aware) or a
:class:`~fabric_utils.lakehouse.catalog.TableName`.

Inserted, updated and deleted counts of a merge come from the DataFrame that ``DeltaMergeBuilder.execute()`` returns,
so they belong to this write even when other writers commit to the same table. :func:`append` and :func:`overwrite`
tag their commit in ``userMetadata`` and read its metrics from the table history, which identifies the commit just as
surely. The commit version and, for
:func:`merge_into`, the source row count are read from ``DESCRIBE HISTORY`` on a best-effort basis: they are
``None`` when the commit cannot be identified.
"""

from __future__ import annotations

import logging
import time
import uuid
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any, Literal

from pyspark.sql import functions as F

from ..lakehouse.catalog import TableName, quote_identifier, sql_string_literal
from ..metadata_conventions import active_config
from ..nb_contract import COUNTS
from ..result import Result
from ..utils._retry import RetryPolicy, is_delta_conflict, retry_call
from . import hashing

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence
    from datetime import date, datetime

    from pyspark.sql import Column, DataFrame, SparkSession

    from ..metadata_conventions import MetadataConfig
    from ..nb_contract.nb_contract import NotebookRowCounts, _CountsProxy

logger = logging.getLogger(__name__)

__all__ = ['MergeMetrics', 'append', 'append_dedup', 'merge_into', 'overwrite', 'scd1_upsert', 'scd2_merge']

#: Delta error class raised when several source rows match one target row.
_MULTIPLE_MATCH = 'DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE'
_MULTIPLE_MATCH_TEXT = 'multiple source rows matched'

#: Session setting whose value Delta records as ``userMetadata``; :func:`append` and :func:`overwrite` keep it.
_USER_METADATA_CONF = 'spark.databricks.delta.commitInfo.userMetadata'


def _sleep(seconds: float) -> None:
    """Sleep between retries (a module-level function so tests can replace it)."""
    time.sleep(seconds)


@dataclass(frozen=True, slots=True)
class MergeMetrics:
    """What a write did to the target table.

    Attributes
    ----------
    source_rows : int | None
        Rows in the source DataFrame. ``scd2_merge`` always reports it; ``merge_into`` reports it exactly with
        ``count_source=True`` and otherwise from the commit history when the commit can be identified.
    inserted : int
        Rows (or, for SCD2, row versions) written as new.
    updated : int
        Existing rows changed (for SCD2, versions closed because the key changed).
    deleted : int
        Rows removed from the target (for SCD2, versions closed because the key left the source).
    unchanged : int | None
        Source rows that matched an existing row and needed no change; ``None`` when ``source_rows`` is unknown.
    operation : str
        Name of the pattern that ran.
    version : int | None
        Delta version created by the write, when the table history identified it.
    skipped : int
        Source rows left out on purpose (``scd2_merge(late_rows='skip')``).

    Examples
    --------
    >>> MergeMetrics(source_rows=3, inserted=1, updated=1, deleted=0, unchanged=1, operation='merge_into').unchanged
    1
    """

    source_rows: int | None
    inserted: int
    updated: int
    deleted: int
    unchanged: int | None
    operation: str
    version: int | None = None
    skipped: int = 0


def _target_name(target: str | TableName) -> TableName:
    return target if isinstance(target, TableName) else TableName.parse(target)


def _require_columns(frame_name: str, available: Sequence[str], needed: Sequence[str]) -> None:
    lowered = {c.lower() for c in available}
    missing = [c for c in needed if c.lower() not in lowered]
    if missing:
        raise ValueError(f'{frame_name} is missing columns {missing}; it has {sorted(available)}')


def _check_keys(label: str, keys: Sequence[str]) -> None:
    if isinstance(keys, str):
        raise ValueError(f'{label}= takes a list of column names, got the string {keys!r}; pass [{keys!r}]')
    if not keys:
        raise ValueError(f'{label}= needs at least one key column')


def _check_retries(retries: int) -> None:
    if isinstance(retries, bool) or not isinstance(retries, int) or retries < 0:
        raise ValueError(f'retries must be an integer >= 0, got {retries!r}')


def _with_retries[T](func: Callable[[], T], retries: int, *, description: str = 'Delta merge') -> T:
    """Run *func*, retrying Delta write conflicts up to *retries* times with exponential backoff."""
    policy = RetryPolicy(max_attempts=retries + 1, sleep=lambda seconds: _sleep(seconds))
    return retry_call(lambda _attempt: func(), policy=policy, description=description, is_retryable=is_delta_conflict)


def _execute(builder: Any) -> DataFrame:
    """Run a ``DeltaMergeBuilder`` (a module-level function so tests can intercept the commit)."""
    return builder.execute()


def _int(value: Any) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


def _optional_int(value: Any) -> int | None:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _merge_counts(result: DataFrame | None) -> tuple[int, int, int]:
    """Return ``(inserted, updated, deleted)`` from the DataFrame ``DeltaMergeBuilder.execute()`` returns."""
    row = result.first() if result is not None else None
    values = row.asDict() if row is not None else {}
    return (
        _int(values.get('num_inserted_rows')),
        _int(values.get('num_updated_rows')),
        _int(values.get('num_deleted_rows')),
    )


def _latest_version(spark: SparkSession, ident: str) -> int:
    """Return the current Delta version of the table *ident* (a quoted SQL identifier)."""
    return int(spark.sql(f'DESCRIBE HISTORY {ident} LIMIT 1').collect()[0]['version'])


_HISTORY_PAGE = 10


def _history_after(spark: SparkSession, ident: str, before: int) -> list[Any]:
    """Return the history rows of *ident* newer than version *before*, newest first.

    Each query reads one snapshot of the history. While a page holds only newer versions and fills its ``LIMIT``, the
    limit doubles, so commits made by other writers after *before* can never push a write out of the result.
    """
    limit = _HISTORY_PAGE
    while True:
        rows = spark.sql(f'DESCRIBE HISTORY {ident} LIMIT {limit}').collect()
        newer = [row for row in rows if int(row['version']) > before]
        if len(newer) < len(rows) or len(rows) < limit:
            return newer
        limit *= 2


def _commit_info(
    spark: SparkSession, ident: str, after_version: int, counts: tuple[int, int, int]
) -> tuple[int | None, dict[str, str]]:
    """Return the version and ``operationMetrics`` of the newest MERGE after *after_version* with these *counts*.

    Best effort: a MERGE that changes nothing may not commit, and a concurrent MERGE with the same counts cannot be
    told apart. Returns ``(None, {})`` when no commit matches or the history cannot be read.
    """
    try:
        rows = _history_after(spark, ident, after_version)
    except Exception as exc:  # the write succeeded; a history failure must not turn it into a failed Result
        logger.warning('Could not read the history of %s after a merge: %s', ident, exc)
        return None, {}
    for row in rows:
        if row['operation'] != 'MERGE':
            continue
        metrics = dict(row['operationMetrics'] or {})
        found = (
            _int(metrics.get('numTargetRowsInserted')),
            _int(metrics.get('numTargetRowsUpdated')),
            _int(metrics.get('numTargetRowsDeleted')),
        )
        if found == counts:
            return int(row['version']), metrics
    return None, {}


def _apply_counts(counts: NotebookRowCounts | _CountsProxy | None, metrics: MergeMetrics) -> None:
    if counts is None:
        return
    if metrics.source_rows is not None:
        counts.input += metrics.source_rows
    counts.inserted += metrics.inserted
    counts.updated += metrics.updated
    counts.deleted += metrics.deleted


def _is_multiple_match(exc: BaseException) -> bool:
    text = str(exc)
    return _MULTIPLE_MATCH in text or _MULTIPLE_MATCH_TEXT in text.lower()


def _as_of_timestamp(value: datetime | date | str) -> datetime:
    """Return *as_of* as a ``datetime``; an unparseable value raises instead of becoming NULL in Spark."""
    from datetime import date, datetime

    if isinstance(value, datetime):
        return value
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day)
    if isinstance(value, str):
        try:
            return datetime.fromisoformat(value.strip())
        except ValueError:
            pass
    raise ValueError(f'as_of must be a datetime, a date or an ISO date or timestamp string, got {value!r}')


def _with_checksum(df: DataFrame, cfg: MetadataConfig) -> DataFrame:
    return df if cfg.row_checksum in df.columns else hashing.with_row_hash(df, config=cfg)


def merge_into(
    spark: SparkSession,
    source: DataFrame,
    target: str | TableName,
    *,
    on: Sequence[str],
    when_matched: Literal['update_all', 'update_changed', 'ignore'] = 'update_changed',
    when_not_matched: Literal['insert_all', 'ignore'] = 'insert_all',
    when_not_matched_by_source: Literal['ignore', 'delete', 'soft_delete'] = 'ignore',
    evolve_schema: Literal['none', 'additive'] = 'none',
    retries: int = 3,
    count_source: bool = False,
    config: MetadataConfig | None = None,
    counts: NotebookRowCounts | _CountsProxy | None = COUNTS,
) -> Result[MergeMetrics]:
    """Upsert *source* into the Delta table *target* with one MERGE, so a load is repeatable and reports its counts.

    Parameters
    ----------
    spark : SparkSession
        Active session.
    source : DataFrame
        Incoming rows. Keys must be unique in the source: several source rows that match one target row fail with
        a duplicate-key error, and several new rows with the same key are all inserted.
    target : str | TableName
        Existing Delta table (``schema.table``, up to ``workspace.lakehouse.schema.table``, backtick-aware).
    on : Sequence[str]
        Key columns present in both frames, compared null-safe: a NULL key part matches a NULL, so a re-run
        updates the row it inserted before instead of inserting it again.
    when_matched : {'update_all', 'update_changed', 'ignore'}
        ``update_changed`` updates only rows whose ``config.row_checksum`` differs (the checksum is computed on the
        source when it is missing and must exist on the target).
    when_not_matched : {'insert_all', 'ignore'}
        What to do with source rows that have no match.
    when_not_matched_by_source : {'ignore', 'delete', 'soft_delete'}
        What to do with target rows absent from the source. Use ``delete``/``soft_delete`` only when the source is a
        full snapshot. ``soft_delete`` sets ``row_change_type`` to the delete code and ``row_is_current`` to the
        false flag on target rows that have those columns.
    evolve_schema : {'none', 'additive'}
        ``additive`` lets the merge add new source columns to the target (``DeltaMergeBuilder.withSchemaEvolution``).
    retries : int
        Retries after a Delta write conflict (append, delete-read, delete-delete or metadata change), with
        exponential backoff. Other errors are not retried.
    count_source : bool
        Count the source rows with an extra Spark job. Without it ``source_rows`` comes from the commit history and
        is ``None`` when the commit cannot be identified.
    config : MetadataConfig | None
        Naming conventions (default: the active config).
    counts : NotebookRowCounts | None
        Counts to add this write to (default: the shared ``COUNTS``); ``None`` leaves them alone.

    Returns
    -------
    Result[MergeMetrics]
        Failed (never raised) for invalid arguments, a missing table, duplicate source keys or a Delta error.

    Examples
    --------
    >>> res = merge_into(spark, df, 'silver.customers', on=['customer_id'])  # doctest: +SKIP
    >>> res.data.inserted, res.data.updated  # doctest: +SKIP
    (2, 0)
    """
    cfg = config if config is not None else active_config()

    def _run() -> MergeMetrics:
        from delta.tables import DeltaTable

        _check_keys('on', on)
        if when_matched not in ('update_all', 'update_changed', 'ignore'):
            raise ValueError(f'Unknown when_matched {when_matched!r}')
        if when_not_matched not in ('insert_all', 'ignore'):
            raise ValueError(f'Unknown when_not_matched {when_not_matched!r}')
        if when_not_matched_by_source not in ('ignore', 'delete', 'soft_delete'):
            raise ValueError(f'Unknown when_not_matched_by_source {when_not_matched_by_source!r}')
        if evolve_schema not in ('none', 'additive'):
            raise ValueError(f'Unknown evolve_schema {evolve_schema!r}')
        if when_matched == 'ignore' and when_not_matched == 'ignore' and when_not_matched_by_source == 'ignore':
            raise ValueError('merge_into has nothing to do: every when_* option is ignore')
        _check_retries(retries)
        ident = _target_name(target).sql

        table = DeltaTable.forName(spark, ident)
        target_columns = table.toDF().columns
        needs_checksum = when_matched == 'update_changed' or cfg.row_checksum in target_columns
        frame = _with_checksum(source, cfg) if needs_checksum else source
        _require_columns('source', frame.columns, on)
        _require_columns(ident, target_columns, on)
        if when_matched == 'update_changed':
            _require_columns(ident, target_columns, [cfg.row_checksum])

        assignments: dict[str, str | Column] = {}
        if when_not_matched_by_source == 'soft_delete':
            if cfg.row_change_type in target_columns:
                assignments[cfg.row_change_type] = F.lit(cfg.change_type_delete)
            if cfg.row_is_current in target_columns:
                assignments[cfg.row_is_current] = F.lit(cfg.current_flag_false)
            if not assignments:
                raise ValueError(f'soft_delete needs {cfg.row_change_type!r} or {cfg.row_is_current!r} on {ident}')

        source_rows = frame.count() if count_source else None
        # Null-safe, so a key with a NULL part matches its earlier row and a re-run stays idempotent.
        condition = ' AND '.join(f't.{quote_identifier(k)} <=> s.{quote_identifier(k)}' for k in on)

        def _write() -> tuple[int, int, int]:
            builder = DeltaTable.forName(spark, ident).alias('t').merge(frame.alias('s'), condition)
            if evolve_schema == 'additive':
                builder = builder.withSchemaEvolution()
            if when_matched == 'update_all':
                builder = builder.whenMatchedUpdateAll()
            elif when_matched == 'update_changed':
                changed = f'NOT (t.{quote_identifier(cfg.row_checksum)} <=> s.{quote_identifier(cfg.row_checksum)})'
                builder = builder.whenMatchedUpdateAll(condition=changed)
            if when_not_matched == 'insert_all':
                builder = builder.whenNotMatchedInsertAll()
            if when_not_matched_by_source == 'delete':
                builder = builder.whenNotMatchedBySourceDelete()
            elif when_not_matched_by_source == 'soft_delete':
                builder = builder.whenNotMatchedBySourceUpdate(set=assignments)
            try:
                return _merge_counts(_execute(builder))
            except Exception as exc:
                if _is_multiple_match(exc):
                    raise ValueError(
                        f'Duplicate keys in the source: more than one source row matched the same row of {ident} '
                        f'on {list(on)}. Reduce the source to one row per key first, for example with '
                        'patterns.deduplicate.'
                    ) from exc
                raise

        before = _latest_version(spark, ident)
        inserted, updated, deleted = _with_retries(_write, retries, description=f'merge_into {ident}')
        version, history = _commit_info(spark, ident, before, (inserted, updated, deleted))
        if source_rows is None:
            source_rows = _optional_int(history.get('numSourceRows'))
        # Delta counts soft-deleted target rows as updates; only updates of matched source rows reduce unchanged.
        matched_updated: int | None = updated
        if when_not_matched_by_source == 'soft_delete':
            matched_updated = _optional_int(history.get('numTargetRowsMatchedUpdated'))
        unchanged = None
        if source_rows is not None and matched_updated is not None:
            unchanged = max(source_rows - inserted - matched_updated, 0)
        metrics = MergeMetrics(
            source_rows=source_rows,
            inserted=inserted,
            updated=updated,
            deleted=deleted,
            unchanged=unchanged,
            operation='merge_into',
            version=version,
        )
        _apply_counts(counts, metrics)
        return metrics

    return Result.wrap(_run)


def _check_evolve(evolve_schema: str) -> None:
    if evolve_schema not in ('none', 'additive'):
        raise ValueError(f'Unknown evolve_schema {evolve_schema!r}')


def _commit_tag(spark: SparkSession, operation: str) -> tuple[str, str]:
    """Return a unique tag for this write and the ``userMetadata`` value that carries it.

    A ``userMetadata`` the session already sets is kept in front of the tag, because the write option replaces it.
    """
    tag = f'fabric_utils:{operation}:{uuid.uuid4().hex}'
    try:
        existing = spark.conf.get(_USER_METADATA_CONF, None)
    except Exception:  # pragma: no cover - a session without conf access
        existing = None
    if isinstance(existing, str) and existing:
        return tag, f'{existing} [{tag}]'
    return tag, tag


def _tagged_commit(
    spark: SparkSession, ident: str, before: int, tag: str
) -> tuple[bool | None, int | None, dict[str, str]]:
    """Find the commit after *before* whose ``userMetadata`` carries *tag*.

    Returns ``(committed, version, operationMetrics)``: ``committed`` is ``False`` when no commit carries the tag
    (Delta wrote nothing, for example an empty frame or a batch it had already applied) and ``None`` when the history
    cannot be read.
    """
    try:
        rows = _history_after(spark, ident, before)
    except Exception as exc:  # the write succeeded; a history failure must not turn it into a failed Result
        logger.warning('Could not read the history of %s after a write: %s', ident, exc)
        return None, None, {}
    for row in rows:
        if tag in str(row['userMetadata'] or ''):
            return True, int(row['version']), dict(row['operationMetrics'] or {})
    return False, None, {}


def _run_writer(writer: Any, ident: str) -> None:
    """Commit a write (a module-level function so tests can intercept it).

    *writer* is a ``DataFrameWriterV2`` for an append and a ``DataFrameWriter`` for an overwrite.
    """
    if hasattr(writer, 'saveAsTable'):
        writer.saveAsTable(ident)
    else:
        writer.append()


def append(
    spark: SparkSession,
    source: DataFrame,
    target: str | TableName,
    *,
    idempotency_key: str | None = None,
    batch_id: int | None = None,
    evolve_schema: Literal['none', 'additive'] = 'none',
    retries: int = 3,
    counts: NotebookRowCounts | _CountsProxy | None = COUNTS,
) -> Result[MergeMetrics]:
    """Append *source* to an existing Delta table, so a retried run of the same batch does not append it twice.

    A blind append never conflicts with other appends, so it is the cheapest write into bronze. Pass
    *idempotency_key* and *batch_id* together to make it repeatable: Delta records the pair (its ``txnAppId`` and
    ``txnVersion`` writer options) and skips any later append with the same key and a ``batch_id`` that is not
    higher. Use one key per pipeline and source, and a batch id that grows with every batch, for example the batch
    number or the epoch seconds of the window end.

    Parameters
    ----------
    spark : SparkSession
        Active session.
    source : DataFrame
        Rows to append. Columns of the table that *source* lacks are written as NULL.
    target : str | TableName
        Existing Delta table (one to four parts, backtick-aware); a missing table fails instead of being created.
    idempotency_key : str | None
        Application id of the batch (``txnAppId``).
    batch_id : int | None
        Batch number for that key (``txnVersion``), an integer >= 0.
    evolve_schema : {'none', 'additive'}
        ``additive`` adds new source columns to the table (``mergeSchema``).
    retries : int
        Retries after a Delta write conflict, with exponential backoff.
    counts : NotebookRowCounts | None
        Counts to add this write to (default: the shared ``COUNTS``); ``None`` leaves them alone.

    Returns
    -------
    Result[MergeMetrics]
        ``inserted`` and ``source_rows`` are the rows written, from the commit's ``numOutputRows``.
        ``metadata['committed']`` is ``False`` when Delta wrote nothing (an empty source, or a batch it had already
        applied for this key, which leaves ``source_rows`` ``None``), and ``None`` when the history could not be read.

    Examples
    --------
    >>> res = append(spark, batch, 'bronze.orders', idempotency_key='sales.orders', batch_id=42)  # doctest: +SKIP
    >>> res.data.inserted, res.metadata['committed']  # doctest: +SKIP
    (120, True)
    """

    def _run() -> Result[MergeMetrics]:
        _check_evolve(evolve_schema)
        _check_retries(retries)
        if (idempotency_key is None) != (batch_id is None):
            raise ValueError('idempotency_key and batch_id go together: pass both or neither')
        if idempotency_key is not None and (not isinstance(idempotency_key, str) or not idempotency_key):
            raise ValueError(f'idempotency_key must be a non-empty string, got {idempotency_key!r}')
        if batch_id is not None and (isinstance(batch_id, bool) or not isinstance(batch_id, int) or batch_id < 0):
            raise ValueError(f'batch_id must be an integer >= 0, got {batch_id!r}')
        ident = _target_name(target).sql
        tag, user_metadata = _commit_tag(spark, 'append')

        def _attempt() -> None:
            writer = source.writeTo(ident).option('userMetadata', user_metadata)
            if idempotency_key is not None:
                writer = writer.option('txnAppId', idempotency_key).option('txnVersion', str(batch_id))
            if evolve_schema == 'additive':
                writer = writer.option('mergeSchema', 'true')
            _run_writer(writer, ident)

        before = _latest_version(spark, ident)  # fails for a missing table; writeTo().append() never creates one
        _with_retries(_attempt, retries, description=f'append to {ident}')
        committed, version, history = _tagged_commit(spark, ident, before, tag)
        written = _int(history.get('numOutputRows')) if committed else 0
        source_rows: int | None = written
        if not committed and (committed is None or idempotency_key is not None):
            source_rows = None  # an already-applied batch and an empty one look the same in the history
        metrics = MergeMetrics(
            source_rows=source_rows,
            inserted=written,
            updated=0,
            deleted=0,
            unchanged=0 if source_rows is not None else None,
            operation='append',
            version=version,
        )
        if committed is False and idempotency_key is not None:
            logger.info(
                'append to %s wrote nothing: batch %s of %r was empty or already applied',
                ident,
                batch_id,
                idempotency_key,
            )
        _apply_counts(counts, metrics)
        return Result.ok(metrics, metadata={'committed': committed})

    try:
        return _run()
    except Exception as exc:
        return Result.from_exception(exc)


def overwrite(
    spark: SparkSession,
    source: DataFrame,
    target: str | TableName,
    *,
    replace_where: str | None = None,
    evolve_schema: Literal['none', 'additive'] = 'none',
    retries: int = 3,
    counts: NotebookRowCounts | _CountsProxy | None = COUNTS,
) -> Result[MergeMetrics]:
    """Replace the rows of an existing Delta table, or only the rows that match *replace_where*, in one commit.

    The table itself stays: its liquid clustering, properties and history are kept. The write is Delta's
    ``replaceWhere`` overwrite, with the predicate ``true`` when every row is replaced: an overwrite without a predicate
    (``saveAsTable`` in overwrite mode, ``INSERT OVERWRITE``, ``writeTo().overwrite(lit(True))``) resets the
    clustering columns on Delta 4.2. Readers see the old rows until the commit and the new ones after it, and a re-run
    with the same source gives the same table.

    *replace_where* is the explicit way to replace part of a table. ``init()`` turns on dynamic partition overwrite
    for the session (``spark.sql.sources.partitionOverwriteMode``), which replaces the partitions present in the
    source; this function sets the static mode for its write, so its result does not depend on the session or on how
    the table is partitioned.

    Parameters
    ----------
    spark : SparkSession
        Active session.
    source : DataFrame
        The new rows. With *replace_where*, Delta fails the write when a source row does not match the predicate.
    target : str | TableName
        Existing Delta table (one to four parts, backtick-aware).
    replace_where : str | None
        Rows to replace, as a SQL predicate (``"order_date >= '2026-11-01'"``). ``None`` replaces every row.
    evolve_schema : {'none', 'additive'}
        ``additive`` adds new source columns to the table (``mergeSchema``).
    retries : int
        Retries after a Delta write conflict, with exponential backoff.
    counts : NotebookRowCounts | None
        Counts to add this write to (default: the shared ``COUNTS``); ``None`` leaves them alone.

    Returns
    -------
    Result[MergeMetrics]
        ``inserted`` (and ``source_rows``) are the new rows: the commit's ``numOutputRows`` less ``numCopiedRows``, the
        rows outside the predicate that Delta rewrote from the same files. ``deleted`` is its ``numDeletedRows``. ``metadata['committed']`` is ``False`` when Delta wrote
        nothing and ``None`` when the history could not be read.

    Examples
    --------
    >>> res = overwrite(spark, november, 'gold.sales', replace_where="sale_month = '2026-11'")  # doctest: +SKIP
    >>> res.data.inserted, res.data.deleted  # doctest: +SKIP
    (1200, 1150)
    """

    def _run() -> Result[MergeMetrics]:
        _check_evolve(evolve_schema)
        _check_retries(retries)
        if replace_where is not None and (not isinstance(replace_where, str) or not replace_where.strip()):
            raise ValueError(
                f'replace_where must be a non-empty SQL predicate, or None to replace every row; got {replace_where!r}'
            )
        ident = _target_name(target).sql
        tag, user_metadata = _commit_tag(spark, 'overwrite')

        def _attempt() -> None:
            writer = (
                source.write.format('delta')
                .mode('overwrite')
                .option('replaceWhere', replace_where if replace_where is not None else 'true')
                .option('partitionOverwriteMode', 'static')
                .option('userMetadata', user_metadata)
            )
            if evolve_schema == 'additive':
                writer = writer.option('mergeSchema', 'true')
            _run_writer(writer, ident)

        # Reading the history first also fails for a missing table, before saveAsTable could create one.
        before = _latest_version(spark, ident)
        _with_retries(_attempt, retries, description=f'overwrite of {ident}')
        committed, version, history = _tagged_commit(spark, ident, before, tag)
        written = max(_int(history.get('numOutputRows')) - _int(history.get('numCopiedRows')), 0)
        metrics = MergeMetrics(
            source_rows=written if committed is not None else None,
            inserted=written,
            updated=0,
            deleted=_int(history.get('numDeletedRows')),
            unchanged=0 if committed is not None else None,
            operation='overwrite',
            version=version,
        )
        _apply_counts(counts, metrics)
        return Result.ok(metrics, metadata={'committed': committed})

    try:
        return _run()
    except Exception as exc:
        return Result.from_exception(exc)


def scd1_upsert(
    spark: SparkSession,
    source: DataFrame,
    target: str | TableName,
    *,
    keys: Sequence[str],
    retries: int = 3,
    count_source: bool = False,
    config: MetadataConfig | None = None,
    counts: NotebookRowCounts | _CountsProxy | None = COUNTS,
) -> Result[MergeMetrics]:
    """Keep only the latest values per key (slowly changing dimension type 1): insert new keys, update changed rows.

    A shortcut for :func:`merge_into` with ``update_changed`` and ``insert_all``; history is not kept.
    *keys* are the columns that identify a row (``on`` in :func:`merge_into`); the other parameters have the
    meaning they have there.

    Examples
    --------
    >>> res = scd1_upsert(spark, df, 'silver.customers', keys=['customer_id'])  # doctest: +SKIP
    >>> res.success  # doctest: +SKIP
    True
    """
    result = merge_into(
        spark,
        source,
        target,
        on=keys,
        when_matched='update_changed',
        when_not_matched='insert_all',
        retries=retries,
        count_source=count_source,
        config=config,
        counts=counts,
    )
    if result.data is not None:
        result.data = replace(result.data, operation='scd1_upsert')
    return result


def append_dedup(
    spark: SparkSession,
    source: DataFrame,
    target: str | TableName,
    *,
    keys: Sequence[str],
    order_by: Sequence[str] | None = None,
    retries: int = 3,
    count_source: bool = False,
    config: MetadataConfig | None = None,
    counts: NotebookRowCounts | _CountsProxy | None = COUNTS,
) -> Result[MergeMetrics]:
    """Append only rows whose key is not in the target yet, so a re-run never duplicates data.

    Duplicate keys inside *source* are reduced to one row first: the row with the highest *order_by* values
    (descending), or an arbitrary one when *order_by* is not given. Existing target rows are never touched.
    ``source_rows`` counts the rows after that reduction. *keys* are the columns that identify a row (``on`` in
    :func:`merge_into`); the other parameters have the meaning they have there.

    Examples
    --------
    >>> res = append_dedup(spark, df, 'bronze.events', keys=['event_id'], order_by=['ingested_at'])  # doctest: +SKIP
    >>> res.data.inserted  # doctest: +SKIP
    3
    """
    cfg = config if config is not None else active_config()

    def _prepare() -> DataFrame:
        _check_keys('keys', keys)
        _require_columns('source', source.columns, [*keys, *(order_by or ())])
        if not order_by:
            return source.dropDuplicates(list(keys))
        from pyspark.sql.window import Window

        window = Window.partitionBy(*[F.col(quote_identifier(k)) for k in keys]).orderBy(
            *[F.col(quote_identifier(c)).desc() for c in order_by]
        )
        rn = '__append_dedup_rn'
        return source.withColumn(rn, F.row_number().over(window)).filter(F.col(rn) == 1).drop(rn)

    prepared = Result.wrap(_prepare)
    if not prepared.success or prepared.data is None:
        return Result.failed(prepared.error_message or 'append_dedup failed', exception=prepared.exception)
    result = merge_into(
        spark,
        prepared.data,
        target,
        on=keys,
        when_matched='ignore',
        when_not_matched='insert_all',
        retries=retries,
        count_source=count_source,
        config=cfg,
        counts=counts,
    )
    if result.data is not None:
        result.data = replace(result.data, operation='append_dedup')
    return result


def scd2_merge(
    spark: SparkSession,
    source: DataFrame,
    target: str | TableName,
    *,
    keys: Sequence[str],
    effective_from: str,
    delete_mode: Literal['ignore', 'close'] = 'ignore',
    late_rows: Literal['fail', 'skip'] = 'fail',
    as_of: datetime | date | str | None = None,
    retries: int = 3,
    config: MetadataConfig | None = None,
    counts: NotebookRowCounts | _CountsProxy | None = COUNTS,
) -> Result[MergeMetrics]:
    """Keep full history per key (slowly changing dimension type 2) with one MERGE.

    A changed row closes the current version (``row_effective_end_ts`` = the new row's effective time,
    ``row_is_current`` = the false flag) and inserts a new current version. New keys are inserted. Running the same
    source again changes nothing, because only a different ``row_checksum`` creates a version.

    The target needs ``row_checksum``, ``row_is_current``, ``row_effective_start_ts`` and ``row_effective_end_ts``;
    ``row_change_type``, ``row_business_key`` and ``row_surrogate_key`` are filled when the target has them.

    Before writing, one Spark job checks the source against the current versions: *keys* must be unique and
    non-NULL, every row needs an ``effective_from`` value (and a non-NULL ``row_checksum`` when the source brings
    its own), and a changed row must be newer than the current version of its key.
    The same job counts the source rows.

    Parameters
    ----------
    spark : SparkSession
        Active session.
    source : DataFrame
        Incoming rows (attributes plus keys). The checksum is computed when it is missing.
    target : str | TableName
        Existing Delta table (one to four parts, backtick-aware).
    keys : Sequence[str]
        Natural key columns.
    effective_from : str
        Source column holding the time each row became valid.
    delete_mode : {'ignore', 'close'}
        ``close`` ends current target versions whose key is missing from *source* (only valid when *source* is a
        full snapshot); the closed version gets the delete change type and an end time of *as_of*.
    late_rows : {'fail', 'skip'}
        What to do with a changed row whose ``effective_from`` is not after the start of the current version of its
        key (closing would end a version at or before its start), and with a ``delete_mode='close'`` key whose
        *as_of* is not after that start. ``fail`` (the default) returns a failed ``Result`` and writes nothing;
        ``skip`` leaves those rows out and reports them in ``MergeMetrics.skipped``.
    as_of : datetime | date | str | None
        End time for versions closed by ``delete_mode='close'`` (default: the current timestamp of the merge). A
        string must be an ISO date or timestamp; anything else fails before Spark is touched.
    retries : int
        Retries after a Delta write conflict; each attempt re-reads the current versions.
    config : MetadataConfig | None
        Naming conventions (default: the active config).
    counts : NotebookRowCounts | None
        Counts to add this write to; ``None`` leaves them alone.

    Returns
    -------
    Result[MergeMetrics]
        ``inserted`` counts new versions written, ``updated`` versions closed by a change and ``deleted`` versions
        closed by ``delete_mode='close'``.

    Examples
    --------
    >>> res = scd2_merge(spark, df, 'silver.dim_customer', keys=['customer_id'], effective_from='valid_from')  # doctest: +SKIP
    >>> res.data.inserted  # doctest: +SKIP
    2
    """
    cfg = config if config is not None else active_config()

    def _run() -> MergeMetrics:
        from delta.tables import DeltaTable

        _check_keys('keys', keys)
        if delete_mode not in ('ignore', 'close'):
            raise ValueError(f'Unknown delete_mode {delete_mode!r}')
        if late_rows not in ('fail', 'skip'):
            raise ValueError(f'Unknown late_rows {late_rows!r}')
        if as_of is not None and delete_mode != 'close':
            raise ValueError("as_of only applies to delete_mode='close'")
        if as_of is not None:
            _as_of_timestamp(as_of)
        _check_retries(retries)
        ident = _target_name(target).sql
        _require_columns('source', source.columns, [*keys, effective_from])

        frame = _with_checksum(source, cfg)
        target_columns = DeltaTable.forName(spark, ident).toDF().columns
        _require_columns(
            ident,
            target_columns,
            [*keys, cfg.row_checksum, cfg.row_is_current, cfg.row_effective_start_ts, cfg.row_effective_end_ts],
        )
        if cfg.row_business_key in target_columns and cfg.row_business_key not in frame.columns:
            frame = hashing.with_business_key(frame, list(keys), config=cfg)
        if cfg.row_surrogate_key in target_columns and cfg.row_business_key not in frame.columns:
            raise ValueError(f'{ident} has {cfg.row_surrogate_key!r} but no {cfg.row_business_key!r} could be derived')
        eff = '__scd2_effective'
        frame = frame.withColumn(eff, F.col(quote_identifier(effective_from)).cast('timestamp'))
        frame_columns = frame.columns

        close_set: dict[str, str | Column] = {
            cfg.row_effective_end_ts: F.col(f's.{quote_identifier(eff)}'),
            cfg.row_is_current: F.lit(cfg.current_flag_false),
        }
        delete_set = dict(close_set)
        if cfg.row_change_type in target_columns:
            delete_set[cfg.row_change_type] = F.lit(cfg.change_type_delete)

        values: dict[str, str | Column] = {}
        for column in target_columns:
            if column in (cfg.row_effective_start_ts, cfg.row_effective_end_ts, cfg.row_is_current):
                continue
            if column == cfg.row_change_type:
                values[column] = F.col('s.__scd2_change_type')
            elif column == cfg.row_surrogate_key:
                values[column] = hashing.surrogate_key_expr(
                    F.col(f's.{quote_identifier(cfg.row_business_key)}'), F.col(f's.{quote_identifier(eff)}'), cfg
                )
            elif column in frame_columns:
                values[column] = F.col(f's.{quote_identifier(column)}')
        values[cfg.row_effective_start_ts] = F.col(f's.{quote_identifier(eff)}')
        values[cfg.row_effective_end_ts] = F.lit(cfg.end_of_time).cast('timestamp')
        values[cfg.row_is_current] = F.lit(cfg.current_flag_true)

        # Insert rows carry NULL match keys and must never match a target row, whatever its keys hold.
        key_match = ' AND '.join(f't.{quote_identifier(k)} = s.`__scd2_mk_{i}`' for i, k in enumerate(keys))
        condition = (
            "s.__scd2_action <> 'insert' AND "
            f't.{quote_identifier(cfg.row_is_current)} = {sql_string_literal(cfg.current_flag_true)} AND ({key_match})'
        )
        close_end = F.current_timestamp() if as_of is None else F.lit(_as_of_timestamp(as_of))

        def _attempt() -> MergeMetrics:
            # Built per attempt, so a retry after a conflict compares against the versions the other writer left.
            table = DeltaTable.forName(spark, ident)
            current = (
                table.toDF()
                .filter(F.col(quote_identifier(cfg.row_is_current)) == F.lit(cfg.current_flag_true))
                .select(
                    *[F.col(quote_identifier(k)) for k in keys],
                    F.col(quote_identifier(cfg.row_checksum)).alias('__scd2_current_checksum'),
                    F.col(quote_identifier(cfg.row_effective_start_ts)).alias('__scd2_current_start'),
                    F.lit(True).alias('__scd2_exists'),
                )
            )
            joined = frame.join(current, on=list(keys), how='left')
            # A marker, not the checksum: a current version with a NULL checksum still exists.
            exists = F.col('__scd2_exists').isNotNull()
            changed = exists & ~F.col(quote_identifier(cfg.row_checksum)).eqNullSafe(F.col('__scd2_current_checksum'))
            late = changed & F.coalesce(F.col(eff) <= F.col('__scd2_current_start'), F.lit(False))
            null_key = F.lit(False)
            for k in keys:
                null_key = null_key | F.col(quote_identifier(k)).isNull()

            check = (
                joined.groupBy(*[F.col(quote_identifier(k)) for k in keys])
                .agg(
                    F.count(F.lit(1)).alias('n'),
                    F.sum(late.cast('int')).alias('late'),
                    F.sum(F.col(eff).isNull().cast('int')).alias('null_eff'),
                    F.sum(null_key.cast('int')).alias('null_key'),
                    F.sum(F.col(quote_identifier(cfg.row_checksum)).isNull().cast('int')).alias('null_checksum'),
                )
                .agg(
                    F.sum('n').alias('rows'),
                    F.sum(F.when(F.col('n') > 1, 1).otherwise(0)).alias('duplicates'),
                    F.sum('late').alias('late'),
                    F.sum('null_eff').alias('null_eff'),
                    F.sum('null_key').alias('null_key'),
                    F.sum('null_checksum').alias('null_checksum'),
                )
                .first()
            )
            source_rows = _int(check['rows']) if check is not None else 0
            duplicates = _int(check['duplicates']) if check is not None else 0
            late_count = _int(check['late']) if check is not None else 0
            null_eff = _int(check['null_eff']) if check is not None else 0
            null_keys = _int(check['null_key']) if check is not None else 0
            null_checksums = _int(check['null_checksum']) if check is not None else 0
            if null_keys:
                raise ValueError(f'{null_keys} source row(s) have a NULL in a key column {list(keys)}')
            if duplicates:
                raise ValueError(
                    f'Duplicate keys in the source: {duplicates} value(s) of {list(keys)} occur more than once. '
                    'scd2_merge needs one row per key; reduce the source first, for example with patterns.deduplicate.'
                )
            if null_eff:
                raise ValueError(f'{null_eff} source row(s) have a NULL {effective_from!r} (or one that is not a time)')
            if null_checksums:
                raise ValueError(
                    f'{null_checksums} source row(s) have a NULL {cfg.row_checksum!r}; drop the column so scd2_merge '
                    'computes it, or fill it'
                )
            if late_count and late_rows == 'fail':
                raise ValueError(
                    f'{late_count} source row(s) are not newer than the current version of their key '
                    f'({effective_from!r} <= {cfg.row_effective_start_ts!r}); closing would end a version before it '
                    "starts. Pass late_rows='skip' to leave them out."
                )

            todo = joined.filter(~exists | changed)
            if late_rows == 'skip':
                todo = todo.filter(~late)
            change_type = F.when(exists, F.lit(cfg.change_type_update)).otherwise(F.lit(cfg.change_type_insert))
            inserts = todo.select(
                *[F.col(quote_identifier(c)) for c in frame_columns],
                F.lit('insert').alias('__scd2_action'),
                change_type.alias('__scd2_change_type'),
                *[F.lit(None).cast(frame.schema[k].dataType).alias(f'__scd2_mk_{i}') for i, k in enumerate(keys)],
            )
            closes = todo.filter(changed).select(
                *[F.col(quote_identifier(k)).alias(f'__scd2_mk_{i}') for i, k in enumerate(keys)],
                F.col(eff),
                F.lit('close').alias('__scd2_action'),
            )
            staged = inserts.unionByName(closes, allowMissingColumns=True)

            skipped_source = late_count if late_rows == 'skip' else 0
            skipped = skipped_source
            closed_by_delete = 0
            if delete_mode == 'close':
                vanished = current.join(
                    frame.select(*[F.col(quote_identifier(k)) for k in keys]), on=list(keys), how='left_anti'
                )
                vanished = vanished.withColumn(eff, close_end)
                late_delete = F.coalesce(F.col(eff) <= F.col('__scd2_current_start'), F.lit(False))
                gone = vanished.agg(F.count(F.lit(1)).alias('n'), F.sum(late_delete.cast('int')).alias('late')).first()
                gone_rows = _int(gone['n']) if gone is not None else 0
                gone_late = _int(gone['late']) if gone is not None else 0
                if gone_late and late_rows == 'fail':
                    raise ValueError(
                        f'{gone_late} current version(s) would be closed at or before their start by '
                        "delete_mode='close'; pass a later as_of= or late_rows='skip'."
                    )
                if late_rows == 'skip':
                    vanished = vanished.filter(~late_delete)
                    skipped += gone_late
                closed_by_delete = gone_rows - (gone_late if late_rows == 'skip' else 0)
                deletes = vanished.select(
                    *[F.col(quote_identifier(k)).alias(f'__scd2_mk_{i}') for i, k in enumerate(keys)],
                    F.col(eff),
                    F.lit('delete').alias('__scd2_action'),
                )
                staged = staged.unionByName(deletes, allowMissingColumns=True)

            builder = (
                table.alias('t')
                .merge(staged.alias('s'), condition)
                .whenMatchedUpdate(condition="s.__scd2_action = 'close'", set=close_set)
                .whenMatchedUpdate(condition="s.__scd2_action = 'delete'", set=delete_set)
                .whenNotMatchedInsert(condition="s.__scd2_action = 'insert'", values=values)
            )
            inserted, updated, _ = _merge_counts(_execute(builder))
            return MergeMetrics(
                source_rows=source_rows,
                inserted=inserted,
                updated=max(updated - closed_by_delete, 0),
                deleted=closed_by_delete,
                unchanged=max(source_rows - inserted - skipped_source, 0),  # skipped closes are not source rows
                operation='scd2_merge',
                skipped=skipped,
            )

        before = _latest_version(spark, ident)
        metrics = _with_retries(_attempt, retries, description=f'scd2_merge {ident}')
        version, _ = _commit_info(spark, ident, before, (metrics.inserted, metrics.updated + metrics.deleted, 0))
        metrics = replace(metrics, version=version)
        _apply_counts(counts, metrics)
        return metrics

    return Result.wrap(_run)

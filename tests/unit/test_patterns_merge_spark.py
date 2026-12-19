"""Spark tests for the Delta write patterns in fabric_utils.patterns.merge."""

from __future__ import annotations

import uuid

import pytest

from fabric_utils.metadata_conventions import DEFAULT_CONFIG as CFG
from fabric_utils.nb_contract import NotebookRowCounts
from fabric_utils.patterns import merge as m

pytestmark = pytest.mark.spark

# A new name per run: in Fabric the session is the notebook's lakehouse, and the teardown drops the schema with
# CASCADE, so it must never be one that already exists.
SCHEMA = f'merge_test_{uuid.uuid4().hex[:12]}'


@pytest.fixture()
def db(spark_session):
    spark_session.sql(f'CREATE DATABASE {SCHEMA}')
    yield spark_session
    spark_session.sql(f'DROP DATABASE IF EXISTS {SCHEMA} CASCADE')


def _plain_target(spark, name='t'):
    full = f'{SCHEMA}.{name}'
    spark.sql(f'CREATE TABLE {full} (id INT, name STRING, {CFG.row_checksum} STRING) USING DELTA')
    return full


def _rows(spark, table, cols):
    return sorted(tuple(r) for r in spark.table(table).select(*cols).collect())


def _frame(spark, rows):
    return spark.createDataFrame(rows, 'id int, name string')


def test_merge_into_inserts_updates_and_reports(db):
    target = _plain_target(db)
    counts = NotebookRowCounts()
    first = m.merge_into(db, _frame(db, [(1, 'a'), (2, 'b')]), target, on=['id'], counts=counts)
    assert first.success, first.error_message
    # source_rows comes from the commit history here (count_source=False).
    assert (first.data.source_rows, first.data.inserted, first.data.updated) == (2, 2, 0)
    history = db.sql(f'DESCRIBE HISTORY {target}').filter("operation = 'MERGE'").first()
    assert first.data.version == history['version']  # auto compaction may commit after it
    assert (counts.input, counts.inserted) == (2, 2)

    second = m.merge_into(db, _frame(db, [(1, 'a'), (2, 'B'), (3, 'c')]), target, on=['id'], counts=counts)
    assert second.success, second.error_message
    assert (second.data.inserted, second.data.updated, second.data.unchanged) == (1, 1, 1)
    assert _rows(db, target, ['id', 'name']) == [(1, 'a'), (2, 'B'), (3, 'c')]
    assert counts.inserted == 3 and counts.updated == 1


def test_update_changed_skips_identical_rows(db):
    target = _plain_target(db)
    m.merge_into(db, _frame(db, [(1, 'a')]), target, on=['id'], counts=None)
    res = m.merge_into(db, _frame(db, [(1, 'a')]), target, on=['id'], counts=None)
    assert res.data.updated == 0 and res.data.inserted == 0


def test_when_matched_ignore_leaves_existing_rows(db):
    target = _plain_target(db)
    m.merge_into(db, _frame(db, [(1, 'a')]), target, on=['id'], counts=None)
    res = m.merge_into(db, _frame(db, [(1, 'x'), (2, 'y')]), target, on=['id'], when_matched='ignore', counts=None)
    assert res.success, res.error_message
    assert _rows(db, target, ['id', 'name']) == [(1, 'a'), (2, 'y')]


def test_all_ignore_is_a_failed_result(db):
    target = _plain_target(db)
    res = m.merge_into(
        db, _frame(db, [(1, 'x')]), target, on=['id'], when_matched='ignore', when_not_matched='ignore', counts=None
    )
    assert not res.success
    assert 'nothing to do' in res.error_message


def test_not_matched_by_source_delete(db):
    target = _plain_target(db)
    m.merge_into(db, _frame(db, [(1, 'a'), (2, 'b')]), target, on=['id'], counts=None)
    res = m.merge_into(db, _frame(db, [(1, 'a')]), target, on=['id'], when_not_matched_by_source='delete', counts=None)
    assert res.success, res.error_message
    assert res.data.deleted == 1
    assert _rows(db, target, ['id']) == [(1,)]


def test_soft_delete_marks_rows(db):
    full = f'{SCHEMA}.soft'
    db.sql(
        f'CREATE TABLE {full} (id INT, name STRING, {CFG.row_checksum} STRING, '
        f'{CFG.row_is_current} STRING, {CFG.row_change_type} STRING) USING DELTA'
    )
    db.sql(f"INSERT INTO {full} VALUES (1,'a','x','Y','I'), (2,'b','y','Y','I')")
    res = m.merge_into(
        db,
        _frame(db, [(1, 'a')]),
        full,
        on=['id'],
        when_matched='ignore',
        when_not_matched='ignore',
        when_not_matched_by_source='soft_delete',
        counts=None,
    )
    assert res.success, res.error_message
    assert _rows(db, full, ['id', CFG.row_is_current, CFG.row_change_type]) == [
        (1, 'Y', 'I'),
        (2, CFG.current_flag_false, CFG.change_type_delete),
    ]


def test_additive_schema_evolution(db):
    target = _plain_target(db)
    m.merge_into(db, _frame(db, [(1, 'a')]), target, on=['id'], counts=None)
    wider = db.createDataFrame([(1, 'a2', 'x')], 'id int, name string, extra string')
    res = m.merge_into(db, wider, target, on=['id'], evolve_schema='additive', counts=None)
    assert res.success, res.error_message
    assert 'extra' in db.table(target).columns


def test_missing_key_column_is_a_failed_result(db):
    target = _plain_target(db)
    res = m.merge_into(db, _frame(db, [(1, 'a')]), target, on=['nope'], counts=None)
    assert not res.success
    assert 'nope' in res.error_message


def test_missing_table_is_a_failed_result(db):
    res = m.merge_into(db, _frame(db, [(1, 'a')]), f'{SCHEMA}.does_not_exist', on=['id'], counts=None)
    assert not res.success


def test_scd1_upsert_reports_its_operation(db):
    target = _plain_target(db)
    res = m.scd1_upsert(db, _frame(db, [(1, 'a')]), target, keys=['id'], counts=None)
    assert res.data.operation == 'scd1_upsert'
    assert res.data.inserted == 1


def test_append_dedup_keeps_best_row_per_key_and_never_touches_existing(db):
    full = f'{SCHEMA}.events'
    db.sql(f'CREATE TABLE {full} (id INT, name STRING, seq INT) USING DELTA')
    db.sql(f"INSERT INTO {full} VALUES (1, 'kept', 1)")
    src = db.createDataFrame([(5, 'old', 1), (5, 'new', 2), (1, 'ignored', 9)], 'id int, name string, seq int')
    res = m.append_dedup(db, src, full, keys=['id'], order_by=['seq'], counts=None)
    assert res.success, res.error_message
    assert res.data.operation == 'append_dedup'
    assert _rows(db, full, ['id', 'name', 'seq']) == [(1, 'kept', 1), (5, 'new', 2)]
    again = m.append_dedup(db, src, full, keys=['id'], order_by=['seq'], counts=None)
    assert again.data.inserted == 0


# ── SCD2 ──────────────────────────────────────────────────────────────────


def _scd2_target(spark, name='dim'):
    full = f'{SCHEMA}.{name}'
    spark.sql(
        f'CREATE TABLE {full} (id INT, city STRING, valid_from STRING, {CFG.row_business_key} STRING, '
        f'{CFG.row_surrogate_key} STRING, {CFG.row_checksum} STRING, {CFG.row_is_current} STRING, '
        f'{CFG.row_effective_start_ts} TIMESTAMP, {CFG.row_effective_end_ts} TIMESTAMP, '
        f'{CFG.row_change_type} STRING) USING DELTA'
    )
    return full


def _src(spark, rows):
    return spark.createDataFrame(rows, 'id int, city string, valid_from string')


def _versions(spark, table):
    return sorted(
        tuple(r) for r in spark.table(table).select('id', 'city', CFG.row_is_current, CFG.row_change_type).collect()
    )


def test_scd2_three_runs_are_idempotent(db):
    target = _scd2_target(db)
    src = _src(db, [(1, 'Oslo', '2024-01-01 00:00:00'), (2, 'Rome', '2024-01-01 00:00:00')])
    for _ in range(3):
        res = m.scd2_merge(db, src, target, keys=['id'], effective_from='valid_from', counts=None)
        assert res.success, res.error_message
    rows = db.table(target)
    assert rows.count() == 2
    assert rows.filter(f"{CFG.row_is_current} = 'Y'").count() == 2
    assert res.data.inserted == 0 and res.data.updated == 0


def test_scd2_changed_attribute_closes_and_inserts(db):
    target = _scd2_target(db)
    m.scd2_merge(
        db,
        _src(db, [(1, 'Oslo', '2024-01-01 00:00:00')]),
        target,
        keys=['id'],
        effective_from='valid_from',
        counts=None,
    )
    res = m.scd2_merge(
        db,
        _src(db, [(1, 'Bergen', '2024-06-01 00:00:00')]),
        target,
        keys=['id'],
        effective_from='valid_from',
        counts=None,
    )
    assert res.success, res.error_message
    assert (res.data.inserted, res.data.updated) == (1, 1)
    assert _versions(db, target) == [
        (1, 'Bergen', 'Y', CFG.change_type_update),
        (1, 'Oslo', 'N', CFG.change_type_insert),
    ]
    old = db.table(target).filter("city = 'Oslo'").first()
    assert str(old[CFG.row_effective_end_ts]).startswith('2024-06-01')
    new = db.table(target).filter("city = 'Bergen'").first()
    assert str(new[CFG.row_effective_end_ts]).startswith('9999-12-31')
    assert new[CFG.row_surrogate_key] and new[CFG.row_surrogate_key] != old[CFG.row_surrogate_key]
    assert new[CFG.row_business_key] == old[CFG.row_business_key]


def test_scd2_delete_mode_close(db):
    target = _scd2_target(db)
    both = _src(db, [(1, 'Oslo', '2024-01-01 00:00:00'), (2, 'Rome', '2024-01-01 00:00:00')])
    m.scd2_merge(db, both, target, keys=['id'], effective_from='valid_from', counts=None)
    res = m.scd2_merge(
        db,
        _src(db, [(1, 'Oslo', '2024-01-01 00:00:00')]),
        target,
        keys=['id'],
        effective_from='valid_from',
        delete_mode='close',
        counts=None,
    )
    assert res.success, res.error_message
    assert _versions(db, target) == [
        (1, 'Oslo', 'Y', CFG.change_type_insert),
        (2, 'Rome', 'N', CFG.change_type_delete),
    ]


def test_scd2_delete_mode_ignore_keeps_missing_keys(db):
    target = _scd2_target(db)
    m.scd2_merge(
        db,
        _src(db, [(1, 'Oslo', '2024-01-01 00:00:00'), (2, 'Rome', '2024-01-01 00:00:00')]),
        target,
        keys=['id'],
        effective_from='valid_from',
        counts=None,
    )
    m.scd2_merge(
        db,
        _src(db, [(1, 'Oslo', '2024-01-01 00:00:00')]),
        target,
        keys=['id'],
        effective_from='valid_from',
        counts=None,
    )
    assert db.table(target).filter(f"{CFG.row_is_current} = 'Y'").count() == 2


def test_scd2_updates_shared_counts(db):
    target = _scd2_target(db)
    counts = NotebookRowCounts()
    m.scd2_merge(
        db,
        _src(db, [(1, 'Oslo', '2024-01-01 00:00:00')]),
        target,
        keys=['id'],
        effective_from='valid_from',
        counts=counts,
    )
    assert (counts.input, counts.inserted, counts.updated) == (1, 1, 0)


def test_scd2_requires_audit_columns_on_target(db):
    target = _plain_target(db)
    res = m.scd2_merge(
        db, _src(db, [(1, 'x', '2024-01-01 00:00:00')]), target, keys=['id'], effective_from='valid_from', counts=None
    )
    assert not res.success
    assert CFG.row_is_current in res.error_message


def test_scd2_delete_mode_close_reports_deleted_not_updated(db):
    target = _scd2_target(db)
    both = _src(db, [(1, 'Oslo', '2024-01-01 00:00:00'), (2, 'Rome', '2024-01-01 00:00:00')])
    m.scd2_merge(db, both, target, keys=['id'], effective_from='valid_from', counts=None)
    res = m.scd2_merge(
        db,
        _src(db, [(1, 'Bergen', '2024-06-01 00:00:00')]),
        target,
        keys=['id'],
        effective_from='valid_from',
        delete_mode='close',
        as_of='2024-07-01 00:00:00',
        counts=None,
    )
    assert res.success, res.error_message
    assert (res.data.inserted, res.data.updated, res.data.deleted, res.data.source_rows) == (1, 1, 1, 1)
    rome = db.table(target).filter("city = 'Rome'").first()
    assert str(rome[CFG.row_effective_end_ts]).startswith('2024-07-01')


# ── Metrics, retries, names and source checks ──


def test_metrics_come_from_the_merge_not_the_history(db, monkeypatch):
    """Regression: inserted and updated must not depend on ``DESCRIBE HISTORY``."""
    target = _plain_target(db)
    m.merge_into(db, _frame(db, [(1, 'a'), (2, 'b')]), target, on=['id'], counts=None)
    monkeypatch.setattr(m, '_commit_info', lambda *a, **k: (None, {}))
    res = m.merge_into(db, _frame(db, [(2, 'B'), (3, 'c')]), target, on=['id'], counts=None)
    assert res.success, res.error_message
    assert (res.data.inserted, res.data.updated, res.data.deleted) == (1, 1, 0)
    assert (res.data.version, res.data.source_rows, res.data.unchanged) == (None, None, None)
    exact = m.merge_into(db, _frame(db, [(3, 'c'), (4, 'd')]), target, on=['id'], count_source=True, counts=None)
    assert (exact.data.source_rows, exact.data.inserted, exact.data.unchanged) == (2, 1, 1)


def test_merge_into_reports_duplicate_source_keys(db):
    target = _plain_target(db)
    m.merge_into(db, _frame(db, [(1, 'a')]), target, on=['id'], counts=None)
    res = m.merge_into(db, _frame(db, [(1, 'x'), (1, 'y')]), target, on=['id'], counts=None)
    assert not res.success
    assert 'Duplicate keys in the source' in res.error_message


def test_backtick_quoted_target_and_table_name(db):
    """Regression: table names reached SQL text unquoted (``DESCRIBE HISTORY {target}``).

    The local session catalog accepts only letters, digits and ``_`` in names, so a dot inside a part is covered by
    the unit tests (``test_patterns_merge.py``); here the quoted forms run against Delta.
    """
    from fabric_utils.lakehouse.catalog import TableName

    target = _plain_target(db, 'quoted')
    res = m.merge_into(db, _frame(db, [(1, 'a')]), f'`{SCHEMA}`.`quoted`', on=['id'], counts=None)
    assert res.success, res.error_message
    assert res.data.inserted == 1 and res.data.version is not None
    name = TableName(None, None, SCHEMA, 'quoted')
    again = m.scd1_upsert(db, _frame(db, [(1, 'b')]), name, keys=['id'], counts=None)
    assert again.success, again.error_message
    assert _rows(db, target, ['id', 'name']) == [(1, 'b')]


def test_scd2_current_flag_with_a_quote_is_matched(db):
    """Regression: a doubled single quote is two concatenated literals in Spark SQL, so the flag lost its quote."""
    from dataclasses import replace

    flag = "Y'es"
    cfg = replace(CFG, current_flag_true=flag)
    target = _scd2_target(db)
    args = {'keys': ['id'], 'effective_from': 'valid_from', 'config': cfg, 'counts': None}
    m.scd2_merge(db, _src(db, [(1, 'Oslo', '2024-01-01 00:00:00')]), target, **args)
    res = m.scd2_merge(db, _src(db, [(1, 'Bergen', '2024-06-01 00:00:00')]), target, **args)
    assert res.success, res.error_message
    assert (res.data.inserted, res.data.updated) == (1, 1)
    from pyspark.sql import functions as F

    assert db.table(target).filter(F.col(CFG.row_is_current) == flag).count() == 1


def test_scd2_late_row_fails_by_default_and_can_be_skipped(db):
    """Regression: an older row closed the current version with an end before its start."""
    target = _scd2_target(db)
    args = {'keys': ['id'], 'effective_from': 'valid_from', 'counts': None}
    m.scd2_merge(db, _src(db, [(1, 'Oslo', '2024-06-01 00:00:00')]), target, **args)
    late = _src(db, [(1, 'Bergen', '2024-01-01 00:00:00'), (2, 'Rome', '2024-01-01 00:00:00')])
    res = m.scd2_merge(db, late, target, **args)
    assert not res.success
    assert 'not newer than the current version' in res.error_message
    assert db.table(target).count() == 1
    skipped = m.scd2_merge(db, late, target, late_rows='skip', **args)
    assert skipped.success, skipped.error_message
    assert (skipped.data.inserted, skipped.data.updated, skipped.data.skipped) == (1, 0, 1)
    assert _versions(db, target) == [
        (1, 'Oslo', 'Y', CFG.change_type_insert),
        (2, 'Rome', 'Y', CFG.change_type_insert),
    ]


def test_scd2_close_at_or_before_the_start_is_late(db):
    target = _scd2_target(db)
    both = _src(db, [(1, 'Oslo', '2024-06-01 00:00:00'), (2, 'Rome', '2024-06-01 00:00:00')])
    m.scd2_merge(db, both, target, keys=['id'], effective_from='valid_from', counts=None)
    one = _src(db, [(1, 'Oslo', '2024-06-01 00:00:00')])
    args = {
        'keys': ['id'],
        'effective_from': 'valid_from',
        'delete_mode': 'close',
        'as_of': '2024-01-01',
        'counts': None,
    }
    res = m.scd2_merge(db, one, target, **args)
    assert not res.success
    assert 'as_of' in res.error_message
    skipped = m.scd2_merge(db, one, target, late_rows='skip', **args)
    assert skipped.success, skipped.error_message
    assert (skipped.data.deleted, skipped.data.skipped) == (0, 1)
    assert skipped.data.unchanged == 1  # regression: the skipped close is not a source row
    assert db.table(target).filter(f"{CFG.row_is_current} = 'Y'").count() == 2


def test_scd2_duplicate_source_keys_are_a_clear_error(db):
    """Regression: two rows for a new key were both inserted as current versions."""
    target = _scd2_target(db)
    dup = _src(db, [(1, 'Oslo', '2024-01-01 00:00:00'), (1, 'Bergen', '2024-02-01 00:00:00')])
    res = m.scd2_merge(db, dup, target, keys=['id'], effective_from='valid_from', counts=None)
    assert not res.success
    assert 'Duplicate keys in the source' in res.error_message
    assert db.table(target).count() == 0


def test_scd2_null_effective_from_is_rejected(db):
    target = _scd2_target(db)
    res = m.scd2_merge(db, _src(db, [(1, 'Oslo', None)]), target, keys=['id'], effective_from='valid_from', counts=None)
    assert not res.success
    assert 'NULL' in res.error_message


def test_scd2_retry_rereads_what_a_conflicting_writer_committed(db, monkeypatch):
    """Regression: the staged frame was built once, outside the retried closure.

    Between the first and the second attempt another writer commits the same new version. The retry must see it
    and change nothing, instead of closing that version and inserting a duplicate.
    """
    target = _scd2_target(db)
    args = {'keys': ['id'], 'effective_from': 'valid_from', 'counts': None}
    m.scd2_merge(db, _src(db, [(1, 'Oslo', '2024-01-01 00:00:00')]), target, **args)
    change = _src(db, [(1, 'Bergen', '2024-06-01 00:00:00')])

    class ConcurrentAppendException(Exception):
        pass

    real_execute = m._execute
    state = {'calls': 0}

    def conflicting_execute(builder):
        state['calls'] += 1
        if state['calls'] == 1:
            other = m.scd2_merge(db, change, target, **args)  # the other writer; uses the real execute
            assert other.success, other.error_message
            raise ConcurrentAppendException('another writer committed first')
        return real_execute(builder)

    monkeypatch.setattr(m, '_execute', conflicting_execute)
    monkeypatch.setattr(m, '_sleep', lambda s: None)
    res = m.scd2_merge(db, change, target, **args)
    assert res.success, res.error_message
    assert state['calls'] == 3  # first attempt, the other writer, the retry
    assert (res.data.inserted, res.data.updated) == (0, 0)
    assert _versions(db, target) == [
        (1, 'Bergen', 'Y', CFG.change_type_update),
        (1, 'Oslo', 'N', CFG.change_type_insert),
    ]


# ── NULL handling and counts ──────────────────────────────


def _insert_current(spark, target, key, city, checksum):
    key_sql = 'NULL' if key is None else str(key)
    checksum_sql = 'NULL' if checksum is None else f"'{checksum}'"
    spark.sql(
        f"INSERT INTO {target} VALUES ({key_sql}, '{city}', '2024-01-01 00:00:00', NULL, NULL, {checksum_sql}, "
        f"'{CFG.current_flag_true}', TIMESTAMP'2024-01-01 00:00:00', TIMESTAMP'9999-12-31 00:00:00', "
        f"'{CFG.change_type_insert}')"
    )


def test_scd2_null_key_target_row_does_not_swallow_inserts(db):
    """Regression: staged inserts have NULL match keys, so ``<=>`` matched them to a target row with a NULL key."""
    target = _scd2_target(db)
    _insert_current(db, target, None, 'Nowhere', 'x')
    res = m.scd2_merge(
        db,
        _src(db, [(5, 'Oslo', '2024-02-01 00:00:00')]),
        target,
        keys=['id'],
        effective_from='valid_from',
        counts=None,
    )
    assert res.success, res.error_message
    assert res.data.inserted == 1
    assert db.table(target).filter('id = 5').count() == 1


def test_scd2_null_key_in_source_is_rejected(db):
    target = _scd2_target(db)
    res = m.scd2_merge(
        db,
        _src(db, [(None, 'Oslo', '2024-02-01 00:00:00')]),
        target,
        keys=['id'],
        effective_from='valid_from',
        counts=None,
    )
    assert not res.success
    assert 'NULL in a key column' in res.error_message
    assert db.table(target).count() == 0


def test_scd2_current_version_with_null_checksum_still_exists(db):
    """Regression: existence was read from the checksum, so a NULL checksum gave the key a second current version."""
    target = _scd2_target(db)
    _insert_current(db, target, 1, 'Oslo', None)
    res = m.scd2_merge(
        db,
        _src(db, [(1, 'Bergen', '2024-06-01 00:00:00')]),
        target,
        keys=['id'],
        effective_from='valid_from',
        counts=None,
    )
    assert res.success, res.error_message
    assert (res.data.inserted, res.data.updated) == (1, 1)
    assert db.table(target).filter(f"id = 1 AND {CFG.row_is_current} = '{CFG.current_flag_true}'").count() == 1


def test_scd2_null_source_checksum_is_rejected(db):
    target = _scd2_target(db)
    src = db.createDataFrame(
        [(1, 'Oslo', '2024-01-01 00:00:00', None)], f'id int, city string, valid_from string, {CFG.row_checksum} string'
    )
    res = m.scd2_merge(db, src, target, keys=['id'], effective_from='valid_from', counts=None)
    assert not res.success
    assert CFG.row_checksum in res.error_message


def test_null_keys_stay_idempotent_in_merge_into(db):
    """Regression: ``=`` never matches a NULL key, so a re-run inserted the same row again."""
    target = _plain_target(db)
    rows = [(None, 'x'), (1, 'a')]
    first = m.append_dedup(db, _frame(db, rows), target, keys=['id'], counts=None)
    again = m.append_dedup(db, _frame(db, rows), target, keys=['id'], counts=None)
    assert (first.data.inserted, again.data.inserted) == (2, 0)
    upsert = m.scd1_upsert(db, _frame(db, [(None, 'y')]), target, keys=['id'], counts=None)
    assert (upsert.data.inserted, upsert.data.updated) == (0, 1)
    assert _rows(db, target, ['name']) == [('a',), ('y',)]


def test_soft_delete_does_not_reduce_unchanged(db):
    """Regression: Delta counts soft-deleted target rows as updates, which were subtracted from the source rows."""
    full = f'{SCHEMA}.soft_counts'
    db.sql(
        f'CREATE TABLE {full} (id INT, name STRING, {CFG.row_checksum} STRING, '
        f'{CFG.row_is_current} STRING, {CFG.row_change_type} STRING) USING DELTA'
    )
    db.sql(f"INSERT INTO {full} VALUES (1, 'a', 'x', 'Y', 'I'), (2, 'b', 'y', 'Y', 'I')")
    res = m.merge_into(
        db,
        _frame(db, [(1, 'a')]),
        full,
        on=['id'],
        when_matched='ignore',  # UPDATE * and INSERT * need every target column in the source
        when_not_matched='ignore',
        when_not_matched_by_source='soft_delete',
        count_source=True,
        counts=None,
    )
    assert res.success, res.error_message
    assert (res.data.source_rows, res.data.updated, res.data.unchanged) == (1, 1, 1)


# ── append and overwrite ───────────────────────────────────────────


def _clustered_target(spark, name='w'):
    full = f'{SCHEMA}.{name}'
    spark.sql(
        f'CREATE TABLE {full} (id INT, name STRING) USING DELTA CLUSTER BY (id) '
        "TBLPROPERTIES ('delta.autoOptimize.autoCompact' = 'true')"
    )
    return full


def test_append_with_the_same_batch_twice_writes_it_once(db):
    """Local Spark half of the idempotent-append check: txnAppId and txnVersion make a repeated append a no-op."""
    target = _clustered_target(db)
    counts = NotebookRowCounts()
    first = m.append(db, _frame(db, [(1, 'a'), (2, 'b')]), target, idempotency_key='orders', batch_id=1, counts=counts)
    assert first.success, first.error_message
    assert (first.data.inserted, first.data.source_rows, first.metadata['committed']) == (2, 2, True)
    history = db.sql(f'DESCRIBE HISTORY {target}').filter("operation = 'WRITE'").first()
    assert first.data.version == history['version']

    again = m.append(db, _frame(db, [(1, 'a'), (2, 'b')]), target, idempotency_key='orders', batch_id=1, counts=counts)
    assert again.success, again.error_message
    assert (again.data.inserted, again.metadata['committed']) == (0, False)
    assert db.table(target).count() == 2

    later = m.append(db, _frame(db, [(3, 'c')]), target, idempotency_key='orders', batch_id=2, counts=counts)
    assert later.data.inserted == 1
    assert db.table(target).count() == 3
    assert (counts.input, counts.inserted) == (3, 3)


def test_append_without_a_key_appends_every_time(db):
    target = _plain_target(db)
    for _ in range(2):
        assert m.append(db, _frame(db, [(1, 'a')]), target, counts=None).data.inserted == 1
    assert db.table(target).count() == 2


def test_append_keeps_the_session_user_metadata(db):
    target = _plain_target(db)
    db.conf.set('spark.databricks.delta.commitInfo.userMetadata', 'nightly')
    try:
        res = m.append(db, _frame(db, [(1, 'a')]), target, counts=None)
    finally:
        db.conf.unset('spark.databricks.delta.commitInfo.userMetadata')
    assert res.data.inserted == 1
    metadata = db.sql(f'DESCRIBE HISTORY {target} LIMIT 1').first()['userMetadata']
    assert metadata.startswith('nightly [fabric_utils:append:')


def test_append_to_a_missing_table_fails_and_creates_nothing(db):
    res = m.append(db, _frame(db, [(1, 'a')]), f'{SCHEMA}.missing', counts=None)
    assert not res.success
    assert not db.catalog.tableExists(f'{SCHEMA}.missing')


def test_append_of_an_empty_frame_commits_nothing(db):
    target = _plain_target(db)
    res = m.append(db, _frame(db, []), target, counts=None)
    assert res.success, res.error_message
    assert (res.data.inserted, res.data.source_rows, res.metadata['committed']) == (0, 0, False)


def test_append_additive_adds_new_columns(db):
    target = _plain_target(db)
    wider = db.createDataFrame([(1, 'a', 'x')], 'id int, name string, extra string')
    assert not m.append(db, wider, target, counts=None).success
    res = m.append(db, wider, target, evolve_schema='additive', counts=None)
    assert res.success, res.error_message
    assert 'extra' in db.table(target).columns


def test_overwrite_replaces_every_row_and_keeps_the_table(db):
    target = _clustered_target(db)
    m.append(db, _frame(db, [(1, 'a'), (2, 'b'), (3, 'c')]), target, counts=None)
    counts = NotebookRowCounts()
    res = m.overwrite(db, _frame(db, [(9, 'z')]), target, counts=counts)
    assert res.success, res.error_message
    assert (res.data.inserted, res.data.operation) == (1, 'overwrite')
    assert _rows(db, target, ['id', 'name']) == [(9, 'z')]
    detail = db.sql(f'DESCRIBE DETAIL {target}').first().asDict()
    assert detail['clusteringColumns'] == ['id']  # a saveAsTable overwrite would replace the table and drop it
    assert detail['properties']['delta.autoOptimize.autoCompact'] == 'true'
    assert counts.inserted == 1
    assert res.data.deleted == counts.deleted


def test_overwrite_replace_where_replaces_only_matching_rows(db):
    target = _clustered_target(db)
    m.append(db, _frame(db, [(1, 'a'), (2, 'b'), (3, 'c')]), target, counts=None)
    res = m.overwrite(db, _frame(db, [(2, 'B')]), target, replace_where='id >= 2', counts=None)
    assert res.success, res.error_message
    assert (res.data.inserted, res.data.deleted) == (1, 2)
    assert _rows(db, target, ['id', 'name']) == [(1, 'a'), (2, 'B')]

    again = m.overwrite(db, _frame(db, [(2, 'B')]), target, replace_where='id >= 2', counts=None)
    assert again.success
    assert _rows(db, target, ['id', 'name']) == [(1, 'a'), (2, 'B')]


def test_overwrite_replace_where_rejects_rows_outside_the_predicate(db):
    target = _clustered_target(db)
    m.append(db, _frame(db, [(1, 'a')]), target, counts=None)
    res = m.overwrite(db, _frame(db, [(5, 'e')]), target, replace_where='id < 3', counts=None)
    assert not res.success
    assert _rows(db, target, ['id', 'name']) == [(1, 'a')]

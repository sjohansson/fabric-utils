"""Spark tests for fabric_utils.patterns.cdc."""

from __future__ import annotations

import uuid

import pytest

from fabric_utils.metadata_conventions import DEFAULT_CONFIG as CFG
from fabric_utils.nb_contract import NotebookRowCounts
from fabric_utils.patterns import cdc
from fabric_utils.patterns import watermark as wm

pytestmark = pytest.mark.spark

# A new name per run: in Fabric the session is the notebook's lakehouse, and the teardown drops the schema with
# CASCADE, so it must never be one that already exists.
SCHEMA = f'cdc_test_{uuid.uuid4().hex[:12]}'


@pytest.fixture()
def db(spark_session):
    spark_session.sql(f'CREATE DATABASE {SCHEMA}')
    yield spark_session
    spark_session.sql(f'DROP DATABASE IF EXISTS {SCHEMA} CASCADE')


@pytest.fixture()
def source(db):
    """A table whose feed is turned on after its first write: v1 insert 1,2; then update 2; delete 1, insert 3."""
    name = f'{SCHEMA}.src'
    db.sql(f'CREATE TABLE {name} (id INT, name STRING) USING DELTA')
    db.sql(f"INSERT INTO {name} VALUES (1, 'a'), (2, 'b')")
    start = cdc.enable_cdf(db, name)
    assert start.success, start.error_message
    db.sql(f"UPDATE {name} SET name = 'B' WHERE id = 2")
    db.sql(f'DELETE FROM {name} WHERE id = 1')
    db.sql(f"INSERT INTO {name} VALUES (3, 'c')")
    return name


def _version_of(spark, table, operation):
    rows = spark.sql(f'DESCRIBE HISTORY {table}').filter(f"operation = '{operation}'").collect()
    return rows[0]['version']


def _by_op(df):
    return sorted((r['id'], r[CFG.row_change_type]) for r in df.collect())


def test_enable_cdf_returns_its_commit_and_is_idempotent(db, source):
    first = cdc.feed_start_version(db, source).unwrap()
    assert first == _version_of(db, source, 'SET TBLPROPERTIES')
    assert cdc.enable_cdf(db, source).unwrap() == first
    assert db.sql(f'DESCRIBE HISTORY {source}').filter("operation = 'SET TBLPROPERTIES'").count() == 1


def test_read_changes_without_a_start_begins_where_the_feed_was_turned_on(db, source):
    # Version 0 predates the feed, so a default start of 0 would fail.
    out = cdc.read_changes(db, source)
    assert _by_op(out) == [(1, CFG.change_type_delete), (2, CFG.change_type_update), (3, CFG.change_type_insert)]
    assert cdc.RAW_CHANGE_TYPE not in out.columns
    assert {cdc.COMMIT_VERSION, cdc.COMMIT_TIMESTAMP} <= set(out.columns)
    names = {(r['id'], r[CFG.row_change_type]): r['name'] for r in out.collect()}
    assert names[(2, CFG.change_type_update)] == 'B'


def test_feed_start_of_a_table_created_with_the_feed_is_version_0(db):
    name = f'{SCHEMA}.born_on'
    db.sql(f"CREATE TABLE {name} (id INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")
    db.sql(f'INSERT INTO {name} VALUES (1)')
    assert cdc.feed_start_version(db, name).unwrap() == 0
    assert _by_op(cdc.read_changes(db, name)) == [(1, CFG.change_type_insert)]


def test_feed_start_after_the_feed_was_off_for_a_while(db, source):
    db.sql(f'ALTER TABLE {source} UNSET TBLPROPERTIES (delta.enableChangeDataFeed)')
    off = cdc.feed_start_version(db, source)
    assert not off.success
    assert 'enable_cdf' in (off.error_message or '')
    db.sql(f"INSERT INTO {source} VALUES (4, 'd')")  # not recorded
    again = cdc.enable_cdf(db, source).unwrap()
    db.sql(f"INSERT INTO {source} VALUES (5, 'e')")
    assert again > _version_of(db, source, 'UNSET TBLPROPERTIES')
    assert _by_op(cdc.read_changes(db, source)) == [(5, CFG.change_type_insert)]
    # A watermark from before the gap cannot continue: the insert of 4 is not in the feed.
    gap = cdc.version_window(db, source, after=again - 3)
    assert not gap.success
    assert 'not recorded' in (gap.error_message or '')


def test_read_changes_version_range(db, source):
    version = _version_of(db, source, 'UPDATE')
    only_update = cdc.read_changes(db, source, from_version=version, to_version=version)
    assert _by_op(only_update) == [(2, CFG.change_type_update)]


def test_latest_per_key(db, source):
    db.sql(f"UPDATE {source} SET name = 'C' WHERE id = 3")
    out = cdc.read_changes(db, source, latest_per_key=['id'])
    rows = {r['id']: (r[CFG.row_change_type], r['name']) for r in out.collect()}
    assert rows == {
        1: (CFG.change_type_delete, 'a'),
        2: (CFG.change_type_update, 'B'),
        3: (CFG.change_type_update, 'C'),
    }


def test_latest_per_key_keeps_the_row_state_after_an_overwrite(db):
    name = f'{SCHEMA}.overwritten'
    db.sql(f'CREATE TABLE {name} (id INT, name STRING) USING DELTA TBLPROPERTIES (delta.enableChangeDataFeed = true)')
    db.sql(f"INSERT INTO {name} VALUES (1, 'old')")
    db.sql(f"INSERT OVERWRITE {name} VALUES (1, 'new')")  # one commit: delete 1, insert 1
    out = cdc.read_changes(db, name, from_version=2, latest_per_key=['id']).collect()
    assert [(r['id'], r[CFG.row_change_type], r['name']) for r in out] == [(1, CFG.change_type_insert, 'new')]


def test_apply_changes_replays_on_a_copy(db, source):
    target = f'{SCHEMA}.copy'
    db.sql(f'CREATE TABLE {target} (id INT, name STRING) USING DELTA')
    counts = NotebookRowCounts()
    changes = cdc.read_changes(db, source, from_version=0 + cdc.feed_start_version(db, source).unwrap())
    res = cdc.apply_changes(db, changes, target, keys=['id'], count_source=True, counts=counts)
    assert res.success, res.error_message
    assert sorted(tuple(r) for r in db.table(target).collect()) == [(2, 'B'), (3, 'c')]
    assert (res.data.inserted, res.data.updated, res.data.deleted) == (2, 0, 0)
    assert res.data.source_rows == 3  # newest change per key: delete 1, update 2, insert 3
    assert res.data.operation == 'apply_changes'
    assert res.data.version == db.sql(f'DESCRIBE HISTORY {target} LIMIT 1').first()['version']
    assert (counts.inserted, counts.input) == (2, 3)


def test_apply_changes_deletes_and_updates_existing_rows(db, source):
    target = f'{SCHEMA}.copy2'
    db.sql(f'CREATE TABLE {target} (id INT, name STRING) USING DELTA')
    db.sql(f"INSERT INTO {target} VALUES (1, 'a'), (2, 'b')")
    res = cdc.apply_changes(db, cdc.read_changes(db, source), target, keys=['id'], counts=None)
    assert res.success, res.error_message
    assert sorted(tuple(r) for r in db.table(target).collect()) == [(2, 'B'), (3, 'c')]
    assert (res.data.inserted, res.data.updated, res.data.deleted) == (1, 1, 1)


def test_apply_changes_takes_the_raw_feed_and_skips_preimages(db, source):
    target = f'{SCHEMA}.raw'
    db.sql(f'CREATE TABLE {target} (id INT, name STRING) USING DELTA')
    db.sql(f"INSERT INTO {target} VALUES (1, 'a'), (2, 'b')")
    start = cdc.feed_start_version(db, source).unwrap()
    raw = db.read.option('readChangeFeed', 'true').option('startingVersion', start).table(source)
    res = cdc.apply_changes(db, raw, target, keys=['id'], raw_feed=True, counts=None)
    assert res.success, res.error_message
    assert sorted(tuple(r) for r in db.table(target).collect()) == [(2, 'B'), (3, 'c')]


def test_apply_changes_fails_on_an_unknown_operation(db):
    target = f'{SCHEMA}.unknown_op'
    db.sql(f'CREATE TABLE {target} (id INT, name STRING) USING DELTA')
    changes = db.createDataFrame([(1, 'a', 'X'), (2, 'b', None)], f'id int, name string, {CFG.row_change_type} string')
    res = cdc.apply_changes(db, changes, target, keys=['id'], counts=None)
    assert not res.success
    assert 'unknown operation' in (res.error_message or '')
    assert db.table(target).count() == 0


def test_apply_changes_reports_duplicate_keys_without_commit_version(db):
    target = f'{SCHEMA}.dupes'
    db.sql(f'CREATE TABLE {target} (id INT, name STRING) USING DELTA')
    db.sql(f"INSERT INTO {target} VALUES (1, 'a')")
    changes = db.createDataFrame(
        [(1, 'x', CFG.change_type_update), (1, 'y', CFG.change_type_update)],
        f'id int, name string, {CFG.row_change_type} string',
    )
    res = cdc.apply_changes(db, changes, target, keys=['id'], counts=None)
    assert not res.success
    assert 'Duplicate keys' in (res.error_message or '')


def test_apply_changes_with_a_null_key_part_and_a_backtick_column(db):
    target = f'{SCHEMA}.nullkey'
    db.sql(f'CREATE TABLE {target} (k INT, `na``me` STRING) USING DELTA')
    db.sql(f"INSERT INTO {target} VALUES (NULL, 'old')")
    changes = db.createDataFrame(
        [(None, 'new', CFG.change_type_update)], f'k int, `na``me` string, {CFG.row_change_type} string'
    )
    res = cdc.apply_changes(db, changes, target, keys=['k'], counts=None)
    assert res.success, res.error_message
    assert [tuple(r) for r in db.table(target).collect()] == [(None, 'new')]


def test_apply_changes_failures_are_results(db, source):
    changes = cdc.read_changes(db, source)
    assert not cdc.apply_changes(db, changes, f'{SCHEMA}.missing', keys=['id'], counts=None).success
    assert not cdc.apply_changes(db, changes, source, keys=['nope'], counts=None).success


def test_version_window_round_trip_with_a_watermark_store(db, source):
    store = wm.WatermarkStore(db, f'{SCHEMA}.watermarks')
    assert store.ensure_table().success
    target = f'{SCHEMA}.gold'
    db.sql(f'CREATE TABLE {target} (id INT, name STRING) USING DELTA')

    def load():
        window = cdc.version_window(db, source, after=store.get('gold', source).unwrap()).unwrap()
        if window is None:
            return None
        start, end = window
        changes = cdc.read_changes(db, source, from_version=start, to_version=end)
        assert cdc.apply_changes(db, changes, target, keys=['id'], counts=None).success
        assert store.commit('gold', source, str(end)).success
        return window

    first = load()
    assert first is not None
    assert first[0] == cdc.feed_start_version(db, source).unwrap()
    assert sorted(tuple(r) for r in db.table(target).collect()) == [(2, 'B'), (3, 'c')]
    assert load() is None  # nothing new
    db.sql(f"INSERT INTO {source} VALUES (4, 'd')")
    second = load()
    assert second == (first[1] + 1, first[1] + 1)
    assert sorted(tuple(r) for r in db.table(target).collect()) == [(2, 'B'), (3, 'c'), (4, 'd')]


def test_quoted_table_name_and_table_name_object(db):
    """The local catalog accepts only letters, digits and ``_``; a dot inside a part is a unit test of the SQL text."""
    from fabric_utils.lakehouse.catalog import TableName

    db.sql(f'CREATE TABLE {SCHEMA}.quoted (id INT) USING DELTA')
    assert cdc.enable_cdf(db, f'`{SCHEMA}`.`quoted`').success
    db.sql(f'INSERT INTO {SCHEMA}.quoted VALUES (1)')
    name = TableName(None, None, SCHEMA, 'quoted')
    assert _by_op(cdc.read_changes(db, name)) == [(1, CFG.change_type_insert)]
    assert cdc.version_window(db, name).unwrap() is not None


def test_raw_labels_are_not_read_without_raw_feed(db, source):
    """Review of #42: the configured and raw vocabularies were accepted together."""
    target = f'{SCHEMA}.raw_off'
    db.sql(f'CREATE TABLE {target} (id INT, name STRING) USING DELTA')
    start = cdc.feed_start_version(db, source).unwrap()
    raw = db.read.option('readChangeFeed', 'true').option('startingVersion', start).table(source)
    res = cdc.apply_changes(db, raw, target, keys=['id'], op_column='_change_type', counts=None)
    assert not res.success
    assert 'unknown operation' in (res.error_message or '')


def test_configured_labels_that_equal_raw_values_keep_their_meaning(db):
    """Review of #42: an insert labelled 'delete' by a valid config deleted rows instead of upserting them."""
    from dataclasses import replace

    cfg = replace(CFG, change_type_insert='delete', change_type_update='update_preimage', change_type_delete='removed')
    name = f'{SCHEMA}.vocab_src'
    db.sql(f'CREATE TABLE {name} (id INT, name STRING) USING DELTA TBLPROPERTIES (delta.enableChangeDataFeed = true)')
    db.sql(f"INSERT INTO {name} VALUES (1, 'a'), (2, 'b'), (3, 'c')")
    db.sql(f"UPDATE {name} SET name = 'B' WHERE id = 2")
    db.sql(f'DELETE FROM {name} WHERE id = 3')
    changes = cdc.read_changes(db, name, config=cfg)
    labels = {
        r['id']: r[cfg.row_change_type] for r in cdc.read_changes(db, name, latest_per_key=['id'], config=cfg).collect()
    }
    assert labels == {1: 'delete', 2: 'update_preimage', 3: 'removed'}

    target = f'{SCHEMA}.vocab_dst'
    db.sql(f'CREATE TABLE {target} (id INT, name STRING) USING DELTA')
    db.sql(f"INSERT INTO {target} VALUES (1, 'old'), (3, 'c')")
    res = cdc.apply_changes(db, changes, target, keys=['id'], config=cfg, counts=None)
    assert res.success, res.error_message
    assert sorted(tuple(r) for r in db.table(target).collect()) == [(1, 'a'), (2, 'B')]


def test_unchanged_rows_from_detect_changes_are_skipped(db):
    target = f'{SCHEMA}.unchanged'
    db.sql(f'CREATE TABLE {target} (id INT, name STRING) USING DELTA')
    db.sql(f"INSERT INTO {target} VALUES (1, 'a')")
    changes = db.createDataFrame(
        [(1, 'ignored', CFG.change_type_unchanged), (2, 'b', CFG.change_type_insert)],
        f'id int, name string, {CFG.row_change_type} string',
    )
    res = cdc.apply_changes(db, changes, target, keys=['id'], counts=None)
    assert res.success, res.error_message
    assert sorted(tuple(r) for r in db.table(target).collect()) == [(1, 'a'), (2, 'b')]


def test_new_duplicate_keys_without_commit_version_fail_before_writing(db):
    """Review of #42: duplicates that matched no target row were inserted twice and reported as success."""
    target = f'{SCHEMA}.dupes_new'
    db.sql(f'CREATE TABLE {target} (id INT, name STRING) USING DELTA')
    changes = db.createDataFrame(
        [(1, 'x', CFG.change_type_insert), (1, 'y', CFG.change_type_insert)],
        f'id int, name string, {CFG.row_change_type} string',
    )
    res = cdc.apply_changes(db, changes, target, keys=['id'], counts=None)
    assert not res.success
    assert 'Duplicate keys' in (res.error_message or '')
    assert db.table(target).count() == 0
    # The check can be skipped when the keys are known to be unique; here that inserts both rows.
    assert cdc.apply_changes(db, changes, target, keys=['id'], validate_unique=False, counts=None).success
    assert db.table(target).count() == 2


def test_payload_columns_named_like_the_temporary_columns_are_kept(db):
    """Review of #42: __cdc_rank, __cdc_apply_rank and __cdc_is_delete overwrote or collided with real columns."""
    name = f'{SCHEMA}.collide_src'
    cols = '__cdc_rank STRING, __CDC_APPLY_RANK STRING, __cdc_is_delete STRING'
    db.sql(f'CREATE TABLE {name} (id INT, {cols}) USING DELTA TBLPROPERTIES (delta.enableChangeDataFeed = true)')
    db.sql(f"INSERT INTO {name} VALUES (1, 'r1', 'a1', 'd1'), (2, 'r2', 'a2', 'd2')")
    db.sql(f"UPDATE {name} SET __cdc_rank = 'r2b' WHERE id = 2")
    changes = cdc.read_changes(db, name, latest_per_key=['id'])
    assert sorted((r['id'], r['__cdc_rank']) for r in changes.collect()) == [(1, 'r1'), (2, 'r2b')]

    target = f'{SCHEMA}.collide_dst'
    db.sql(f'CREATE TABLE {target} (id INT, {cols}) USING DELTA')
    res = cdc.apply_changes(db, changes, target, keys=['id'], counts=None)
    assert res.success, res.error_message
    assert sorted(tuple(r) for r in db.table(target).collect()) == [(1, 'r1', 'a1', 'd1'), (2, 'r2b', 'a2', 'd2')]

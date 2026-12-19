"""Spark tests for the Delta watermark store in fabric_utils.patterns.watermark."""

from __future__ import annotations

import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import pytest

from fabric_utils.patterns import filter_watermark
from fabric_utils.patterns import watermark as wm

pytestmark = pytest.mark.spark

# A new name per run: in Fabric the session is the notebook's lakehouse, and the teardown drops the schema with
# CASCADE, so it must never be one that already exists.
SCHEMA = f'wm_test_{uuid.uuid4().hex[:12]}'


@pytest.fixture()
def store(spark_session):
    spark_session.sql(f'CREATE DATABASE {SCHEMA}')
    s = wm.WatermarkStore(spark_session, f'{SCHEMA}.watermarks')
    assert s.ensure_table().success
    yield s
    spark_session.sql(f'DROP DATABASE IF EXISTS {SCHEMA} CASCADE')


def _rows(store):
    return store.spark.table(store.table.sql).count()


def test_get_default_then_commit_then_newest_wins(store):
    assert store.get('p', 's').data is None
    assert store.get('p', 's', default='0').data == '0'
    assert store.commit('p', 's', '2026-01-01T00:00:00+00:00', run_id='r1').success
    assert store.get('p', 's').data == '2026-01-01T00:00:00+00:00'
    assert store.commit('p', 's', '2026-02-01T00:00:00+00:00', start='2026-01-01T00:00:00+00:00').success
    assert store.get('p', 's').data == '2026-02-01T00:00:00+00:00'
    assert _rows(store) == 2  # append-only: the first commit is history, not overwritten


def test_commit_records_start_run_id_and_commit_time(store):
    before = datetime.now(UTC)
    store.commit('p', 's', 'v', start='u', run_id='run-1')
    row = store.spark.table(store.table.sql).first()
    assert (row['pipeline'], row['source'], row['value'], row['start_value'], row['run_id']) == (
        'p',
        's',
        'v',
        'u',
        'run-1',
    )
    assert len(row['commit_id']) == 32
    assert row['committed_ts'] is not None
    assert row['committed_ts'].replace(tzinfo=None) >= before.replace(tzinfo=None) - timedelta(days=1)


def test_ensure_table_is_idempotent(store):
    store.commit('p', 's', '1')
    assert store.ensure_table().success
    assert store.get('p', 's').data == '1'


def test_sources_are_independent_and_quotes_and_backslashes_are_kept(store):
    assert store.commit("p'", 'a', "it's").success
    assert store.commit("p'", 'b', 'back\\slash').success
    assert store.get("p'", 'a').data == "it's"
    assert store.get("p'", 'b').data == 'back\\slash'
    assert store.get('p', 'a').data is None


def test_quoted_table_name_runs_every_statement(store):
    """Every statement goes through ``TableName.sql``.

    The local session catalog accepts only letters, digits and ``_`` in names, so a dot inside a part is covered by
    ``test_ensure_table_quotes_the_name_and_lists_every_column``; here the quoted form runs against Delta.
    """
    s = wm.WatermarkStore(store.spark, f'`{SCHEMA}`.`quoted_wm`')
    assert s.ensure_table().success
    assert s.commit('p', 's', '1').success
    assert s.commit('p', 's', '2').success
    assert s.get('p', 's').data == '2'
    assert s.compact().data == 1


def test_window_first_run_and_overlap(store):
    now = datetime(2026, 3, 1, tzinfo=UTC)
    assert store.window('p', 's', now=now).data == (None, now.isoformat())
    store.commit('p', 's', '2026-02-01T12:00:00+00:00')
    res = store.window('p', 's', overlap=timedelta(hours=2), now=now)
    assert res.data == ('2026-02-01T10:00:00+00:00', now.isoformat())


def test_window_overlap_needs_a_timestamp(store):
    store.commit('p', 's', 'not-a-date')
    assert not store.window('p', 's', overlap=timedelta(hours=1)).success
    assert store.window('p', 's').success


def test_missing_table_is_a_failed_result_and_commit_never_creates_it(spark_session):
    s = wm.WatermarkStore(spark_session, 'wm_missing_db.nothing')
    assert not s.get('p', 's').success
    assert not s.commit('p', 's', '1', run_id='r').success
    assert not spark_session.catalog.tableExists('wm_missing_db.nothing')


def test_compact_keeps_only_the_newest_row_per_key(store):
    for value in ('1', '2', '3'):
        assert store.commit('p', 'a', value).success
    assert store.commit('p', 'b', 'only').success
    assert store.compact().data == 2
    assert _rows(store) == 2
    assert store.get('p', 'a').data == '3'
    assert store.get('p', 'b').data == 'only'
    assert store.compact().data == 0


def test_twenty_commits_from_four_threads_all_succeed(store):
    def _commit(i: int) -> bool:
        return store.commit('p', f'src{i % 4}', f'{i:02d}', run_id=f'r{i}').success

    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(_commit, range(20)))

    assert all(results)
    assert _rows(store) == 20
    for k in range(4):
        assert store.get('p', f'src{k}').data in {f'{i:02d}' for i in range(k, 20, 4)}


def test_load_then_commit_round_trip_with_filter_watermark(store):
    df = store.spark.createDataFrame(
        [(1, '2026-01-01 00:00:00'), (2, '2026-02-01 00:00:00'), (3, '2026-03-01 00:00:00')], 'id int, ts string'
    ).selectExpr('id', 'CAST(ts AS TIMESTAMP) AS ts')

    first = store.window('p', 's', now=datetime(2026, 2, 1, tzinfo=UTC)).unwrap()
    assert [r['id'] for r in filter_watermark(df, window=first, column='ts').collect()] == [1]
    store.commit('p', 's', first[1], start=first[0])

    second = store.window('p', 's', now=datetime(2026, 3, 1, tzinfo=UTC)).unwrap()
    assert second[0] == first[1]
    assert [r['id'] for r in filter_watermark(df, window=second, column='ts').collect()] == [2]

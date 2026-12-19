"""Unit tests for fabric_utils.patterns.merge that need no Spark session (Spark tests: test_patterns_merge_spark.py)."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from fabric_utils.patterns import merge as m


class ConcurrentAppendException(Exception):
    """Stands in for ``io.delta.exceptions.ConcurrentAppendException`` (matched by class name)."""


class ConcurrentTransactionException(Exception):
    """Two streams sharing a checkpoint: a setup error, never retried."""


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    monkeypatch.setattr(m, '_sleep', lambda seconds: None)


def _flaky(failures: int, exc_type: type[Exception]):
    calls = {'n': 0}

    def func():
        calls['n'] += 1
        if calls['n'] <= failures:
            raise exc_type('conflict')
        return 'ok'

    return func, calls


def test_delta_conflicts_are_retried():
    func, calls = _flaky(2, ConcurrentAppendException)
    assert m._with_retries(func, 3) == 'ok'
    assert calls['n'] == 3


def test_retries_are_bounded():
    func, calls = _flaky(5, ConcurrentAppendException)
    with pytest.raises(ConcurrentAppendException):
        m._with_retries(func, 1)
    assert calls['n'] == 2


def test_concurrent_transaction_is_not_retried():
    """Regression: the draft retried ``ConcurrentTransactionException``, a setup error."""
    func, calls = _flaky(1, ConcurrentTransactionException)
    with pytest.raises(ConcurrentTransactionException):
        m._with_retries(func, 3)
    assert calls['n'] == 1


def test_merge_counts_read_the_execute_frame():
    row = SimpleNamespace(asDict=lambda: {'num_affected_rows': 5, 'num_inserted_rows': 2, 'num_updated_rows': 3})
    assert m._merge_counts(SimpleNamespace(first=lambda: row)) == (2, 3, 0)
    assert m._merge_counts(None) == (0, 0, 0)


class _HistorySpark:
    def __init__(self, rows=None, error=None):
        self.rows = rows or []
        self.error = error
        self.statements: list[str] = []

    def sql(self, statement):
        self.statements.append(statement)
        if self.error:
            raise self.error
        limit = int(statement.rsplit(' LIMIT ', 1)[1]) if ' LIMIT ' in statement else None
        return SimpleNamespace(collect=lambda: self.rows[:limit])


def _history_row(version, operation, inserted, updated, deleted=0, source=None):
    metrics = {
        'numTargetRowsInserted': str(inserted),
        'numTargetRowsUpdated': str(updated),
        'numTargetRowsDeleted': str(deleted),
    }
    if source is not None:
        metrics['numSourceRows'] = str(source)
    return {'version': version, 'operation': operation, 'operationMetrics': metrics}


def test_commit_info_picks_the_merge_with_our_counts():
    spark = _HistorySpark(
        [
            _history_row(9, 'OPTIMIZE', 0, 0),
            _history_row(8, 'MERGE', 7, 7, source=14),  # another writer
            _history_row(7, 'MERGE', 2, 1, source=3),
            _history_row(6, 'MERGE', 2, 1, source=3),  # at or before the starting version: never ours
        ]
    )
    version, metrics = m._commit_info(spark, '`s`.`t`', 6, (2, 1, 0))
    assert (version, metrics['numSourceRows']) == (7, '3')
    assert spark.statements == ['DESCRIBE HISTORY `s`.`t` LIMIT 10']


def test_commit_info_is_best_effort():
    assert m._commit_info(_HistorySpark([_history_row(3, 'MERGE', 1, 0)]), '`t`', 3, (1, 0, 0)) == (None, {})
    assert m._commit_info(_HistorySpark(error=RuntimeError('boom')), '`t`', 0, (1, 0, 0)) == (None, {})


def test_apply_counts_skips_unknown_source_rows():
    from fabric_utils.nb_contract import NotebookRowCounts

    counts = NotebookRowCounts()
    metrics = m.MergeMetrics(source_rows=None, inserted=2, updated=1, deleted=1, unchanged=None, operation='x')
    m._apply_counts(counts, metrics)
    assert (counts.input, counts.inserted, counts.updated, counts.deleted) == (0, 2, 1, 1)


def test_multiple_match_is_recognised_by_class_and_text():
    assert m._is_multiple_match(Exception('[DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE] Cannot ...'))
    assert m._is_multiple_match(Exception('Cannot perform Merge as multiple source rows matched and attempted'))
    assert not m._is_multiple_match(Exception('Table not found'))


@pytest.mark.parametrize(
    ('kwargs', 'message'),
    [
        ({'on': []}, 'at least one key'),
        ({'on': 'id'}, "pass ['id']"),
        ({'on': ['id'], 'when_matched': 'nope'}, 'when_matched'),
        ({'on': ['id'], 'when_not_matched_by_source': 'nope'}, 'when_not_matched_by_source'),
        ({'on': ['id'], 'evolve_schema': 'full'}, 'evolve_schema'),
        ({'on': ['id'], 'retries': -1}, 'retries'),
        ({'on': ['id'], 'retries': True}, 'retries'),
        (
            {'on': ['id'], 'when_matched': 'ignore', 'when_not_matched': 'ignore'},
            'nothing to do',
        ),
    ],
)
def test_merge_into_rejects_bad_arguments_before_touching_the_table(kwargs, message):
    res = m.merge_into(object(), object(), 'lh.dbo.t', counts=None, **kwargs)
    assert not res.success
    assert message in (res.error_message or '')


@pytest.mark.parametrize(
    ('kwargs', 'message'),
    [
        ({'keys': []}, 'at least one key'),
        ({'keys': 'id'}, "pass ['id']"),
        ({'keys': ['id'], 'delete_mode': 'drop'}, 'delete_mode'),
        ({'keys': ['id'], 'late_rows': 'keep'}, 'late_rows'),
        ({'keys': ['id'], 'as_of': '2024-01-01'}, 'as_of'),
        ({'keys': ['id'], 'delete_mode': 'close', 'as_of': 'not-a-time'}, 'ISO date'),
        ({'keys': ['id'], 'delete_mode': 'close', 'as_of': 20240101}, 'ISO date'),
        ({'keys': ['id'], 'retries': -1}, 'retries'),
    ],
)
def test_scd2_merge_rejects_bad_arguments_before_touching_the_table(kwargs, message):
    res = m.scd2_merge(object(), object(), 'dbo.dim', effective_from='valid_from', counts=None, **kwargs)
    assert not res.success
    assert message in (res.error_message or '')


def test_a_malformed_target_name_is_a_failed_result():
    res = m.merge_into(object(), object(), 'a.b.c.d.e', on=['id'], counts=None)
    assert not res.success
    assert 'four' in (res.error_message or '')


def test_a_dot_inside_a_quoted_part_stays_one_identifier_part():
    """Regression: ``DESCRIBE HISTORY {target}`` put the raw name into SQL, so ``odd.name`` became two parts."""
    from fabric_utils.lakehouse.catalog import TableName

    ident = m._target_name('lh.dbo.`odd.name`').sql
    assert ident == '`lh`.`dbo`.`odd.name`'
    assert m._target_name(TableName(None, 'lh', 'dbo', 'odd.name')).sql == ident
    spark = _HistorySpark([{'version': 4}])
    assert m._latest_version(spark, ident) == 4
    m._commit_info(spark, ident, 4, (0, 0, 0))
    assert spark.statements == [f'DESCRIBE HISTORY {ident} LIMIT 1', f'DESCRIBE HISTORY {ident} LIMIT 10']


def test_as_of_is_parsed_in_python():
    """Regression: with ANSI off an unparseable ``as_of`` cast to NULL and closed versions with a NULL end time."""
    from datetime import date, datetime

    assert m._as_of_timestamp('2024-07-01') == datetime(2024, 7, 1)
    assert m._as_of_timestamp(' 2024-07-01 12:30:00 ') == datetime(2024, 7, 1, 12, 30)
    assert m._as_of_timestamp(date(2024, 7, 1)) == datetime(2024, 7, 1)
    stamp = datetime(2024, 7, 1, 1, 2, 3)
    assert m._as_of_timestamp(stamp) is stamp
    with pytest.raises(ValueError, match='ISO date'):
        m._as_of_timestamp('July 1st')


# ── append and overwrite ──────────────────────────────────────────────────


def _session():
    return SimpleNamespace(conf=SimpleNamespace(get=lambda key, default=None: None))


@pytest.mark.parametrize(
    ('kwargs', 'message'),
    [
        ({'idempotency_key': 'k'}, 'go together'),
        ({'batch_id': 1}, 'go together'),
        ({'idempotency_key': '', 'batch_id': 1}, 'non-empty'),
        ({'idempotency_key': 'k', 'batch_id': -1}, 'batch_id'),
        ({'idempotency_key': 'k', 'batch_id': True}, 'batch_id'),
        ({'idempotency_key': 'k', 'batch_id': '3'}, 'batch_id'),
        ({'evolve_schema': 'full'}, 'evolve_schema'),
        ({'retries': -1}, 'retries'),
    ],
)
def test_append_rejects_bad_arguments_before_touching_the_table(kwargs, message):
    res = m.append(object(), object(), 'bronze.t', counts=None, **kwargs)
    assert not res.success
    assert message in (res.error_message or '')


@pytest.mark.parametrize(
    ('kwargs', 'message'),
    [
        ({'replace_where': '  '}, 'replace_where'),
        ({'replace_where': object()}, 'replace_where'),
        ({'evolve_schema': 'x'}, 'evolve_schema'),
        ({'retries': 2.0}, 'retries'),
    ],
)
def test_overwrite_rejects_bad_arguments_before_touching_the_table(kwargs, message):
    res = m.overwrite(object(), object(), 'gold.t', counts=None, **kwargs)
    assert not res.success
    assert message in (res.error_message or '')


def test_commit_tag_is_unique_and_keeps_the_session_user_metadata():
    tag, value = m._commit_tag(_session(), 'append')
    assert tag.startswith('fabric_utils:append:')
    assert value == tag
    assert m._commit_tag(_session(), 'append')[0] != tag
    tagged = SimpleNamespace(conf=SimpleNamespace(get=lambda key, default=None: 'nightly load'))
    tag, value = m._commit_tag(tagged, 'overwrite')
    assert value == f'nightly load [{tag}]'


def _write_row(version, tag=None, rows=0, operation='WRITE'):
    return {
        'version': version,
        'operation': operation,
        'userMetadata': tag,
        'operationMetrics': {'numOutputRows': str(rows)},
    }


def test_tagged_commit_finds_our_commit_among_concurrent_ones():
    spark = _HistorySpark(
        [
            _write_row(12, None, operation='OPTIMIZE'),  # auto compaction after our write
            _write_row(11, 'fabric_utils:append:other', rows=9),
            _write_row(10, 'nightly [fabric_utils:append:ours]', rows=3),
            _write_row(9, 'fabric_utils:append:ours', rows=99),  # at or before the start: never ours
        ]
    )
    committed, version, metrics = m._tagged_commit(spark, '`b`.`t`', 9, 'fabric_utils:append:ours')
    assert (committed, version, metrics['numOutputRows']) == (True, 10, '3')
    assert spark.statements == ['DESCRIBE HISTORY `b`.`t` LIMIT 10']


def test_tagged_commit_survives_commits_that_push_ours_past_the_first_page():
    """Regression: the history limit came from an earlier snapshot, so a concurrent commit pushed ours out of it.

    With the write at v11 after ``before=10``, a v12 landing between the two history queries made ``LIMIT 1`` return
    only v12; the write was reported as not committed, with zero rows.
    """
    rows = [_write_row(v, 'fabric_utils:append:other') for v in range(25, 11, -1)]
    rows += [_write_row(11, 'fabric_utils:append:ours', rows=3), _write_row(10, 'fabric_utils:append:ours', rows=99)]
    spark = _HistorySpark(rows)
    committed, version, metrics = m._tagged_commit(spark, '`b`.`t`', 10, 'fabric_utils:append:ours')
    assert (committed, version, metrics['numOutputRows']) == (True, 11, '3')
    assert spark.statements == ['DESCRIBE HISTORY `b`.`t` LIMIT 10', 'DESCRIBE HISTORY `b`.`t` LIMIT 20']


def test_commit_info_reads_past_the_first_page_of_history():
    rows = [_history_row(v, 'WRITE', 0, 0) for v in range(30, 7, -1)]
    spark = _HistorySpark([*rows, _history_row(7, 'MERGE', 2, 1), _history_row(6, 'MERGE', 2, 1)])
    assert m._commit_info(spark, '`s`.`t`', 6, (2, 1, 0))[0] == 7
    assert len(spark.statements) == 3  # LIMIT 10, 20, 40


def test_tagged_commit_without_our_tag_wrote_nothing():
    assert m._tagged_commit(_HistorySpark([_write_row(4, 'x')]), '`t`', 4, 'ours') == (False, None, {})
    assert m._tagged_commit(_HistorySpark([_write_row(5, 'x')]), '`t`', 4, 'ours') == (False, None, {})
    assert m._tagged_commit(_HistorySpark(error=RuntimeError('boom')), '`t`', 4, 'ours') == (None, None, {})


class _Writer:
    def __init__(self, calls):
        self.calls = calls

    def option(self, key, value):
        self.calls.append(('option', key, value))
        return self

    def append(self):
        self.calls.append(('append',))


class _V1Writer:
    def __init__(self, calls):
        self.calls = calls

    def format(self, name):
        self.calls.append(('format', name))
        return self

    def mode(self, name):
        self.calls.append(('mode', name))
        return self

    def option(self, key, value):
        self.calls.append(('option', key, value))
        return self

    def saveAsTable(self, ident):
        self.calls.append(('saveAsTable', ident))


def _source(calls):
    def write_to(ident):
        calls.append(('writeTo', ident))
        return _Writer(calls)

    return SimpleNamespace(writeTo=write_to, write=_V1Writer(calls))


def _options(calls):
    return {c[1]: c[2] for c in calls if c[0] == 'option'}


def test_append_passes_the_transaction_options_and_counts(monkeypatch):
    from fabric_utils.nb_contract import NotebookRowCounts

    calls: list[tuple] = []
    monkeypatch.setattr(m, '_latest_version', lambda spark, ident: 7)
    monkeypatch.setattr(m, '_tagged_commit', lambda spark, ident, before, tag: (True, 8, {'numOutputRows': '5'}))
    counts = NotebookRowCounts()
    res = m.append(
        _session(),
        _source(calls),
        'bronze.`o.rders`',
        idempotency_key='sales.orders',
        batch_id=42,
        evolve_schema='additive',
        counts=counts,
    )
    assert res.success, res.error_message
    assert calls[0] == ('writeTo', '`bronze`.`o.rders`')
    options = _options(calls)
    assert options['txnAppId'] == 'sales.orders'
    assert options['txnVersion'] == '42'
    assert options['mergeSchema'] == 'true'
    assert options['userMetadata'].startswith('fabric_utils:append:')
    assert calls[-1] == ('append',)
    assert (res.data.source_rows, res.data.inserted, res.data.version) == (5, 5, 8)
    assert res.metadata['committed'] is True
    assert (counts.input, counts.inserted) == (5, 5)


def test_append_of_an_applied_batch_reports_nothing_written(monkeypatch):
    calls: list[tuple] = []
    monkeypatch.setattr(m, '_latest_version', lambda spark, ident: 7)
    monkeypatch.setattr(m, '_tagged_commit', lambda spark, ident, before, tag: (False, None, {}))
    res = m.append(_session(), _source(calls), 'b.t', idempotency_key='k', batch_id=1, counts=None)
    assert res.success
    assert res.metadata['committed'] is False
    assert (res.data.source_rows, res.data.inserted, res.data.unchanged) == (None, 0, None)

    calls.clear()
    res = m.append(_session(), _source(calls), 'b.t', counts=None)  # no key: no commit means an empty source
    assert (res.data.source_rows, res.data.inserted) == (0, 0)
    assert 'txnAppId' not in _options(calls)


def test_overwrite_reports_written_and_deleted_rows(monkeypatch):
    calls: list[tuple] = []
    monkeypatch.setattr(m, '_latest_version', lambda spark, ident: 3)
    monkeypatch.setattr(
        m,
        '_tagged_commit',
        lambda spark, ident, before, tag: (
            True,
            4,
            {'numOutputRows': '5', 'numCopiedRows': '3', 'numDeletedRows': '6'},
        ),
    )
    res = m.overwrite(_session(), _source(calls), 'gold.t', replace_where="m = '2026-11'", counts=None)
    assert res.success, res.error_message
    assert ('mode', 'overwrite') in calls
    options = _options(calls)
    assert options['replaceWhere'] == "m = '2026-11'"
    assert options['partitionOverwriteMode'] == 'static'  # never the session's dynamic mode
    assert calls[-1] == ('saveAsTable', '`gold`.`t`')
    # numCopiedRows are old rows Delta rewrote from the same files, not new ones
    assert (res.data.inserted, res.data.deleted, res.data.operation) == (2, 6, 'overwrite')


def test_a_full_overwrite_uses_a_true_predicate_so_delta_keeps_the_clustering(monkeypatch):
    calls: list[tuple] = []
    monkeypatch.setattr(m, '_latest_version', lambda spark, ident: 3)
    monkeypatch.setattr(m, '_tagged_commit', lambda spark, ident, before, tag: (True, 4, {'numOutputRows': '1'}))
    assert m.overwrite(_session(), _source(calls), 'gold.t', counts=None).success
    assert _options(calls)['replaceWhere'] == 'true'


def test_a_failed_write_is_a_failed_result(monkeypatch):
    monkeypatch.setattr(m, '_latest_version', lambda spark, ident: 0)

    def boom(writer, ident):
        raise RuntimeError('[TABLE_OR_VIEW_NOT_FOUND]')

    monkeypatch.setattr(m, '_run_writer', boom)
    res = m.append(_session(), _source([]), 'b.missing', counts=None)
    assert not res.success
    assert 'TABLE_OR_VIEW_NOT_FOUND' in (res.error_message or '')

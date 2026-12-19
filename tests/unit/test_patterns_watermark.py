"""Unit tests for fabric_utils.patterns.watermark that need no Spark session.

The Delta store's reads and writes are covered in test_patterns_watermark_spark.py. The DIRECT store runs here
against the real ``DirectOrchestrator`` over a fake client, so the payload mapping is the one production uses.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from fabric_utils.direct_interface import DirectOrchestrator
from fabric_utils.lakehouse.catalog import TableName
from fabric_utils.metadata_conventions import MetadataConfig
from fabric_utils.patterns import filter_watermark
from fabric_utils.patterns import watermark as wm

NOW = datetime(2026, 3, 1, tzinfo=UTC)


# ── Shared window arithmetic ─────────────────────────────────────────────────


def test_first_window_has_no_start_and_ends_now():
    assert wm._next_window(None, overlap=timedelta(hours=1), now=NOW).data == (None, NOW.isoformat())


def test_window_subtracts_the_overlap_and_keeps_the_offset():
    res = wm._next_window('2026-02-01T12:00:00+00:00', overlap=timedelta(hours=2), now=NOW)
    assert res.data == ('2026-02-01T10:00:00+00:00', '2026-03-01T00:00:00+00:00')


def test_window_without_overlap_returns_the_value_unchanged_even_if_not_a_timestamp():
    assert wm._next_window('42', overlap=timedelta(0), now=NOW).data == ('42', NOW.isoformat())


def test_window_overlap_before_the_earliest_datetime_is_a_failed_result():
    """Regression: '0001-01-01' minus an overlap overflowed and raised out of window()."""
    res = wm._next_window('0001-01-01', overlap=timedelta(hours=1), now=NOW)
    assert not res.success
    assert isinstance(res.exception, OverflowError)


def test_window_now_that_cannot_be_expressed_in_utc_is_a_failed_result():
    res = wm._next_window(None, overlap=timedelta(0), now=datetime(1, 1, 1, tzinfo=timezone(timedelta(hours=1))))
    assert not res.success
    assert isinstance(res.exception, OverflowError)


def test_window_end_is_rendered_in_utc():
    plus_ten = datetime(2026, 3, 1, 10, tzinfo=timezone(timedelta(hours=10)))
    assert wm._next_window(None, overlap=timedelta(0), now=plus_ten).data == (None, '2026-03-01T00:00:00+00:00')


@pytest.mark.parametrize(
    ('last', 'overlap', 'now', 'message'),
    [
        ('not-a-date', timedelta(hours=1), NOW, 'not an ISO 8601 timestamp'),
        (None, timedelta(hours=-1), NOW, 'overlap must be a timedelta >= 0'),
        (None, 5, NOW, 'overlap must be a timedelta'),
        (None, timedelta(0), datetime(2026, 3, 1), 'timezone-aware'),
    ],
)
def test_window_failures_are_failed_results(last, overlap, now, message):
    res = wm._next_window(last, overlap=overlap, now=now)
    assert not res.success
    assert message in (res.error_message or '')


# ── Delta store: construction and argument checks ────────────────────────────


def test_default_table_comes_from_control_schema():
    assert wm.WatermarkStore(MagicMock()).table == TableName(None, None, 'meta', 'watermarks')


def test_control_schema_may_carry_a_lakehouse_with_a_dot():
    cfg = MetadataConfig(control_schema='`ctl.lake`.ops')
    store = wm.WatermarkStore(MagicMock(), config=cfg)
    assert store.table == TableName(None, 'ctl.lake', 'ops', 'watermarks')
    assert store.table.sql == '`ctl.lake`.`ops`.`watermarks`'


def test_explicit_table_wins_over_control_schema():
    assert wm.WatermarkStore(MagicMock(), 'lh.dbo.wm').table.sql == '`lh`.`dbo`.`wm`'
    name = TableName(None, None, 'x', 'y')
    assert wm.WatermarkStore(MagicMock(), name).table is name


@pytest.mark.parametrize('retries', [-1, 1.5, True])
def test_retries_must_be_a_non_negative_integer(retries):
    with pytest.raises(ValueError, match='retries'):
        wm.WatermarkStore(MagicMock(), retries=retries)


def test_ensure_table_quotes_the_name_and_lists_every_column():
    spark = MagicMock()
    res = wm.WatermarkStore(spark, '`odd.name`.wm').ensure_table()
    assert res.data == '`odd.name`.`wm`'
    statement = spark.sql.call_args.args[0]
    assert statement.startswith('CREATE TABLE IF NOT EXISTS `odd.name`.`wm` (')
    for name, _kind in wm._COLUMNS:
        assert f'`{name}`' in statement


def test_ensure_table_error_is_a_failed_result():
    spark = MagicMock()
    spark.sql.side_effect = RuntimeError('SCHEMA_NOT_FOUND')
    res = wm.WatermarkStore(spark).ensure_table()
    assert not res.success
    assert isinstance(res.exception, RuntimeError)


@pytest.mark.parametrize(
    ('kwargs', 'message'),
    [
        ({'pipeline': '', 'source': 's', 'value': 'v'}, 'pipeline'),
        ({'pipeline': 'p', 'source': None, 'value': 'v'}, 'source'),
        ({'pipeline': 'p', 'source': 's', 'value': ''}, 'value'),
        ({'pipeline': 'p', 'source': 's', 'value': 'v', 'start': 5}, 'start'),
        ({'pipeline': 'p', 'source': 's', 'value': 'v', 'run_id': 7}, 'run_id'),
    ],
)
def test_commit_rejects_bad_arguments_without_writing(kwargs, message):
    spark = MagicMock()
    res = wm.WatermarkStore(spark).commit(**kwargs)
    assert not res.success
    assert message in (res.error_message or '')
    spark.createDataFrame.assert_not_called()


def test_get_rejects_an_empty_key_without_reading():
    spark = MagicMock()
    res = wm.WatermarkStore(spark).get('p', '')
    assert not res.success
    spark.table.assert_not_called()


def test_window_passes_a_read_failure_through():
    spark = MagicMock()
    spark.table.side_effect = RuntimeError('TABLE_OR_VIEW_NOT_FOUND')
    res = wm.WatermarkStore(spark).window('p', 's')
    assert not res.success
    assert isinstance(res.exception, RuntimeError)


def test_both_stores_satisfy_the_protocol():
    assert isinstance(wm.WatermarkStore(MagicMock()), wm.WatermarkStoreProtocol)
    assert isinstance(wm.DirectWatermarkStore(MagicMock()), wm.WatermarkStoreProtocol)


# ── filter_watermark(window=...) argument checks ─────────────────────────────


def test_filter_watermark_rejects_window_together_with_bounds():
    with pytest.raises(ValueError, match='either window= or start/end'):
        filter_watermark(SimpleNamespace(columns=['ts']), '2026-01-01', window=('2026-01-01', None), column='ts')


def test_filter_watermark_rejects_a_window_that_is_not_a_pair():
    with pytest.raises(ValueError, match=r'\(start, end\) tuple'):
        filter_watermark(SimpleNamespace(columns=['ts']), window=('2026-01-01',), column='ts')  # type: ignore[arg-type]


# ── DIRECT store over the real orchestrator and a fake client ────────────────


class _FakeClient:
    """Answers each procedure from a queue of payloads, keyed by procedure label."""

    def __init__(self, answers: dict[str, list[object]]):
        self.answers = answers
        self.calls: list[tuple[str, tuple[object, ...]]] = []

    def execute_json(self, query, parameters, *, retryable=False, timeout=None, label=None):
        self.calls.append((label, tuple(parameters)))
        answer = self.answers[label].pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return None


_GET = 'omd.GetSourceControlValues'
_SET = 'omd.SetSourceControlValues'
_FOUND = {'SuccessIndicator': 'Y', 'SourceControlId': 9, 'StartValue': '2026-01-01', 'EndValue': '2026-02-01'}
_NONE = {
    'SuccessIndicator': 'N',
    'Metadata': {'MessageLog': '[{"severity":"ERROR","message":"No existing source control values found"}]'},
}
_SET_OK = {'SuccessIndicator': 'Y', 'SourceControlId': 10}


def _store(answers, **kwargs):
    client = _FakeClient(answers)
    return wm.DirectWatermarkStore(DirectOrchestrator(client=client), **kwargs), client


def test_direct_get_reads_the_end_value_by_module_code():
    store, client = _store({_GET: [_FOUND]})
    assert store.get('BATCH', 'MOD_ORDERS').data == '2026-02-01'
    assert client.calls == [(_GET, (None, None, 'MOD_ORDERS', 'N'))]


def test_direct_get_returns_the_default_when_no_window_is_recorded():
    store, _ = _store({_GET: [_NONE]})
    assert store.get('BATCH', 'MOD_ORDERS', default='0').data == '0'


def test_direct_get_returns_the_default_when_the_end_value_is_null():
    store, _ = _store({_GET: [{'SuccessIndicator': 'Y', 'SourceControlId': 9}]})
    assert store.get('BATCH', 'MOD_ORDERS').data is None


@pytest.mark.parametrize('answer', [ConnectionError('login timeout'), None])
def test_direct_get_fails_on_a_database_error_or_an_empty_payload(answer):
    store, _ = _store({_GET: [answer]})
    res = store.get('BATCH', 'MOD_ORDERS')
    assert not res.success


def _log(*entries: tuple[str, str]) -> dict[str, object]:
    items = ','.join(f'{{"severity":"{sev}","message":"{msg}"}}' for sev, msg in entries)
    return {'MessageLog': f'[{items}]'}


_NOT_FOUND = ('ERROR', 'No existing source control values found for Module Code MOD_ORDERS.')
_CAUGHT = ('CRITICAL', "Error in '[omd].[GetSourceControlValues]': Invalid object name 'omd.SOURCE_CONTROL'.")


@pytest.mark.parametrize(
    'answer',
    [
        # Database error caught by the procedure with THROW_ON_FAILURE off: 'N' plus a CRITICAL entry.
        {'SuccessIndicator': 'N', 'Metadata': _log(('INFO', 'Parameter @SuccessIndicator Exit Value'), _CAUGHT)},
        # A CRITICAL entry wins even next to the not-found message.
        {'SuccessIndicator': 'N', 'Metadata': _log(_NOT_FOUND, _CAUGHT)},
        # 'N' for another reason (a validation error), not the not-found message.
        {'SuccessIndicator': 'N', 'Metadata': _log(('ERROR', 'At least one key parameter is required.'))},
        # 'N' without any message log.
        {'SuccessIndicator': 'N'},
        # Malformed or missing indicators.
        {'SuccessIndicator': 'X', 'Metadata': _log(_NOT_FOUND)},
        {'SuccessIndicator': None, 'Metadata': _log(_NOT_FOUND)},
        {'Metadata': _log(_NOT_FOUND)},
    ],
    ids=[
        'caught-db-error',
        'not-found-and-critical',
        'other-error',
        'no-log',
        'indicator-x',
        'indicator-null',
        'no-indicator',
    ],
)
def test_direct_get_fails_unless_direct_reports_no_window(answer):
    """Regression: only DIRECT's own not-found answer may read as an empty store."""
    store, _ = _store({_GET: [answer]})
    assert not store.get('BATCH', 'MOD_ORDERS', default='0').success


def test_direct_get_treats_the_real_not_found_answer_as_no_window():
    store, _ = _store(
        {_GET: [{'SuccessIndicator': 'N', 'Metadata': _log(('INFO', 'Parameter @ModuleCode'), _NOT_FOUND)}]}
    )
    assert store.get('BATCH', 'MOD_ORDERS', default='0').data == '0'


def test_direct_window_and_commit_stop_on_a_caught_database_error():
    """Regression: a failed read must not yield an unbounded window or a commit from DIRECT_FIRST_START."""
    caught = {'SuccessIndicator': 'N', 'Metadata': _log(_CAUGHT)}
    store, client = _store({_GET: [caught, caught], _SET: [_SET_OK]}, module_instance_id=5)
    assert not store.window('BATCH', 'MOD_ORDERS', now=NOW).success
    assert not store.commit('BATCH', 'MOD_ORDERS', '2026-03-01').success
    assert [label for label, _ in client.calls] == [_GET, _GET]


def test_direct_window_uses_the_last_end_value():
    store, _ = _store({_GET: [{**_FOUND, 'EndValue': '2026-02-01T12:00:00+00:00'}]})
    res = store.window('BATCH', 'MOD_ORDERS', overlap=timedelta(hours=1), now=NOW)
    assert res.data == ('2026-02-01T11:00:00+00:00', NOW.isoformat())


def test_direct_window_first_run():
    store, _ = _store({_GET: [_NONE]})
    assert store.window('BATCH', 'MOD_ORDERS', now=NOW).data == (None, NOW.isoformat())


def test_direct_window_overflow_is_a_failed_result():
    store, _ = _store({_GET: [{**_FOUND, 'EndValue': '0001-01-01'}]})
    assert not store.window('BATCH', 'MOD_ORDERS', overlap=timedelta(days=1), now=NOW).success


def test_direct_commit_records_the_window_for_the_instance():
    store, client = _store({_SET: [_SET_OK]}, module_instance_id=1234)
    res = store.commit('BATCH', 'MOD_ORDERS', '2026-03-01', start='2026-02-01')
    assert res.success
    assert client.calls == [(_SET, (1234, '2026-02-01', '2026-03-01', 'N'))]


def test_direct_commit_run_id_overrides_the_store_instance():
    store, client = _store({_SET: [_SET_OK]}, module_instance_id=1)
    assert store.commit('BATCH', 'MOD_ORDERS', '2026-03-01', start='2026-02-01', run_id='77').success
    assert client.calls[0][1][0] == 77


def test_direct_commit_starts_at_the_last_end_value_by_default():
    store, client = _store({_GET: [_FOUND], _SET: [_SET_OK]}, module_instance_id=5)
    assert store.commit('BATCH', 'MOD_ORDERS', '2026-03-01').success
    assert client.calls[1] == (_SET, (5, '2026-02-01', '2026-03-01', 'N'))


def test_direct_commit_on_a_first_run_starts_at_directs_first_start():
    store, client = _store({_GET: [_NONE], _SET: [_SET_OK]}, module_instance_id=5)
    assert store.commit('BATCH', 'MOD_ORDERS', '2026-03-01').success
    assert client.calls[1] == (_SET, (5, wm.DIRECT_FIRST_START, '2026-03-01', 'N'))


def test_direct_commit_does_not_record_when_the_start_cannot_be_read():
    store, client = _store({_GET: [ConnectionError('down')]}, module_instance_id=5)
    assert not store.commit('BATCH', 'MOD_ORDERS', '2026-03-01').success
    assert [label for label, _ in client.calls] == [_GET]


def test_direct_commit_reports_a_failed_set():
    store, _ = _store({_SET: [{'SuccessIndicator': 'N'}]}, module_instance_id=5)
    res = store.commit('BATCH', 'MOD_ORDERS', '2026-03-01', start='2026-02-01')
    assert not res.success
    assert 'SetSourceControlValues' in (res.error_message or '')


@pytest.mark.parametrize(
    ('run_id', 'instance', 'message'),
    [
        (None, None, 'needs a module instance id'),
        ('abc', None, 'must be a DIRECT module instance id'),
        ('0', None, 'positive'),
    ],
)
def test_direct_commit_needs_a_valid_instance_id(run_id, instance, message):
    store, client = _store({}, module_instance_id=instance)
    res = store.commit('BATCH', 'MOD_ORDERS', '2026-03-01', start='x', run_id=run_id)
    assert not res.success
    assert message in (res.error_message or '')
    assert client.calls == []


@pytest.mark.parametrize('instance', [0, -3, True, '12'])
def test_direct_store_rejects_a_bad_module_instance_id(instance):
    with pytest.raises(ValueError, match='module_instance_id'):
        wm.DirectWatermarkStore(MagicMock(), module_instance_id=instance)

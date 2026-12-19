from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor

import pytest

from fabric_utils.result import Result


class _FakeSchema:
    def jsonValue(self):
        return {'type': 'struct', 'fields': [{'name': 'value', 'type': 'long'}]}


class FakeSparkDataFrame:
    schema = _FakeSchema()

    def explain(self, mode='simple'):
        print(f'== Physical Plan ({mode}) ==')
        print('FakeQueryExecution')

    def __init__(self):
        self.persist_calls = 0
        self.unpersist_calls = 0

    def persist(self):
        self.persist_calls += 1
        return self

    def unpersist(self):
        self.unpersist_calls += 1
        return self


def test_ok_failed_and_mutators():
    response = Result.ok({'k': 'v'}, metadata={'env': 'dev'}, message='done')
    assert response.success is True
    assert response.data == {'k': 'v'}
    assert response.metadata == {'env': 'dev'}
    assert response.messages == ['done']

    response.add_message('extra').set_metadata(stage='ingest')
    assert response.messages[-1] == 'extra'
    assert response.metadata['stage'] == 'ingest'

    failure = Result.failed('boom', data='partial', metadata={'trace': 'abc'})
    assert failure.success is False
    assert failure.error_message == 'boom'
    assert failure.data == 'partial'
    assert failure.metadata == {'trace': 'abc'}


def test_bool_reflects_success():
    assert bool(Result.ok('data')) is True
    assert bool(Result.failed('nope')) is False


def test_raise_for_error_and_from_exception():
    exc = ValueError('bad input')
    failure = Result.from_exception(exc)
    with pytest.raises(ValueError):
        failure.raise_for_error()

    success = Result.ok(42)
    assert success.raise_for_error() == 42


def test_unwrap_aliases_raise_for_error():
    assert Result.ok(7).unwrap() == 7
    with pytest.raises(RuntimeError, match='fail'):
        Result.failed('fail').unwrap()


def test_unwrap_or_returns_default_on_failure():
    assert Result.ok(10).unwrap_or(0) == 10
    assert Result.failed('err').unwrap_or(0) == 0
    assert Result.ok(None).unwrap_or('fallback') == 'fallback'


def test_map_transforms_data_on_success():
    original = Result.ok(5, message='source complete')
    original.duration_ms = 12.5
    doubled = original.map(lambda x: x * 2)
    assert doubled.success is True
    assert doubled.data == 10
    assert doubled.messages == ['source complete']
    assert doubled.messages is not original.messages
    assert doubled.duration_ms == 12.5

    with pytest.raises(ValueError, match='mapper failed'):
        Result.ok(5).map(lambda _: (_ for _ in ()).throw(ValueError('mapper failed')))

    failure = Result.failed('err', metadata={'k': 'v'})
    mapped = failure.map(lambda x: x * 2)
    assert mapped.success is False
    assert mapped.error_message == 'err'


def test_and_then_chains_result_returning_functions():
    def validate(x):
        if x > 0:
            return Result.ok(x)
        return Result.failed('must be positive')

    assert Result.ok(5).and_then(validate).success is True
    assert Result.ok(-1).and_then(validate).success is False
    assert Result.ok(-1).and_then(validate).error_message == 'must be positive'

    failure = Result.failed('upstream')
    assert failure.and_then(validate).error_message == 'upstream'


def test_wrap_handles_plain_results_and_existing_responses():
    def add(a, b):
        return a + b

    wrapped = Result.wrap(add, 2, 3)
    assert wrapped.success is True
    assert wrapped.data == 5
    assert wrapped.duration_ms is not None

    def returning_response():
        return Result.ok('ready')

    reuse = Result.wrap(returning_response)
    assert reuse.data == 'ready'
    assert reuse.duration_ms is not None

    failure = Result.failed('already failed', metadata={'step': 'load'})
    assert Result.wrap(lambda: failure) is failure


def test_wrap_captures_the_original_exception():
    expected = ValueError('invalid input')

    def fail():
        raise expected

    response = Result.wrap(fail)
    assert response.success is False
    assert response.exception is expected


def _run(coro):
    """Run *coro* in a fresh event loop on a worker thread.

    ``asyncio.run`` refuses to start inside a running loop, and the in-Fabric runner calls pytest from the notebook
    kernel, whose loop is already running.
    """
    with ThreadPoolExecutor(max_workers=1) as pool:
        return pool.submit(asyncio.run, coro).result()


def test_wrap_async_handles_coroutines():
    async def do_work(delay: float):
        await asyncio.sleep(delay)
        return 'done'

    response = _run(Result.wrap_async(do_work, 0))
    assert response.success is True
    assert response.data == 'done'
    assert response.duration_ms is not None


def test_run_helper_works_inside_a_running_loop():
    # Regression: in Fabric the notebook kernel's loop is running, and asyncio.run raised RuntimeError.
    async def do_work():
        return 'done'

    async def caller():
        asyncio.get_running_loop()  # raises unless a loop is running here
        return _run(Result.wrap_async(do_work))

    # caller itself goes through _run: a bare asyncio.run here fails in Fabric, where the kernel's loop is running.
    response = _run(caller())
    assert response.success is True
    assert response.data == 'done'


def test_wrap_async_captures_the_original_exception():
    expected = RuntimeError('async failure')

    async def fail():
        raise expected

    response = _run(Result.wrap_async(fail))
    assert response.success is False
    assert response.exception is expected


def test_wrap_spark_action_success_captures_diagnostics():
    df = FakeSparkDataFrame()

    def collect_action(frame):
        assert frame is df
        return {'rows': 1}

    response = Result.wrap_spark_action(
        df,
        action=collect_action,
        action_name='collect',
        cache_dataframe=True,
        capture_plan=True,
    )

    assert response.success is True
    assert response.data == {'rows': 1}
    assert response.metadata['spark_action'] == 'collect'
    assert 'fields' in response.metadata['spark_schema']
    assert 'FakeQueryExecution' in response.metadata['spark_plan']
    assert '(formatted)' in response.metadata['spark_plan']
    assert 'spark_partition_count' not in response.metadata
    assert df.persist_calls == 1
    assert df.unpersist_calls == 1


def test_wrap_spark_action_failure_keeps_metadata():
    df = FakeSparkDataFrame()

    def boom(_):
        raise RuntimeError('boom')

    response = Result.wrap_spark_action(
        lambda: df,
        action=boom,
        action_name='count',
        metadata={'job': 'unit-test'},
    )

    assert response.success is False
    assert response.error_message == 'boom'
    assert isinstance(response.exception, RuntimeError)
    assert response.metadata['job'] == 'unit-test'
    assert response.metadata['spark_action'] == 'count'


def test_wrap_spark_action_builder_captures_exception():
    expected = RuntimeError('builder failed')

    def fail_builder():
        raise expected

    response = Result.wrap_spark_action(fail_builder, action=lambda frame: 1)
    assert response.success is False
    assert response.exception is expected


def test_spark_schema_without_json_value_is_omitted():
    class JsonMethodOnlySchema:
        def json(self):
            return '{"type": "struct"}'

    class MethodSchemaDataFrame(FakeSparkDataFrame):
        schema = JsonMethodOnlySchema()

    response = Result.wrap_spark_action(MethodSchemaDataFrame(), action=lambda df: 1)
    assert response.success is True
    assert 'spark_schema' not in response.metadata


def test_spark_action_never_accesses_rdd_or_emits_partition_metadata():
    """Spark actions avoid the unsupported DataFrame.rdd API."""

    class ConnectLikeDataFrame(FakeSparkDataFrame):
        @property
        def rdd(self):
            raise AssertionError('DataFrame.rdd must not be accessed')

    response = Result.wrap_spark_action(
        ConnectLikeDataFrame(),
        action=lambda df: 1,
    )
    assert response.success is True
    assert 'spark_partition_count' not in response.metadata

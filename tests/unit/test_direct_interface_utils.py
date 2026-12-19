from __future__ import annotations

import json
from unittest.mock import patch

import pytest

from fabric_utils.direct_interface.retry import RetryPolicy
from fabric_utils.direct_interface.utils import (
    DirectDatabaseClient,
    DirectQueryResult,
    run_direct_call,
    run_direct_query,
)


class _PyodbcError(Exception):
    """pyodbc-style error: args = (sqlstate, message)."""


class _Cursor:
    """Fake cursor that replays a list of result sets (each: (description, rows))."""

    def __init__(self, result_sets=None, *, fail_with: Exception | list[Exception] | None = None):
        self.result_sets = result_sets if result_sets is not None else [((('Value',),), [(42,)])]
        self.fail_with = fail_with
        self.closed = False
        self.queries: list[tuple[str, tuple]] = []
        self._index = 0
        self.description = None

    def execute(self, query: str, *params):
        self.queries.append((query, params))
        if self.fail_with:
            if isinstance(self.fail_with, list):
                if self.fail_with:
                    raise self.fail_with.pop(0)
            else:
                raise self.fail_with
        self._index = 0
        self.description = self.result_sets[0][0] if self.result_sets else None

    def fetchall(self):
        return list(self.result_sets[self._index][1])

    def nextset(self):
        self._index += 1
        if self._index < len(self.result_sets):
            self.description = self.result_sets[self._index][0]
            return True
        self.description = None
        return False

    def close(self):
        self.closed = True


class _Connection:
    def __init__(self, cursor: _Cursor):
        self.cursor_obj = cursor
        self.commits = 0
        self.rollbacks = 0
        self.closed = False
        self.invalidated = False
        self.timeout = 300
        self.timeout_history: list[int] = []

    def __setattr__(self, name, value):
        if name == 'timeout' and 'timeout_history' in self.__dict__:
            self.timeout_history.append(value)
        object.__setattr__(self, name, value)

    def cursor(self):
        return self.cursor_obj

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        self.closed = True

    def invalidate(self):
        self.invalidated = True


class _Engine:
    def __init__(self, *connections: _Connection):
        self.connections = list(connections)
        self.calls = 0

    def raw_connection(self):
        self.calls += 1
        if len(self.connections) == 1:
            return self.connections[0]
        return self.connections.pop(0)


def _client(engine, **kwargs) -> DirectDatabaseClient:
    kwargs.setdefault('retry_policy', RetryPolicy(max_attempts=3, base_delay=0, jitter=0, sleep=lambda _s: None))
    return DirectDatabaseClient(engine=engine, **kwargs)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# DirectQueryResult
# ---------------------------------------------------------------------------
def test_first_value_as_json_concatenates_split_for_json_rows():
    document = {'SuccessIndicator': 'Y', 'Metadata': {'MessageLog': 'x' * 5000}}
    text = json.dumps(document)
    chunks = [text[i : i + 2033] for i in range(0, len(text), 2033)]
    assert len(chunks) > 1
    result = DirectQueryResult(columns=('JSON_F52E2B61-18A1-11d1-B105-00805F49916B',), rows=[(c,) for c in chunks])

    assert result.first_value_as_json() == document
    assert result.concatenated_text() == text


def test_first_value_as_json_single_row_and_bytes():
    assert DirectQueryResult(columns=('j',), rows=[('{"a": 1}',)]).first_value_as_json() == {'a': 1}
    assert DirectQueryResult(columns=('j',), rows=[(b'{"a": 2}',)]).first_value_as_json() == {'a': 2}
    assert DirectQueryResult(columns=('j',), rows=[]).first_value_as_json() is None
    assert DirectQueryResult(columns=('j',), rows=[(None,)]).first_value_as_json() is None
    assert DirectQueryResult(columns=('j',), rows=[('   ',)]).first_value_as_json() is None
    assert DirectQueryResult(columns=('j',), rows=[({'pre': 'parsed'},)]).first_value_as_json() == {'pre': 'parsed'}


def test_first_value_as_json_rejects_non_text():
    with pytest.raises(ValueError, match='JSON text'):
        DirectQueryResult(columns=('j',), rows=[(123,)]).first_value_as_json()


# ---------------------------------------------------------------------------
# DirectDatabaseClient.execute
# ---------------------------------------------------------------------------
def test_execute_uses_engine_and_collects_multiple_result_sets():
    cursor = _Cursor(
        result_sets=[
            ((('Id',), ('Name',)), [(1, 'a'), (2, 'b')]),
            ((('Value',),), [(42,)]),
        ]
    )
    conn = _Connection(cursor)
    engine = _Engine(conn)
    client = _client(engine)

    results = client.execute('SELECT 1; SELECT 2', (7, 'x'))

    assert engine.calls == 1
    assert cursor.queries == [('SELECT 1; SELECT 2', (7, 'x'))]
    assert [r.columns for r in results] == [('Id', 'Name'), ('Value',)]
    assert results[0].rows == [(1, 'a'), (2, 'b')]
    assert results[1].rows == [(42,)]
    assert conn.commits == 1
    assert conn.rollbacks == 0
    assert conn.closed is True
    assert cursor.closed is True
    assert client.last_attempts == 1


def test_execute_rolls_back_and_closes_on_error():
    cursor = _Cursor(fail_with=_PyodbcError('42000', 'Syntax error (102) (SQLExecDirectW)'))
    conn = _Connection(cursor)
    client = _client(_Engine(conn))

    with pytest.raises(_PyodbcError):
        client.execute('BAD SQL')

    assert conn.rollbacks == 1
    assert conn.commits == 0
    assert conn.closed is True
    assert cursor.closed is True


def test_non_retryable_statement_is_not_retried_on_transient_error():
    transient = _PyodbcError('08S01', 'Communication link failure (10054) (SQLExecDirectW)')
    cursor = _Cursor(fail_with=transient)
    conn = _Connection(cursor)
    engine = _Engine(conn)
    client = _client(engine)

    with pytest.raises(_PyodbcError):
        client.execute('EXEC omd.NotIdempotent')

    assert len(cursor.queries) == 1
    assert engine.calls == 1
    assert client.last_attempts == 1


def test_retryable_statement_retries_transient_errors_with_backoff():
    transient = _PyodbcError('40613', 'Database unavailable (40613) (SQLExecDirectW)')
    cursor = _Cursor(fail_with=[transient, transient])
    conns = [_Connection(cursor), _Connection(cursor), _Connection(cursor)]
    engine = _Engine(*conns)
    sleeps: list[float] = []
    client = _client(engine, retry_policy=RetryPolicy(max_attempts=3, base_delay=0.25, jitter=0, sleep=sleeps.append))

    results = client.execute('EXEC omd.Idempotent', retryable=True)

    assert results[0].rows == [(42,)]
    assert len(cursor.queries) == 3
    assert engine.calls == 3
    assert sleeps == [0.25, 0.5]
    assert client.last_attempts == 3
    assert all(c.closed for c in conns)
    assert [c.rollbacks for c in conns] == [1, 1, 0]


def test_retryable_statement_gives_up_after_max_attempts():
    transient = _PyodbcError('HYT00', 'Query timeout expired (0) (SQLExecDirectW)')
    cursor = _Cursor(fail_with=transient)
    engine = _Engine(_Connection(cursor))
    client = _client(engine, retry_policy=RetryPolicy(max_attempts=2, base_delay=0, jitter=0, sleep=lambda _s: None))

    with pytest.raises(_PyodbcError):
        client.execute('EXEC omd.Idempotent', retryable=True)

    assert len(cursor.queries) == 2


def test_retryable_statement_does_not_retry_non_transient():
    cursor = _Cursor(fail_with=_PyodbcError('23000', 'PRIMARY KEY violation (2627) (SQLExecDirectW)'))
    client = _client(_Engine(_Connection(cursor)))

    with pytest.raises(_PyodbcError):
        client.execute('EXEC omd.Idempotent', retryable=True)

    assert len(cursor.queries) == 1


def test_timeout_is_applied_and_restored():
    conn = _Connection(_Cursor())
    client = _client(_Engine(conn))

    client.execute('SELECT 1', timeout=15)

    assert conn.timeout_history == [15, 300]
    assert conn.timeout == 300


def test_timeout_none_leaves_connection_default():
    conn = _Connection(_Cursor())
    client = _client(_Engine(conn))

    client.execute('SELECT 1')

    assert conn.timeout_history == []


# ---------------------------------------------------------------------------
# Context manager
# ---------------------------------------------------------------------------
def test_context_manager_holds_single_connection_and_closes_on_exit():
    cursor = _Cursor()
    conn = _Connection(cursor)
    engine = _Engine(conn)

    with _client(engine) as client:
        client.execute('SELECT 1')
        client.execute('SELECT 2')
        assert engine.calls == 1
        assert conn.closed is False
        assert conn.commits == 2

    assert conn.closed is True
    assert client.closed is True
    with pytest.raises(RuntimeError, match='closed'):
        client.execute('SELECT 3')
    with pytest.raises(RuntimeError, match='closed'):
        client.__enter__()


def test_context_manager_invalidates_held_connection_on_transient_error():
    transient = _PyodbcError('08S01', 'Communication link failure (10054)')
    cursor = _Cursor(fail_with=[transient])
    dead = _Connection(cursor)
    fresh = _Connection(cursor)
    engine = _Engine(dead, fresh)

    with _client(engine) as client:
        results = client.execute('EXEC omd.Idempotent', retryable=True)
        assert results[0].rows == [(42,)]
        assert dead.invalidated is True
        assert dead.rollbacks == 1
        assert fresh.commits == 1
        assert engine.calls == 2

    assert fresh.closed is True


def test_close_is_idempotent_outside_context():
    conn = _Connection(_Cursor())
    client = _client(_Engine(conn))
    client.close()
    client.close()
    assert client.closed is True
    assert conn.closed is False  # nothing was held


# ---------------------------------------------------------------------------
# Convenience helpers and deprecations
# ---------------------------------------------------------------------------
def test_execute_scalar_and_json():
    cursor = _Cursor(result_sets=[((('n',),), [(1,)]), ((('j',),), [('{"SuccessIndicator": "Y"}',)])])
    client = _client(_Engine(_Connection(cursor)))

    assert client.execute_scalar('q') == '{"SuccessIndicator": "Y"}'
    assert client.execute_json('q') == {'SuccessIndicator': 'Y'}


def test_execute_json_invalid_payload_raises_value_error():
    cursor = _Cursor(result_sets=[((('j',),), [('not json',)])])
    client = _client(_Engine(_Connection(cursor)))

    with pytest.raises(ValueError, match='did not return valid JSON'):
        client.execute_json('q')


def test_run_direct_call_and_query_use_shared_client():
    cursor = _Cursor(result_sets=[((('a',),), [(1,), (2,)]), ((('b',),), [('x',)])])
    engine = _Engine(_Connection(cursor))

    with patch('fabric_utils.direct_interface.utils.DirectEngineFactory.shared') as shared:
        shared.return_value.get_engine.return_value = engine
        shared.return_value.retry_policy = RetryPolicy(max_attempts=1)
        assert run_direct_call('q', (1,)) == ('x',)
        assert run_direct_query('q') == [[(1,), (2,)], [('x',)]]

    assert shared.call_count == 2
    assert engine.calls == 2


def test_execute_logging_does_not_include_parameter_values(caplog):
    cursor = _Cursor()
    client = _client(_Engine(_Connection(cursor)), debug=True)

    with caplog.at_level('DEBUG', logger='fabric_utils.direct_interface.utils'):
        client.execute('EXEC omd.Proc ?, ?', ('super-secret-value', 'token-value'), label='omd.Proc')

    joined = ' '.join(record.getMessage() for record in caplog.records)
    assert 'super-secret-value' not in joined
    assert 'token-value' not in joined
    assert 'omd.Proc' in joined
    assert 'attempt 1' in joined

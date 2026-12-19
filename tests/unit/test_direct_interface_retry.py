from __future__ import annotations

import pytest

from fabric_utils.direct_interface.retry import (
    TRANSIENT_ERROR_NUMBERS,
    TRANSIENT_SQLSTATES,
    RetryPolicy,
    is_transient_error,
    retry_call,
)


class _PyodbcLikeError(Exception):
    """Mimics pyodbc.Error args: (sqlstate, message)."""


class _Wrapped(Exception):
    def __init__(self, orig: BaseException):
        super().__init__(str(orig))
        self.orig = orig


# ---------------------------------------------------------------------------
# is_transient_error
# ---------------------------------------------------------------------------
@pytest.mark.parametrize('sqlstate', sorted(TRANSIENT_SQLSTATES))
def test_transient_sqlstates(sqlstate):
    exc = _PyodbcLikeError(sqlstate, '[Microsoft][ODBC Driver 18 for SQL Server]boom (0) (SQLDriverConnect)')
    assert is_transient_error(exc) is True


@pytest.mark.parametrize('number', sorted(TRANSIENT_ERROR_NUMBERS))
def test_transient_error_numbers(number):
    exc = _PyodbcLikeError(
        '42000',
        f'[Microsoft][ODBC Driver 18 for SQL Server][SQL Server]Database unavailable. ({number}) (SQLExecDirectW)',
    )
    assert is_transient_error(exc) is True


def test_non_transient_errors_are_not_retried():
    assert is_transient_error(_PyodbcLikeError('42S02', "Invalid object name 'x'. (208) (SQLExecDirectW)")) is False
    assert is_transient_error(_PyodbcLikeError('28000', 'Login failed for user. (18456) (SQLDriverConnect)')) is False
    assert is_transient_error(ValueError('plain')) is False


def test_sqlstate_match_is_case_insensitive():
    assert is_transient_error(_PyodbcLikeError('hyt00', 'Query timeout expired (0)')) is True


def test_unwraps_sqlalchemy_orig_and_cause():
    inner = _PyodbcLikeError('08S01', 'Communication link failure (10054)')
    assert is_transient_error(_Wrapped(inner)) is True

    try:
        try:
            raise inner
        except _PyodbcLikeError as exc:
            raise RuntimeError('wrapped') from exc
    except RuntimeError as chained:
        assert is_transient_error(chained) is True


def test_data_value_in_parentheses_is_not_an_error_number():
    exc = Exception(
        '23000', 'Violation of UNIQUE KEY constraint. The duplicate key value is (64). (2627) (SQLExecDirectW)'
    )
    assert not is_transient_error(exc)


def test_driver_error_number_suffix_is_transient():
    assert is_transient_error(Exception('HY000', '[SQL Server]Database is unavailable. (40613) (SQLExecDirectW)'))
    assert not is_transient_error(Exception('HY000', 'something (40613) happened'))


def test_policy_is_re_exported_from_shared_module():
    from fabric_utils.utils import _retry

    assert RetryPolicy is _retry.RetryPolicy


def test_retry_call_defaults_to_transient_sql_errors():
    sleeps: list[float] = []
    policy = RetryPolicy(max_attempts=2, base_delay=0, jitter=0, sleep=sleeps.append)

    def op(attempt: int):
        if attempt == 1:
            raise _PyodbcLikeError('08001', 'cannot connect (53)')
        return 'ok'

    assert retry_call(op, policy=policy) == 'ok'
    assert len(sleeps) == 1

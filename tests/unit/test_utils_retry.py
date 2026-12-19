from __future__ import annotations

import random

import pytest

from fabric_utils.utils._retry import RetryPolicy, is_delta_conflict, retry_call


def _always(exc: BaseException) -> bool:
    return True


class _StateError(Exception):
    """Carries (sqlstate, message) args."""


# ---------------------------------------------------------------------------
# RetryPolicy
# ---------------------------------------------------------------------------
def test_policy_validation():
    with pytest.raises(ValueError):
        RetryPolicy(max_attempts=0)
    with pytest.raises(ValueError):
        RetryPolicy(jitter=2)
    with pytest.raises(ValueError):
        RetryPolicy(base_delay=-1)


def test_backoff_doubles_and_caps_without_jitter():
    policy = RetryPolicy(base_delay=1.0, max_delay=5.0, jitter=0)
    assert [policy.backoff(n) for n in (1, 2, 3, 4)] == [1.0, 2.0, 4.0, 5.0]


def test_backoff_jitter_stays_within_bounds():
    policy = RetryPolicy(base_delay=2.0, max_delay=100.0, jitter=0.25)
    rng = random.Random(1234)
    for attempt in (1, 2, 3):
        base = 2.0 * 2 ** (attempt - 1)
        for _ in range(50):
            delay = policy.backoff(attempt, rng=rng)
            assert base * 0.75 <= delay <= base * 1.25


# ---------------------------------------------------------------------------
# retry_call
# ---------------------------------------------------------------------------
def _zero_sleep_policy(max_attempts=3):
    sleeps: list[float] = []
    policy = RetryPolicy(max_attempts=max_attempts, base_delay=0.5, jitter=0, sleep=sleeps.append)
    return policy, sleeps


def test_retry_call_retries_transient_until_success():
    policy, sleeps = _zero_sleep_policy(3)
    attempts: list[int] = []

    def op(attempt: int):
        attempts.append(attempt)
        if attempt < 3:
            raise _StateError('08001', 'cannot connect (53)')
        return 'ok'

    assert retry_call(op, policy=policy, description='test', is_retryable=_always) == 'ok'
    assert attempts == [1, 2, 3]
    assert sleeps == [0.5, 1.0]


def test_retry_call_gives_up_after_max_attempts():
    policy, sleeps = _zero_sleep_policy(3)
    calls = 0

    def op(attempt: int):
        nonlocal calls
        calls += 1
        raise _StateError('40613', 'Database unavailable (40613) (SQLDriverConnect)')

    with pytest.raises(_StateError):
        retry_call(op, policy=policy, is_retryable=lambda e: isinstance(e, _StateError) and e.args[0] != '42000')
    assert calls == 3
    assert len(sleeps) == 2


def test_retry_call_does_not_retry_non_transient():
    policy, sleeps = _zero_sleep_policy(5)
    calls = 0

    def op(attempt: int):
        nonlocal calls
        calls += 1
        raise _StateError('42000', 'Syntax error (102)')

    with pytest.raises(_StateError):
        retry_call(op, policy=policy, is_retryable=lambda e: isinstance(e, _StateError) and e.args[0] != '42000')
    assert calls == 1
    assert sleeps == []


def test_retry_call_single_attempt_policy_never_sleeps():
    policy, sleeps = _zero_sleep_policy(1)
    calls = 0

    def op(attempt: int):
        nonlocal calls
        calls += 1
        raise _StateError('08001', 'transient (0)')

    with pytest.raises(_StateError):
        retry_call(op, policy=policy, is_retryable=lambda e: isinstance(e, _StateError) and e.args[0] != '42000')
    assert calls == 1
    assert sleeps == []


def test_retry_call_custom_predicate():
    policy, _ = _zero_sleep_policy(2)
    calls = 0

    def op(attempt: int):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise KeyError('x')
        return calls

    assert retry_call(op, policy=policy, is_retryable=lambda exc: isinstance(exc, KeyError)) == 2


# ---------------------------------------------------------------------------
# is_delta_conflict
# ---------------------------------------------------------------------------
def _named(name: str, message: str = 'boom') -> Exception:
    return type(name, (Exception,), {})(message)


@pytest.mark.parametrize(
    'name',
    [
        'ConcurrentAppendException',
        'ConcurrentDeleteReadException',
        'ConcurrentDeleteDeleteException',
        'MetadataChangedException',
    ],
)
def test_delta_conflicts_match_by_class_name(name):
    assert is_delta_conflict(_named(name)) is True


def test_delta_conflict_matches_subclass_via_mro():
    base = type('ConcurrentAppendException', (Exception,), {})
    assert is_delta_conflict(type('Custom', (base,), {})('x')) is True


@pytest.mark.parametrize(
    'text',
    [
        'io.delta.exceptions.ConcurrentAppendException: Files were added to the root of the table',
        'py4j.protocol.Py4JJavaError: org.apache.spark.SparkException ... MetadataChangedException: metadata changed',
        '[DELTA_CONCURRENT] io.delta.exceptions.ConcurrentDeleteReadException',
    ],
)
def test_delta_conflict_matches_wrapped_message(text):
    assert is_delta_conflict(RuntimeError(text)) is True


@pytest.mark.parametrize(
    'name',
    ['ConcurrentTransactionException', 'ProtocolChangedException', 'AnalysisException', 'ValueError'],
)
def test_non_retryable_delta_errors_are_rejected(name):
    assert is_delta_conflict(_named(name)) is False
    assert is_delta_conflict(RuntimeError(f'io.delta.exceptions.{name}: nope')) is False


def test_delta_conflict_name_must_be_a_whole_word():
    assert is_delta_conflict(RuntimeError('MyConcurrentAppendExceptionLike')) is False


def test_retry_call_retries_delta_conflict_only():
    sleeps: list[float] = []
    policy = RetryPolicy(max_attempts=3, base_delay=0, jitter=0, sleep=sleeps.append)

    def op(attempt: int):
        if attempt < 2:
            raise _named('ConcurrentAppendException')
        return attempt

    assert retry_call(op, policy=policy, is_retryable=is_delta_conflict) == 2

    def bad(attempt: int):
        raise _named('ProtocolChangedException')

    with pytest.raises(Exception, match='boom'):
        retry_call(bad, policy=policy, is_retryable=is_delta_conflict)


def test_retry_after_attribute_raises_the_delay():
    sleeps: list[float] = []
    policy = RetryPolicy(max_attempts=3, base_delay=1.0, jitter=0, sleep=sleeps.append)

    class _Throttled(Exception):
        retry_after = 9.0

    def op(attempt: int):
        if attempt < 3:
            raise _Throttled('slow down')
        return 'ok'

    assert retry_call(op, policy=policy, is_retryable=_always) == 'ok'
    assert sleeps == [9.0, 9.0]  # backoff would be 1.0 then 2.0; the larger Retry-After wins

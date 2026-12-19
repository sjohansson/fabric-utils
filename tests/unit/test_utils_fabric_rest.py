from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import pytest

from fabric_utils.utils._fabric_rest import (
    FABRIC_API_BASE_URL,
    FabricApiError,
    FabricOperationError,
    FabricRestClient,
)
from fabric_utils.utils._retry import RetryPolicy

BASE = FABRIC_API_BASE_URL


@dataclass
class FakeResponse:
    status_code: int = 200
    body: Any = None
    headers: dict[str, str] = field(default_factory=dict)

    @property
    def text(self) -> str:
        return str(self.body) if self.body is not None else ''

    def json(self) -> Any:
        if self.body is None:
            raise ValueError('no body')
        return self.body


class FakeSession:
    def __init__(self, responses: list[FakeResponse]) -> None:
        self.responses = list(responses)
        self.calls: list[dict[str, Any]] = []

    def request(self, method: str, url: str, **kwargs: Any) -> FakeResponse:
        self.calls.append({'method': method, 'url': url, **kwargs})
        if not self.responses:
            raise AssertionError(f'unexpected request {method} {url}')
        return self.responses.pop(0)


class FakeCredential:
    def __init__(self) -> None:
        self.n = 0
        self.cleared = 0
        self.scopes: list[tuple[str, ...]] = []

    def get_token(self, *scopes: str) -> Any:
        self.n += 1
        self.scopes.append(scopes)
        return type('Tok', (), {'token': f'tok{self.n}', 'expires_on': 0})()

    def clear_cache(self) -> None:
        self.cleared += 1


def _client(responses, max_attempts=4):
    session = FakeSession(responses)
    sleeps: list[float] = []
    cred = FakeCredential()
    policy = RetryPolicy(max_attempts=max_attempts, base_delay=1.0, max_delay=60.0, jitter=0, sleep=sleeps.append)
    return FabricRestClient(cred, session=session, policy=policy), session, sleeps, cred


def test_request_adds_bearer_and_builds_url():
    client, session, _, cred = _client([FakeResponse(200, {'ok': True})])
    assert client.get_json('/workspaces/x') == {'ok': True}
    call = session.calls[0]
    assert call['url'] == f'{BASE}/workspaces/x'
    assert call['headers']['Authorization'] == 'Bearer tok1'
    assert call['timeout'] == client.timeout_s
    assert cred.scopes[0] == ('https://api.fabric.microsoft.com/.default',)


def test_absolute_url_on_base_origin_is_unchanged():
    client, session, _, _ = _client([FakeResponse(200, {})])
    client.get_json('https://API.fabric.microsoft.com/v1/workspaces?continuationToken=t')
    assert session.calls[0]['url'] == 'https://API.fabric.microsoft.com/v1/workspaces?continuationToken=t'


@pytest.mark.parametrize(
    'url',
    [
        'https://example.test/v1/workspaces',
        'http://api.fabric.microsoft.com/v1/workspaces',
        'https://api.fabric.microsoft.com.example.test/v1/workspaces',
        'https://api.fabric.microsoft.com:8443/v1/workspaces',
    ],
)
def test_absolute_url_outside_base_origin_is_refused_before_sending(url):
    """Regression: the bearer token was attached to any absolute URL, including plain HTTP and foreign hosts."""
    client, session, _, cred = _client([FakeResponse(200, {})])
    with pytest.raises(ValueError, match='refusing to send the bearer token'):
        client.get_json(url)
    assert session.calls == []
    assert cred.n == 0


def test_paginate_refuses_foreign_continuation_uri():
    client, session, _, _ = _client(
        [FakeResponse(200, {'value': [{'id': 1}], 'continuationUri': 'https://evil.test/v1/workspaces?t=1'})]
    )
    with pytest.raises(ValueError, match=r'evil\.test'):
        list(client.paginate('workspaces', 'value'))
    assert len(session.calls) == 1


def test_json_body_that_does_not_decode_raises():
    """Regression: a malformed non-empty body was read as ``{}`` and ended paging as if it were the last page."""

    class TruncatedResponse(FakeResponse):
        def json(self) -> Any:
            raise ValueError('truncated')

    client, _, _, _ = _client([TruncatedResponse(200, '{"value": [')])
    with pytest.raises(ValueError, match='truncated'):
        client.get_json('workspaces')


def test_request_retries_429_with_retry_after_then_5xx_backoff():
    client, session, sleeps, _ = _client(
        [FakeResponse(429, None, {'Retry-After': '7'}), FakeResponse(503, None), FakeResponse(200, {'done': 1})]
    )
    assert client.get_json('x') == {'done': 1}
    assert len(session.calls) == 3
    assert sleeps == [7.0, 2.0]


def test_request_gives_up_after_max_attempts():
    client, session, sleeps, _ = _client([FakeResponse(429, None)] * 3, max_attempts=3)
    with pytest.raises(FabricApiError) as exc:
        client.request('GET', 'x')
    assert exc.value.status == 429
    assert len(session.calls) == 3
    assert len(sleeps) == 2


def test_non_retryable_status_raises_immediately():
    client, session, sleeps, _ = _client([FakeResponse(403, {'errorCode': 'InsufficientPrivileges'})])
    with pytest.raises(FabricApiError, match='HTTP 403'):
        client.request('GET', 'x')
    assert len(session.calls) == 1
    assert sleeps == []


def test_401_refreshes_token_once():
    client, session, _, cred = _client([FakeResponse(401, None), FakeResponse(200, {'ok': 1})])
    assert client.get_json('x') == {'ok': 1}
    assert cred.cleared == 1
    assert [c['headers']['Authorization'] for c in session.calls] == ['Bearer tok1', 'Bearer tok2']


def test_second_401_raises():
    client, _, _, _ = _client([FakeResponse(401, None), FakeResponse(401, None)])
    with pytest.raises(FabricApiError, match='HTTP 401'):
        client.request('GET', 'x')


def test_paginate_follows_continuation_token_and_ignores_null():
    client, session, _, _ = _client(
        [
            FakeResponse(200, {'value': [{'id': 1}], 'continuationToken': 'abc'}),
            FakeResponse(200, {'value': [{'id': 2}], 'continuationToken': 'null'}),
        ]
    )
    assert list(client.paginate('items', 'value', params={'type': 'Lakehouse'})) == [{'id': 1}, {'id': 2}]
    assert session.calls[0]['params'] == {'type': 'Lakehouse'}
    assert session.calls[1]['params'] == {'type': 'Lakehouse', 'continuationToken': 'abc'}


def test_paginate_prefers_continuation_uri():
    client, session, _, _ = _client(
        [
            FakeResponse(200, {'value': [{'id': 1}], 'continuationToken': 't', 'continuationUri': f'{BASE}/items?c=t'}),
            FakeResponse(200, {'value': [{'id': 2}]}),
        ]
    )
    assert [i['id'] for i in client.paginate('items', 'value')] == [1, 2]
    assert session.calls[1]['url'] == f'{BASE}/items?c=t'
    assert 'params' not in session.calls[1]


def test_long_operation_synchronous_response_is_returned():
    client, session, _, _ = _client([FakeResponse(200, {'id': 'x'})])
    assert client.run_long_operation('POST', 'items') == {'id': 'x'}
    assert len(session.calls) == 1


def test_long_operation_polls_until_succeeded():
    op = 'op-1'
    client, session, sleeps, _ = _client(
        [
            FakeResponse(
                202, None, {'Location': f'{BASE}/operations/{op}', 'x-ms-operation-id': op, 'Retry-After': '20'}
            ),
            FakeResponse(200, {'status': 'Running'}, {'Retry-After': '10'}),
            FakeResponse(200, {'status': 'Succeeded'}),
        ]
    )
    result = client.run_long_operation('POST', 'items')
    assert result == {'status': 'Succeeded'}
    assert session.calls[1]['url'] == f'{BASE}/operations/{op}'
    assert sleeps == [20.0, 10.0]


def test_long_operation_uses_operation_id_header_and_fetches_result():
    client, session, _, _ = _client(
        [
            FakeResponse(202, None, {'x-ms-operation-id': 'op-2'}),
            FakeResponse(200, {'status': 'Succeeded'}),
            FakeResponse(200, {'definition': 'd'}),
        ]
    )
    assert client.run_long_operation('POST', 'items', fetch_result=True) == {'definition': 'd'}
    assert session.calls[1]['url'] == f'{BASE}/operations/op-2'
    assert session.calls[2]['url'] == f'{BASE}/operations/op-2/result'


def test_long_operation_failure_and_missing_headers():
    client, _, _, _ = _client(
        [
            FakeResponse(202, None, {'x-ms-operation-id': 'op'}),
            FakeResponse(200, {'status': 'Failed', 'error': {'e': 1}}),
        ]
    )
    with pytest.raises(FabricOperationError, match='Failed'):
        client.run_long_operation('POST', 'items')

    client, _, _, _ = _client([FakeResponse(202, None, {})])
    with pytest.raises(FabricOperationError, match='without Location'):
        client.run_long_operation('POST', 'items')


def test_long_operation_times_out():
    clock = iter([0.0, 0.0, 5000.0])
    client, _, _, _ = _client(
        [FakeResponse(202, None, {'x-ms-operation-id': 'op'}), FakeResponse(200, {'status': 'Running'})]
    )
    with pytest.raises(FabricOperationError, match='did not finish'):
        client.run_long_operation('POST', 'items', timeout_s=60, monotonic=lambda: next(clock))


class FakeClock:
    """Monotonic clock that the client's sleeps, and optionally each request, move forward."""

    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


class SlowSession(FakeSession):
    """Each request takes ``latency`` seconds on ``clock``."""

    def __init__(self, responses: list[FakeResponse], clock: FakeClock, latency: float) -> None:
        super().__init__(responses)
        self.clock, self.latency = clock, latency

    def request(self, method: str, url: str, **kwargs: Any) -> FakeResponse:
        self.clock.now += self.latency
        return super().request(method, url, **kwargs)


def _timed_client(responses, *, latency=0.0, max_attempts=4):
    clock = FakeClock()
    session = SlowSession(responses, clock, latency)
    policy = RetryPolicy(max_attempts=max_attempts, base_delay=1.0, max_delay=60.0, jitter=0, sleep=clock.sleep)
    return FabricRestClient(FakeCredential(), session=session, policy=policy), session, clock


def _accepted(retry_after: str | None = None) -> FakeResponse:
    headers = {'x-ms-operation-id': 'op'}
    if retry_after is not None:
        headers['Retry-After'] = retry_after
    return FakeResponse(202, None, headers)


def test_long_operation_honours_retry_after_above_sixty_seconds():
    """Regression: a ``Retry-After`` above 60 s was cut to 60 s, so the API was polled before it asked."""
    client, _, clock = _timed_client([_accepted('120'), FakeResponse(200, {'status': 'Succeeded'})])
    assert client.run_long_operation('POST', 'items', timeout_s=600, monotonic=clock) == {'status': 'Succeeded'}
    assert clock.sleeps == [120.0]


def test_long_operation_times_out_when_retry_after_exceeds_time_left():
    client, session, clock = _timed_client([_accepted('120'), FakeResponse(200, {'status': 'Succeeded'})])
    with pytest.raises(FabricOperationError, match='did not finish within 60 seconds'):
        client.run_long_operation('POST', 'items', timeout_s=60, monotonic=clock)
    assert clock.sleeps == []
    assert len(session.calls) == 1


def test_long_operation_rejects_a_success_that_arrives_after_the_deadline():
    """Regression: a poll could start or finish after the deadline and its late ``Succeeded`` was returned."""
    client, _, clock = _timed_client([_accepted('5'), FakeResponse(200, {'status': 'Succeeded'})], latency=10.0)
    with pytest.raises(FabricOperationError, match='did not finish'):
        client.run_long_operation('POST', 'items', timeout_s=12, monotonic=clock)


def test_long_operation_cuts_poll_timeout_to_time_left():
    client, session, clock = _timed_client([_accepted('5'), FakeResponse(200, {'status': 'Succeeded'})])
    client.run_long_operation('POST', 'items', timeout_s=30, monotonic=clock)
    assert session.calls[0]['timeout'] == client.timeout_s
    assert session.calls[1]['timeout'] == pytest.approx(25.0)


def test_long_operation_does_not_retry_a_poll_past_the_deadline():
    client, session, clock = _timed_client(
        [_accepted('5'), FakeResponse(503, None, {'Retry-After': '30'}), FakeResponse(200, {'status': 'Succeeded'})]
    )
    with pytest.raises(FabricOperationError, match='did not finish') as info:
        client.run_long_operation('POST', 'items', timeout_s=20, monotonic=clock)
    assert len(session.calls) == 2
    assert clock.sleeps == [5.0]
    assert isinstance(info.value.__cause__, TimeoutError)


def test_long_operation_refuses_foreign_location_before_waiting():
    client, session, clock = _timed_client(
        [FakeResponse(202, None, {'Location': 'https://evil.test/v1/operations/op', 'x-ms-operation-id': 'op'})]
    )
    with pytest.raises(ValueError, match=r'evil\.test'):
        client.run_long_operation('POST', 'items', monotonic=clock)
    assert clock.sleeps == []
    assert len(session.calls) == 1

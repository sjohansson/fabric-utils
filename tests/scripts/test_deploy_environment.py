from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

import deploy_environment as de
import pytest

WS = '11111111-1111-1111-1111-111111111111'
ENV = '22222222-2222-2222-2222-222222222222'
NB = '33333333-3333-3333-3333-333333333333'
BASE = f'{de.FABRIC_API}/workspaces/{WS}/environments/{ENV}'


@dataclass
class FakeResponse:
    status_code: int = 200
    body: Any = None
    headers: dict[str, str] = field(default_factory=dict)

    @property
    def text(self) -> str:
        return json.dumps(self.body) if self.body is not None else ''

    def json(self) -> Any:
        if self.body is None:
            raise ValueError('no body')
        return self.body


class FakeSession:
    """Replays scripted responses and records every request."""

    def __init__(self, responses: list[FakeResponse]) -> None:
        self.responses = list(responses)
        self.calls: list[dict[str, Any]] = []

    def request(self, method: str, url: str, **kwargs: Any) -> FakeResponse:
        self.calls.append({'method': method, 'url': url, **kwargs})
        if not self.responses:
            raise AssertionError(f'unexpected request {method} {url}')
        return self.responses.pop(0)


def _client(responses: list[FakeResponse]) -> tuple[de.FabricClient, FakeSession, list[float]]:
    session = FakeSession(responses)
    sleeps: list[float] = []
    client = de.FabricClient('tok', session=session, sleep=sleeps.append, max_retries=3)
    return client, session, sleeps


def test_client_requires_token():
    with pytest.raises(ValueError):
        de.FabricClient('')


def test_request_adds_bearer_and_builds_url():
    client, session, _ = _client([FakeResponse(200, {'ok': True})])
    assert client.get_json('workspaces/x') == {'ok': True}
    call = session.calls[0]
    assert call['url'] == f'{de.FABRIC_API}/workspaces/x'
    assert call['headers']['Authorization'] == 'Bearer tok'
    assert call['timeout'] == client.timeout_s


def test_request_retries_429_with_retry_after():
    client, session, sleeps = _client(
        [
            FakeResponse(429, {'errorCode': 'TooManyRequests'}, {'Retry-After': '7'}),
            FakeResponse(503, None),
            FakeResponse(200, {'done': 1}),
        ]
    )
    assert client.get_json('x') == {'done': 1}
    assert len(session.calls) == 3
    assert sleeps[0] == 7.0  # honours Retry-After
    assert sleeps[1] == 2.0  # exponential fallback 2**1


def test_request_gives_up_after_max_retries():
    client, _, sleeps = _client([FakeResponse(429, None)] * 4)
    with pytest.raises(de.FabricApiError) as exc:
        client.request('GET', 'x')
    assert exc.value.status == 429
    assert len(sleeps) == 3


def test_request_raises_on_error_status():
    client, _, _ = _client([FakeResponse(403, {'errorCode': 'InsufficientPrivileges'})])
    with pytest.raises(de.FabricApiError, match='HTTP 403'):
        client.request('GET', 'x')


def test_list_libraries_follows_continuation_and_handles_not_found():
    client, session, _ = _client(
        [
            FakeResponse(200, {'libraries': [{'name': 'a.whl', 'libraryType': 'Custom'}], 'continuationToken': 'abc'}),
            FakeResponse(200, {'libraries': [{'name': 'b.whl', 'libraryType': 'Custom'}], 'continuationToken': 'null'}),
        ]
    )
    libs = de.list_libraries(client, WS, ENV)
    assert [lib['name'] for lib in libs] == ['a.whl', 'b.whl']
    assert session.calls[0]['params'] == {'beta': 'False'}
    assert session.calls[1]['params'] == {'beta': 'False', 'continuationToken': 'abc'}
    assert session.calls[0]['url'] == f'{BASE}/staging/libraries'

    client, session, _ = _client([FakeResponse(404, {'errorCode': 'EnvironmentLibrariesNotFound'})])
    assert de.list_libraries(client, WS, ENV) == []

    client, session, _ = _client([FakeResponse(200, {'libraries': []})])
    de.list_libraries(client, WS, ENV, published=True)
    assert session.calls[0]['url'] == f'{BASE}/libraries'


def test_delete_stale_wheels_only_removes_fabric_utils_wheels():
    listing = {
        'libraries': [
            {'name': 'fabric_utils-1.0.0-py3-none-any.whl', 'libraryType': 'Custom'},
            {'name': 'fabric_utils-1.1.0-py3-none-any.whl', 'libraryType': 'Custom'},
            {'name': 'other-1.0.0-py3-none-any.whl', 'libraryType': 'Custom'},
            {'name': 'fabric_utils_helper.py', 'libraryType': 'Custom'},
            {'name': 'fuzzywuzzy', 'libraryType': 'External', 'version': '0.18.0'},
        ]
    }
    client, session, _ = _client([FakeResponse(200, listing), FakeResponse(200, None)])
    deleted = de.delete_stale_wheels(client, WS, ENV, keep='fabric_utils-1.1.0-py3-none-any.whl')
    assert deleted == ['fabric_utils-1.0.0-py3-none-any.whl']
    delete_call = session.calls[1]
    assert delete_call['method'] == 'DELETE'
    assert delete_call['url'] == f'{BASE}/staging/libraries/fabric_utils-1.0.0-py3-none-any.whl'
    assert delete_call['params'] == {'beta': 'False'}


def test_upload_wheel_posts_octet_stream(tmp_path):
    wheel = tmp_path / 'fabric_utils-1.2.0-py3-none-any.whl'
    wheel.write_bytes(b'PK\x03\x04fake')
    client, session, _ = _client([FakeResponse(200, None)])
    assert de.upload_wheel(client, WS, ENV, wheel) == wheel.name
    call = session.calls[0]
    assert call['method'] == 'POST'
    assert call['url'] == f'{BASE}/staging/libraries/{wheel.name}'
    assert call['headers']['Content-Type'] == 'application/octet-stream'
    assert call['data'] == b'PK\x03\x04fake'
    assert call['params'] == {'beta': 'False'}


def test_upload_wheel_rejects_missing_or_wrong_file(tmp_path):
    client, _, _ = _client([])
    with pytest.raises(FileNotFoundError):
        de.upload_wheel(client, WS, ENV, tmp_path / 'missing.whl')
    txt = tmp_path / 'notes.txt'
    txt.write_text('x')
    with pytest.raises(FileNotFoundError):
        de.upload_wheel(client, WS, ENV, txt)


def test_publish_and_wait_polls_operation_until_succeeded():
    op = 'ccccdddd-2222-eeee-3333-ffff4444aaaa'
    client, session, sleeps = _client(
        [
            FakeResponse(
                202,
                None,
                {'Location': f'{de.FABRIC_API}/operations/{op}', 'x-ms-operation-id': op, 'Retry-After': '20'},
            ),
            FakeResponse(200, {'status': 'Running'}, {'Retry-After': '10'}),
            FakeResponse(200, {'status': 'Succeeded'}),
        ]
    )
    result = de.publish_and_wait(client, WS, ENV, timeout_s=600)
    assert result['status'] == 'Succeeded'
    assert session.calls[0]['url'] == f'{BASE}/staging/publish'
    assert session.calls[1]['url'] == f'{de.FABRIC_API}/operations/{op}'
    assert sleeps == [20.0, 10.0]


def test_publish_and_wait_fails_on_failed_operation():
    op = 'op-1'
    client, _, _ = _client(
        [
            FakeResponse(202, None, {'x-ms-operation-id': op}),
            FakeResponse(200, {'status': 'Failed', 'error': {'errorCode': 'PublishFailed'}}),
        ]
    )
    with pytest.raises(de.DeploymentError, match='Failed'):
        de.publish_and_wait(client, WS, ENV, timeout_s=600)


def test_publish_and_wait_times_out_and_cancels(monkeypatch):
    clock = iter([0.0, 0.0, 2000.0])
    monkeypatch.setattr(de.time, 'monotonic', lambda: next(clock))
    client, session, _ = _client(
        [
            FakeResponse(202, None, {'x-ms-operation-id': 'op'}),
            FakeResponse(200, {'status': 'Running'}),
            FakeResponse(200, None),  # cancelPublish
        ]
    )
    with pytest.raises(de.DeploymentError, match='did not finish'):
        de.publish_and_wait(client, WS, ENV, timeout_s=1800)
    assert session.calls[-1]['url'] == f'{BASE}/staging/cancelPublish'


def test_publish_synchronous_200_is_success():
    client, _, _ = _client([FakeResponse(200, None)])
    assert de.publish_and_wait(client, WS, ENV)['status'] == 'Succeeded'


def test_deploy_deletes_uploads_and_publishes(tmp_path):
    wheel = tmp_path / 'fabric_utils-2.0.0-py3-none-any.whl'
    wheel.write_bytes(b'wheel')
    client, session, _ = _client(
        [
            FakeResponse(200, {'properties': {'publishDetails': {'state': 'Succeeded'}}}),
            FakeResponse(200, None),  # upload
            FakeResponse(
                200, {'libraries': [{'name': 'fabric_utils-1.9.0-py3-none-any.whl', 'libraryType': 'Custom'}]}
            ),
            FakeResponse(200, None),  # delete
            FakeResponse(202, None, {'x-ms-operation-id': 'op'}),
            FakeResponse(200, {'status': 'Succeeded'}),
            FakeResponse(200, {'libraries': [{'name': wheel.name, 'libraryType': 'Custom'}]}),
        ]
    )
    result = de.deploy(client, WS, ENV, wheel)
    assert result == {
        'uploaded': wheel.name,
        'deleted': ['fabric_utils-1.9.0-py3-none-any.whl'],
        'published': True,
        'operation': {'status': 'Succeeded'},
        'verified': True,
    }
    methods = [c['method'] for c in session.calls]
    assert methods == ['GET', 'POST', 'GET', 'DELETE', 'POST', 'GET', 'GET']


def test_deploy_without_publish(tmp_path):
    wheel = tmp_path / 'fabric_utils-2.0.0-py3-none-any.whl'
    wheel.write_bytes(b'wheel')
    client, session, _ = _client(
        [
            FakeResponse(200, {'properties': {'publishDetails': {'state': 'Succeeded'}}}),
            FakeResponse(200, None),
            FakeResponse(200, {'libraries': []}),
        ]
    )
    result = de.deploy(client, WS, ENV, wheel, publish=False)
    assert result['published'] is False
    assert [call['method'] for call in session.calls] == ['GET', 'POST', 'GET']


def test_deploy_upload_failure_does_not_delete_staged_wheels(monkeypatch, tmp_path):
    wheel = tmp_path / 'fabric_utils-2.0.0-py3-none-any.whl'
    wheel.write_bytes(b'wheel')
    client, session, _ = _client([FakeResponse(200, {'properties': {'publishDetails': {'state': 'Succeeded'}}})])

    def fail_upload(*_args, **_kwargs):
        raise OSError('upload failed')

    monkeypatch.setattr(de, 'upload_wheel', fail_upload)
    with pytest.raises(OSError, match='upload failed'):
        de.deploy(client, WS, ENV, wheel)
    assert [call['method'] for call in session.calls] == ['GET']


def test_deploy_waits_until_existing_publish_is_idle(tmp_path):
    wheel = tmp_path / 'fabric_utils-2.0.0-py3-none-any.whl'
    wheel.write_bytes(b'wheel')
    client, session, sleeps = _client(
        [
            FakeResponse(200, {'properties': {'publishDetails': {'state': 'Running'}}}),
            FakeResponse(200, {'properties': {'publishDetails': {'state': 'Idle'}}}),
            FakeResponse(200, None),
            FakeResponse(200, {'libraries': []}),
        ]
    )
    de.deploy(client, WS, ENV, wheel, publish=False)
    assert sleeps == [15.0]
    assert [call['method'] for call in session.calls] == ['GET', 'GET', 'POST', 'GET']


def test_deploy_rejects_publish_missing_uploaded_wheel(tmp_path):
    wheel = tmp_path / 'fabric_utils-2.0.0-py3-none-any.whl'
    wheel.write_bytes(b'wheel')
    client, _, _ = _client(
        [
            FakeResponse(200, {'properties': {'publishDetails': {'state': 'Idle'}}}),
            FakeResponse(200, None),
            FakeResponse(200, {'libraries': []}),
            FakeResponse(202, None, {'x-ms-operation-id': 'op'}),
            FakeResponse(200, {'status': 'Succeeded'}),
            FakeResponse(200, {'libraries': []}),
        ]
    )
    with pytest.raises(de.DeploymentError, match='does not contain uploaded wheel'):
        de.deploy(client, WS, ENV, wheel)


def test_run_test_notebook_polls_job_instance():
    location = f'{de.FABRIC_API}/workspaces/{WS}/items/{NB}/jobs/instances/job-1'
    client, session, sleeps = _client(
        [
            FakeResponse(202, None, {'Location': location, 'Retry-After': '30'}),
            FakeResponse(200, {'status': 'InProgress'}),
            FakeResponse(200, {'status': 'Completed', 'id': 'job-1'}),
        ]
    )
    job = de.run_test_notebook(client, WS, NB, parameters={'environment': 'dev'}, timeout_s=600)
    assert job['status'] == 'Completed'
    start = session.calls[0]
    assert start['url'] == f'{de.FABRIC_API}/workspaces/{WS}/items/{NB}/jobs/RunNotebook/instances'
    assert start['json']['executionData']['parameters']['environment'] == {'value': 'dev', 'type': 'string'}
    assert start['json']['executionData']['parameters']['_inlineInstallationEnabled'] == {'value': True, 'type': 'bool'}
    assert session.calls[1]['url'] == f'{location}?beta=true'
    assert sleeps[0] == 30.0


def test_run_test_notebook_fails_on_failed_job():
    client, _, _ = _client(
        [
            FakeResponse(202, None, {'Location': 'https://x/job'}),
            FakeResponse(200, {'status': 'Failed', 'failureReason': {'message': 'boom'}}),
        ]
    )
    with pytest.raises(de.DeploymentError, match='boom'):
        de.run_test_notebook(client, WS, NB, timeout_s=600)


def test_run_test_notebook_no_wait():
    client, session, _ = _client([FakeResponse(202, None, {'Location': 'https://x/job'})])
    assert de.run_test_notebook(client, WS, NB, wait=False) == {'status': 'NotStarted', 'location': 'https://x/job'}
    assert session.calls[0]['json']['executionData']['parameters']['_inlineInstallationEnabled'] == {
        'value': True,
        'type': 'bool',
    }


def test_cli_deploy_uses_env_token(monkeypatch, tmp_path, capsys):
    wheel = tmp_path / 'fabric_utils-3.0.0-py3-none-any.whl'
    wheel.write_bytes(b'w')
    session = FakeSession(
        [
            FakeResponse(200, {'libraries': []}),
            FakeResponse(200, None),
            FakeResponse(202, None, {'x-ms-operation-id': 'op'}),
            FakeResponse(200, {'status': 'Succeeded'}),
            FakeResponse(200, {'libraries': [{'name': wheel.name, 'libraryType': 'Custom'}]}),
        ]
    )
    monkeypatch.setenv('FABRIC_TOKEN', 'env-token')
    monkeypatch.setattr(de.requests, 'Session', lambda: session)
    monkeypatch.setattr(de.time, 'sleep', lambda _s: None)
    rc = de.main(['deploy', '--workspace-id', WS, '--environment-id', ENV, '--wheel', str(wheel)])
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out['uploaded'] == wheel.name and out['published'] is True
    assert session.calls[0]['headers']['Authorization'] == 'Bearer env-token'


def test_cli_requires_token(monkeypatch):
    monkeypatch.delenv('FABRIC_TOKEN', raising=False)
    with pytest.raises(SystemExit):
        de.main(['list', '--workspace-id', WS, '--environment-id', ENV])


def test_cli_reports_api_errors(monkeypatch, capsys):
    session = FakeSession([FakeResponse(403, {'errorCode': 'InsufficientPrivileges'})])
    monkeypatch.setattr(de.requests, 'Session', lambda: session)
    rc = de.main(['--token', 't', 'list', '--workspace-id', WS, '--environment-id', ENV])
    assert rc == 1
    assert 'HTTP 403' in capsys.readouterr().err


def _b64(payload: dict) -> str:
    import base64

    return base64.b64encode(json.dumps(payload).encode()).decode()


def _job_responses(job: dict) -> list[FakeResponse]:
    return [FakeResponse(202, None, {'Location': 'https://x/job'}), FakeResponse(200, job)]


def test_run_test_notebook_fails_when_exit_value_reports_failure():
    exit_value = _b64({'success': False, 'error': '3 tests failed', 'extras': {}})
    client, _, _ = _client(_job_responses({'status': 'Completed', 'properties': {'exitValue': exit_value}}))
    with pytest.raises(de.DeploymentError, match='3 tests failed'):
        de.run_test_notebook(client, WS, NB, timeout_s=600)


def test_run_test_notebook_fails_on_version_mismatch_in_exit_value():
    exit_value = _b64({'success': True, 'extras': {'fabricUtilsVersion': '1.0.0'}})
    client, _, _ = _client(_job_responses({'status': 'Completed', 'properties': {'exitValue': exit_value}}))
    with pytest.raises(de.DeploymentError, match=r'expected 2.0.0'):
        de.run_test_notebook(client, WS, NB, parameters={'expected_version': '2.0.0'}, timeout_s=600)


def test_run_test_notebook_accepts_successful_exit_value():
    exit_value = _b64({'success': True, 'extras': {'fabricUtilsVersion': '2.0.0'}})
    client, _, _ = _client(_job_responses({'status': 'Completed', 'properties': {'exitValue': exit_value}}))
    job = de.run_test_notebook(client, WS, NB, parameters={'expected_version': '2.0.0'}, timeout_s=600)
    assert job['status'] == 'Completed'


def test_check_exit_value_ignores_undocumented_keys():
    exit_value = _b64({'success': False, 'error': 'ignored'})
    de.check_exit_value({'notebookExitValue': exit_value, 'result': exit_value})


def test_check_exit_value_accepts_documented_root_field():
    exit_value = _b64({'success': False, 'error': 'root field'})
    with pytest.raises(de.DeploymentError, match='root field'):
        de.check_exit_value({'exitValue': exit_value})


def test_client_refreshes_token_on_401():
    session = FakeSession([FakeResponse(401, {'error': 'expired'}), FakeResponse(200, {'ok': 1})])
    tokens = iter(['fresh'])
    client = de.FabricClient('old', session=session, sleep=lambda _s: None, token_provider=lambda: next(tokens))
    assert client.get_json('x') == {'ok': 1}
    assert [c['headers']['Authorization'] for c in session.calls] == ['Bearer old', 'Bearer fresh']


def test_client_raises_on_repeated_401():
    session = FakeSession([FakeResponse(401, None), FakeResponse(401, None)])
    client = de.FabricClient('old', session=session, sleep=lambda _s: None, token_provider=lambda: 'fresh')
    with pytest.raises(de.FabricApiError) as exc:
        client.get_json('x')
    assert exc.value.status == 401
    assert len(session.calls) == 2


def test_client_401_without_provider_raises_immediately():
    client, session, _ = _client([FakeResponse(401, None)])
    with pytest.raises(de.FabricApiError):
        client.get_json('x')
    assert len(session.calls) == 1


# ── GitHub OIDC token provider ─────────────────────────────────────────────

OIDC_URL = 'https://pipelines.actions.example/idtoken?api-version=2.0'
OIDC_ENV = {'ACTIONS_ID_TOKEN_REQUEST_URL': OIDC_URL, 'ACTIONS_ID_TOKEN_REQUEST_TOKEN': 'runtime-bearer-secret'}
TENANT = 'tenant-1'
CLIENT = 'client-1'


class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class OidcSession:
    """Answers the GitHub ID-token GET and the Entra ID token POST, recording both."""

    def __init__(self, expires_in: int = 3600) -> None:
        self.expires_in = expires_in
        self.calls: list[dict[str, Any]] = []
        self.issued = 0

    def request(self, method: str, url: str, **kwargs: Any) -> FakeResponse:
        self.calls.append({'method': method, 'url': url, **kwargs})
        if method == 'GET':
            self.issued += 1
            return FakeResponse(200, {'value': f'gh-id-token-{self.issued}'})
        return FakeResponse(200, {'access_token': f'fabric-access-{self.issued}', 'expires_in': self.expires_in})


def _oidc(expires_in: int = 3600) -> tuple[de.GithubOidcTokenProvider, OidcSession, FakeClock]:
    clock = FakeClock()
    session = OidcSession(expires_in)
    provider = de.GithubOidcTokenProvider(TENANT, CLIENT, environ=OIDC_ENV, session=session, clock=clock)
    return provider, session, clock


def test_oidc_provider_requests_new_id_token_with_audience_and_exchanges_it():
    provider, session, _ = _oidc()
    assert provider() == 'fabric-access-1'
    get, post = session.calls
    assert get['method'] == 'GET'
    assert get['url'] == f'{OIDC_URL}&audience=api://AzureADTokenExchange'
    assert get['headers']['Authorization'] == 'Bearer runtime-bearer-secret'
    assert post['method'] == 'POST'
    assert post['url'] == f'https://login.microsoftonline.com/{TENANT}/oauth2/v2.0/token'
    assert post['data'] == {
        'grant_type': 'client_credentials',
        'client_id': CLIENT,
        'client_assertion_type': 'urn:ietf:params:oauth:client-assertion-type:jwt-bearer',
        'client_assertion': 'gh-id-token-1',
        'scope': 'https://api.fabric.microsoft.com/.default',
    }


def test_oidc_provider_uses_question_mark_when_url_has_no_query():
    session = OidcSession()
    env = {**OIDC_ENV, 'ACTIONS_ID_TOKEN_REQUEST_URL': 'https://x/idtoken'}
    de.GithubOidcTokenProvider(TENANT, CLIENT, environ=env, session=session)()
    assert session.calls[0]['url'] == 'https://x/idtoken?audience=api://AzureADTokenExchange'


def test_oidc_provider_requests_a_new_id_token_on_every_call():
    provider, session, _ = _oidc()
    provider()
    provider()
    assertions = [c['data']['client_assertion'] for c in session.calls if c['method'] == 'POST']
    assert assertions == ['gh-id-token-1', 'gh-id-token-2']


def test_oidc_provider_missing_actions_env_is_a_clear_error():
    with pytest.raises(de.DeploymentError, match='id-token: write'):
        de.GithubOidcTokenProvider(TENANT, CLIENT, environ={})
    with pytest.raises(de.DeploymentError, match='tenant id and client id'):
        de.GithubOidcTokenProvider('', CLIENT, environ=OIDC_ENV)


def test_oidc_provider_reports_exchange_failure_without_leaking_secrets():
    class FailingSession(OidcSession):
        def request(self, method: str, url: str, **kwargs: Any) -> FakeResponse:
            if method == 'GET':
                return FakeResponse(200, {'value': 'gh-secret-assertion'})
            return FakeResponse(400, {'error': 'invalid_client', 'error_description': 'AADSTS700016 not found'})

    provider = de.GithubOidcTokenProvider(TENANT, CLIENT, environ=OIDC_ENV, session=FailingSession())
    with pytest.raises(de.DeploymentError, match='AADSTS700016') as exc:
        provider()
    assert 'gh-secret-assertion' not in str(exc.value)
    assert 'runtime-bearer-secret' not in str(exc.value)


def test_oidc_seconds_remaining_tracks_expires_in_with_fake_clock():
    provider, _, clock = _oidc(expires_in=3600)
    assert provider.seconds_remaining() is None
    provider()
    assert provider.seconds_remaining() == 3600
    clock.now += 3000
    assert provider.seconds_remaining() == 600


def test_client_refreshes_proactively_when_token_is_near_expiry():
    provider, _, clock = _oidc(expires_in=3600)
    session = FakeSession([FakeResponse(200, {'n': 1}), FakeResponse(200, {'n': 2}), FakeResponse(200, {'n': 3})])
    client = de.FabricClient(
        token_provider=provider,
        token_seconds_remaining=provider.seconds_remaining,
        session=session,
        sleep=lambda _s: None,
    )
    client.get_json('a')  # fresh token, 3600s left -> no refresh
    clock.now += 3600 - 301  # 301s left: still above the 5 minute margin
    client.get_json('b')
    clock.now += 2  # 299s left -> renewed BEFORE the request, without any 401
    client.get_json('c')
    auth = [c['headers']['Authorization'] for c in session.calls]
    assert auth == ['Bearer fabric-access-1', 'Bearer fabric-access-1', 'Bearer fabric-access-2']


def test_client_without_expiry_callback_does_not_refresh_proactively():
    calls = {'n': 0}

    def provider() -> str:
        calls['n'] += 1
        return f't{calls["n"]}'

    session = FakeSession([FakeResponse(200, {}), FakeResponse(200, {})])
    client = de.FabricClient(token_provider=provider, session=session, sleep=lambda _s: None)
    client.get_json('a')
    client.get_json('b')
    assert calls['n'] == 1


def test_client_with_oidc_provider_still_refreshes_on_401():
    provider, _, _ = _oidc()
    session = FakeSession([FakeResponse(401, None), FakeResponse(200, {'ok': 1})])
    client = de.FabricClient(
        token_provider=provider,
        token_seconds_remaining=provider.seconds_remaining,
        session=session,
        sleep=lambda _s: None,
    )
    assert client.get_json('x') == {'ok': 1}
    auth = [c['headers']['Authorization'] for c in session.calls]
    assert auth == ['Bearer fabric-access-1', 'Bearer fabric-access-2']


def test_cli_token_from_github_oidc_uses_env_ids_and_never_logs_secrets(monkeypatch, capsys):
    for key, value in OIDC_ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv('AZURE_TENANT_ID', TENANT)
    monkeypatch.setenv('AZURE_CLIENT_ID', CLIENT)
    monkeypatch.delenv('FABRIC_TOKEN', raising=False)
    api_calls: list[dict[str, Any]] = []

    class CliSession:
        def request(self, method: str, url: str, **kwargs: Any) -> FakeResponse:
            if url.startswith('https://login.microsoftonline.com/'):
                return FakeResponse(200, {'access_token': 'SECRET-ACCESS-TOKEN', 'expires_in': 3600})
            if url.startswith('https://pipelines'):
                return FakeResponse(200, {'value': 'SECRET-ASSERTION'})
            api_calls.append({'url': url, **kwargs})
            return FakeResponse(200, {'libraries': []})

    monkeypatch.setattr(de.requests, 'Session', CliSession)
    rc = de.main(['--token-from-github-oidc', 'list', '--workspace-id', WS, '--environment-id', ENV])
    assert rc == 0
    assert api_calls[0]['headers']['Authorization'] == 'Bearer SECRET-ACCESS-TOKEN'
    captured = capsys.readouterr()
    for secret in ('SECRET-ACCESS-TOKEN', 'SECRET-ASSERTION', 'runtime-bearer-secret'):
        assert secret not in captured.out + captured.err


def test_cli_token_from_github_oidc_without_actions_env_exits_1(monkeypatch, capsys):
    monkeypatch.delenv('ACTIONS_ID_TOKEN_REQUEST_URL', raising=False)
    monkeypatch.delenv('ACTIONS_ID_TOKEN_REQUEST_TOKEN', raising=False)
    monkeypatch.setenv('AZURE_TENANT_ID', TENANT)
    monkeypatch.setenv('AZURE_CLIENT_ID', CLIENT)
    rc = de.main(['--token-from-github-oidc', 'list', '--workspace-id', WS, '--environment-id', ENV])
    assert rc == 1
    assert 'id-token: write' in capsys.readouterr().err

"""Deploy a fabric-utils wheel to a Microsoft Fabric Environment and run the in-Fabric tests.

The script wraps the GA Environment REST API (``?beta=False``) and the Job Scheduler API:

* ``upload_wheel``         - ``POST .../environments/{id}/staging/libraries/{name}`` (octet-stream body)
* ``delete_stale_wheels``  - ``DELETE .../staging/libraries/{name}`` for older ``fabric_utils-*.whl``
* ``publish_and_wait``     - ``POST .../staging/publish`` then poll ``GET /v1/operations/{id}``
* ``run_test_notebook``    - ``POST .../items/{nb}/jobs/RunNotebook/instances`` then poll the job

Authentication is a bearer token for the ``https://api.fabric.microsoft.com/.default`` scope:

* ``--token-from-github-oidc`` (GitHub Actions, recommended): every token is minted from a NEW GitHub
  ID token that is exchanged at Entra ID (``--tenant-id``/``--client-id`` or ``AZURE_TENANT_ID``/
  ``AZURE_CLIENT_ID``). The token is renewed proactively when fewer than 5 minutes remain and on HTTP
  401, so jobs longer than one token lifetime keep working. Needs ``permissions: id-token: write``.
* ``--token`` / ``FABRIC_TOKEN`` for a static token, optionally with ``--refresh-token-with-az`` (local use
  only: the Azure CLI cannot mint a new token from an expired OIDC login in Actions).

429 responses are retried honouring ``Retry-After``; transient 5xx responses are retried
with exponential back-off. The only third-party dependency is ``requests``.

Examples::

    python scripts/deploy_environment.py deploy --workspace-id WS --environment-id ENV --wheel dist/fabric_utils-1.2.0-py3-none-any.whl
    python scripts/deploy_environment.py run-notebook --workspace-id WS --notebook-id NB --param environment=dev
    python scripts/deploy_environment.py list --workspace-id WS --environment-id ENV --published
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any

import requests

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping

__all__ = [
    'DeploymentError',
    'FabricApiError',
    'FabricClient',
    'GithubOidcTokenProvider',
    'az_token_provider',
    'check_exit_value',
    'delete_stale_wheels',
    'deploy',
    'get_environment',
    'list_libraries',
    'main',
    'publish_and_wait',
    'run_test_notebook',
    'upload_wheel',
]

FABRIC_API = 'https://api.fabric.microsoft.com/v1'
WHEEL_PREFIX = 'fabric_utils-'
# Upload Custom Library REST API: maximum request body is 100 MB.
MAX_UPLOAD_BYTES = 100 * 1024 * 1024
RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})
OPERATION_TERMINAL = frozenset({'Succeeded', 'Failed', 'Cancelled', 'Undefined'})
JOB_TERMINAL = frozenset({'Completed', 'Failed', 'Cancelled', 'Deduped', 'NotFound', 'DeadLettered'})
DEFAULT_PUBLISH_TIMEOUT_S = 30 * 60
DEFAULT_JOB_TIMEOUT_S = 60 * 60
MIN_POLL_S = 5.0
MAX_POLL_S = 60.0
FABRIC_SCOPE = 'https://api.fabric.microsoft.com/.default'
OIDC_AUDIENCE = 'api://AzureADTokenExchange'
AAD_AUTHORITY = 'https://login.microsoftonline.com'
CLIENT_ASSERTION_TYPE = 'urn:ietf:params:oauth:client-assertion-type:jwt-bearer'
TOKEN_REFRESH_MARGIN_S = 300.0


class FabricApiError(RuntimeError):
    """A non-success HTTP response from the Fabric API."""

    def __init__(self, method: str, url: str, status: int, body: str) -> None:
        self.method, self.url, self.status, self.body = method, url, status, body
        super().__init__(f'{method} {url} -> HTTP {status}: {body[:800]}')


class DeploymentError(RuntimeError):
    """A publish or notebook job finished in a failed state, or did not finish in time."""


def _log(message: str) -> None:
    print(f'[deploy_environment] {message}', file=sys.stderr, flush=True)


def _retry_after_seconds(headers: Mapping[str, str], default: float) -> float:
    raw = headers.get('Retry-After')
    if raw is None:
        return default
    try:
        return max(0.0, float(raw))
    except ValueError:
        return default


class FabricClient:
    """Thin ``requests`` wrapper that adds the bearer token and retries 429/5xx responses.

    When *token_provider* is given, a 401 response triggers one token refresh (the provider is
    called for a fresh token) and a retry of the request; a second 401 raises ``FabricApiError``.
    When *token_seconds_remaining* is also given, the token is renewed before a request is sent
    once fewer than *refresh_margin_s* seconds remain (``None`` means unknown: no proactive renewal).
    """

    def __init__(
        self,
        token: str = '',
        *,
        token_provider: Callable[[], str] | None = None,
        token_seconds_remaining: Callable[[], float | None] | None = None,
        refresh_margin_s: float = TOKEN_REFRESH_MARGIN_S,
        base_url: str = FABRIC_API,
        session: Any | None = None,
        max_retries: int = 8,
        sleep: Callable[[float], None] = time.sleep,
        timeout_s: float = 300.0,
    ) -> None:
        if not token and token_provider is not None:
            token = token_provider()
        if not token:
            raise ValueError('a Fabric API bearer token is required')
        self.token = token
        self.token_provider = token_provider
        self.token_seconds_remaining = token_seconds_remaining
        self.refresh_margin_s = refresh_margin_s
        self.base_url = base_url.rstrip('/')
        self.session = session or requests.Session()
        self.max_retries = max_retries
        self.sleep = sleep
        self.timeout_s = timeout_s

    def _refresh_if_expiring(self) -> None:
        if self.token_provider is None or self.token_seconds_remaining is None:
            return
        remaining = self.token_seconds_remaining()
        if remaining is not None and remaining < self.refresh_margin_s:
            _log(f'token expires in {max(remaining, 0):.0f}s; acquiring a fresh token')
            fresh = self.token_provider()
            if fresh:
                self.token = fresh

    def url(self, path: str) -> str:
        """Return an absolute URL for *path* (absolute URLs are returned unchanged)."""
        if path.startswith('http://') or path.startswith('https://'):
            return path
        return f'{self.base_url}/{path.lstrip("/")}'

    def request(self, method: str, path: str, *, ok: Iterable[int] = (200, 201, 202, 204), **kwargs: Any) -> Any:
        """Send a request, retrying rate-limit and transient server errors.

        Raises ``FabricApiError`` for any final status not in *ok*.
        """
        url = self.url(path)
        ok = set(ok)
        extra_headers = kwargs.pop('headers', {})
        kwargs.setdefault('timeout', self.timeout_s)
        attempt = 0
        refreshed = False
        while True:
            self._refresh_if_expiring()
            headers = {'Authorization': f'Bearer {self.token}', **extra_headers}
            response = self.session.request(method, url, headers=headers, **kwargs)
            status = int(response.status_code)
            if status == 401 and self.token_provider is not None and not refreshed and 401 not in ok:
                _log(f'{method} {url} -> HTTP 401; acquiring a fresh token')
                fresh = self.token_provider()
                if fresh:
                    self.token = fresh
                    refreshed = True
                    continue
            if status in RETRYABLE_STATUS and attempt < self.max_retries:
                delay = _retry_after_seconds(response.headers, default=min(2.0**attempt, MAX_POLL_S))
                _log(
                    f'{method} {url} -> HTTP {status}; retrying in {delay:.0f}s (attempt {attempt + 1}/{self.max_retries})'
                )
                self.sleep(delay)
                attempt += 1
                continue
            if status not in ok:
                raise FabricApiError(method, url, status, getattr(response, 'text', '') or '')
            return response

    def get_json(self, path: str, **kwargs: Any) -> dict[str, Any]:
        """GET *path* and return the decoded JSON body (``{}`` when empty)."""
        response = self.request('GET', path, **kwargs)
        try:
            return response.json() or {}
        except ValueError:
            return {}


# ── Environment helpers ────────────────────────────────────────────────────


def _env_path(workspace_id: str, environment_id: str, suffix: str = '') -> str:
    return f'workspaces/{workspace_id}/environments/{environment_id}{suffix}'


def get_environment(client: FabricClient, workspace_id: str, environment_id: str) -> dict[str, Any]:
    """Return the environment item (includes ``properties.publishDetails.state``)."""
    return client.get_json(_env_path(workspace_id, environment_id))


def list_libraries(
    client: FabricClient, workspace_id: str, environment_id: str, *, published: bool = False
) -> list[dict[str, Any]]:
    """List staging (default) or published libraries, following continuation tokens."""
    suffix = '/libraries' if published else '/staging/libraries'
    path = _env_path(workspace_id, environment_id, suffix)
    libraries: list[dict[str, Any]] = []
    params: dict[str, str] = {'beta': 'False'}
    while True:
        try:
            page = client.get_json(path, params=params)
        except FabricApiError as exc:
            if exc.status == 404 and 'EnvironmentLibrariesNotFound' in exc.body:
                return libraries
            raise
        libraries.extend(page.get('libraries') or [])
        token = page.get('continuationToken')
        if not token or token == 'null':
            return libraries
        params = {'beta': 'False', 'continuationToken': token}


def delete_stale_wheels(
    client: FabricClient,
    workspace_id: str,
    environment_id: str,
    *,
    keep: str | None = None,
    prefix: str = WHEEL_PREFIX,
) -> list[str]:
    """Delete every staged custom ``<prefix>*.whl`` except *keep*; return the deleted names."""
    deleted: list[str] = []
    for library in list_libraries(client, workspace_id, environment_id):
        name = str(library.get('name') or '')
        if library.get('libraryType') not in (None, 'Custom'):
            continue
        if not (name.startswith(prefix) and name.endswith('.whl')) or name == keep:
            continue
        _log(f'deleting staged library {name}')
        client.request(
            'DELETE', _env_path(workspace_id, environment_id, f'/staging/libraries/{name}'), params={'beta': 'False'}
        )
        deleted.append(name)
    return deleted


def upload_wheel(client: FabricClient, workspace_id: str, environment_id: str, wheel: Path) -> str:
    """Upload *wheel* as a staged custom library and return its library name."""
    wheel = Path(wheel)
    if wheel.suffix != '.whl' or not wheel.is_file():
        raise FileNotFoundError(f'wheel not found: {wheel}')
    data = wheel.read_bytes()
    if len(data) > MAX_UPLOAD_BYTES:
        raise ValueError(f'{wheel.name} is {len(data)} bytes; the upload API accepts at most {MAX_UPLOAD_BYTES}')
    _log(f'uploading {wheel.name} ({len(data)} bytes)')
    client.request(
        'POST',
        _env_path(workspace_id, environment_id, f'/staging/libraries/{wheel.name}'),
        params={'beta': 'False'},
        headers={'Content-Type': 'application/octet-stream'},
        data=data,
    )
    return wheel.name


def _poll(
    client: FabricClient,
    url: str,
    *,
    terminal: frozenset[str],
    timeout_s: float,
    first_delay_s: float,
    what: str,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    delay = first_delay_s
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise DeploymentError(f'{what} did not finish within {timeout_s / 60:.0f} minutes')
        client.sleep(min(max(delay, MIN_POLL_S), MAX_POLL_S, max(remaining, 0.0)))
        response = client.request('GET', url)
        try:
            body = response.json() or {}
        except ValueError:
            body = {}
        status = str(body.get('status') or '')
        _log(f'{what}: {status or "unknown"}')
        if status in terminal:
            return body
        delay = _retry_after_seconds(response.headers, default=MIN_POLL_S)


def publish_and_wait(
    client: FabricClient,
    workspace_id: str,
    environment_id: str,
    *,
    timeout_s: float = DEFAULT_PUBLISH_TIMEOUT_S,
) -> dict[str, Any]:
    """Publish the staged environment and block until the long-running operation finishes.

    Raises ``DeploymentError`` when the operation ends in ``Failed``/``Cancelled``/``Undefined``
    or does not finish within *timeout_s* (a cancel is attempted on timeout).
    """
    _log('publishing environment')
    response = client.request(
        'POST', _env_path(workspace_id, environment_id, '/staging/publish'), params={'beta': 'False'}
    )
    if int(response.status_code) != 202:
        _log('publish completed synchronously')
        try:
            return response.json() or {'status': 'Succeeded'}
        except ValueError:
            return {'status': 'Succeeded'}

    operation_id = response.headers.get('x-ms-operation-id')
    location = response.headers.get('Location')
    poll_url = location or (f'operations/{operation_id}' if operation_id else None)
    if not poll_url:
        raise DeploymentError('publish returned 202 without Location or x-ms-operation-id headers')
    first_delay = _retry_after_seconds(response.headers, default=MIN_POLL_S)
    try:
        result = _poll(
            client,
            poll_url,
            terminal=OPERATION_TERMINAL,
            timeout_s=timeout_s,
            first_delay_s=first_delay,
            what='publish',
        )
    except DeploymentError:
        _log('publish timed out; requesting cancelPublish')
        try:
            client.request(
                'POST', _env_path(workspace_id, environment_id, '/staging/cancelPublish'), params={'beta': 'False'}
            )
        except FabricApiError as exc:  # best effort only
            _log(f'cancelPublish failed: {exc}')
        raise
    if result.get('status') != 'Succeeded':
        raise DeploymentError(f'publish ended with status {result.get("status")}: {json.dumps(result.get("error"))}')
    _log('publish succeeded')
    return result


def deploy(
    client: FabricClient,
    workspace_id: str,
    environment_id: str,
    wheel: Path,
    *,
    publish: bool = True,
    timeout_s: float = DEFAULT_PUBLISH_TIMEOUT_S,
) -> dict[str, Any]:
    """Replace every staged ``fabric_utils-*.whl`` with *wheel*, then publish and wait."""
    wheel = Path(wheel)
    _wait_for_publish_idle(client, workspace_id, environment_id, timeout_s=timeout_s)
    name = upload_wheel(client, workspace_id, environment_id, wheel)
    deleted = delete_stale_wheels(client, workspace_id, environment_id, keep=name)
    result: dict[str, Any] = {'uploaded': name, 'deleted': deleted, 'published': False}
    if publish:
        operation = publish_and_wait(client, workspace_id, environment_id, timeout_s=timeout_s)
        published_names = {
            str(library.get('name') or '')
            for library in list_libraries(client, workspace_id, environment_id, published=True)
        }
        if name not in published_names:
            raise DeploymentError(f'published Environment does not contain uploaded wheel {name!r}')
        result['published'] = True
        result['operation'] = operation
        result['verified'] = True
    return result


def _wait_for_publish_idle(client: FabricClient, workspace_id: str, environment_id: str, *, timeout_s: float) -> None:
    """Wait for an existing Environment publish to finish before changing staging libraries."""
    busy_states = {'running', 'waiting', 'cancelling'}
    deadline = time.monotonic() + timeout_s
    while True:
        environment = get_environment(client, workspace_id, environment_id)
        properties = environment.get('properties') or {}
        publish_details = properties.get('publishDetails') or {}
        state = str(publish_details.get('state') or '').lower()
        if state not in busy_states:
            return
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise DeploymentError('another publish is in progress')
        client.sleep(min(15.0, remaining))


# ── Notebook job helpers ───────────────────────────────────────────────────


def _decode_exit_value(raw: Any) -> dict[str, Any] | None:
    """Decode a ``NotebookResultContract`` exit value (base64 JSON, raw JSON or a dict)."""
    if isinstance(raw, dict):
        return raw
    if not isinstance(raw, str) or not raw.strip():
        return None
    candidates = [raw]
    with contextlib.suppress(ValueError):
        candidates.append(base64.b64decode(raw, validate=True).decode('utf-8'))
    for text in candidates:
        try:
            payload = json.loads(text)
        except ValueError:
            continue
        if isinstance(payload, dict):
            return payload
    return None


def check_exit_value(job: Mapping[str, Any], *, expected_version: str | None = None) -> None:
    """Fail when the job's notebook exit value reports ``success: false`` or a version mismatch.

    Microsoft Learn documents ``exitValue`` on Get Item Job Instance; the beta REST schema nests it
    under ``properties``. When absent, gating relies on the test-runner notebook raising on failure
    so the job ends ``Failed`` (see reference-notebooks/test-runner.ipynb).
    """
    properties = job.get('properties') or {}
    payload = _decode_exit_value(job.get('exitValue') or properties.get('exitValue'))
    if payload is None or 'success' not in payload:
        return
    extras = payload.get('extras') or {}
    if payload.get('success') is not True:
        raise DeploymentError(f'notebook reported failure: {payload.get("error") or "no error text"}')
    installed = extras.get('fabricUtilsVersion')
    if expected_version and installed is not None and str(installed) != expected_version:
        raise DeploymentError(f'installed fabric_utils {installed} != expected {expected_version}')


def az_token_provider(resource: str = 'https://api.fabric.microsoft.com') -> Callable[[], str]:
    """Return a callable that fetches a fresh Fabric token via the Azure CLI."""

    def _provider() -> str:
        az = shutil.which('az')
        if not az:
            raise DeploymentError('az CLI not found; cannot refresh the Fabric token')
        proc = subprocess.run(
            [az, 'account', 'get-access-token', '--resource', resource, '--query', 'accessToken', '-o', 'tsv'],
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode != 0 or not proc.stdout.strip():
            raise DeploymentError(f'az could not acquire a Fabric token: {proc.stderr.strip()[:300]}')
        return proc.stdout.strip()

    return _provider


class GithubOidcTokenProvider:
    """Mint Fabric API tokens from GitHub Actions OIDC, requesting a NEW ID token for every exchange.

    ``azure/login`` exchanges one short-lived GitHub assertion at login time, so ``az`` cannot necessarily
    mint a genuinely new token an hour later. This provider instead asks the Actions runtime for a fresh
    ID token (``ACTIONS_ID_TOKEN_REQUEST_URL`` + ``ACTIONS_ID_TOKEN_REQUEST_TOKEN``, audience
    ``api://AzureADTokenExchange``) and exchanges it at Entra ID with the ``client_credentials`` grant and a
    ``jwt-bearer`` client assertion. Neither the assertion nor the access token is ever logged.

    Calling the instance always fetches a new token; ``seconds_remaining`` reports the lifetime left on the
    last one (``None`` before the first call) so ``FabricClient`` can renew proactively.
    """

    def __init__(
        self,
        tenant_id: str,
        client_id: str,
        *,
        scope: str = FABRIC_SCOPE,
        audience: str = OIDC_AUDIENCE,
        authority: str = AAD_AUTHORITY,
        environ: Mapping[str, str] | None = None,
        session: Any | None = None,
        clock: Callable[[], float] = time.monotonic,
        timeout_s: float = 60.0,
    ) -> None:
        if not tenant_id or not client_id:
            raise DeploymentError('tenant id and client id are required (--tenant-id/--client-id or AZURE_*_ID)')
        env = os.environ if environ is None else environ
        self.request_url = env.get('ACTIONS_ID_TOKEN_REQUEST_URL', '')
        self._request_token = env.get('ACTIONS_ID_TOKEN_REQUEST_TOKEN', '')
        if not self.request_url or not self._request_token:
            raise DeploymentError(
                'ACTIONS_ID_TOKEN_REQUEST_URL/ACTIONS_ID_TOKEN_REQUEST_TOKEN are not set; '
                'the job needs `permissions: id-token: write`'
            )
        self.tenant_id = tenant_id
        self.client_id = client_id
        self.scope = scope
        self.audience = audience
        self.token_url = f'{authority.rstrip("/")}/{tenant_id}/oauth2/v2.0/token'
        self.session = session or requests.Session()
        self.clock = clock
        self.timeout_s = timeout_s
        self._expires_at: float | None = None

    def seconds_remaining(self) -> float | None:
        """Return the seconds left on the last token, or ``None`` when none was issued yet."""
        return None if self._expires_at is None else self._expires_at - self.clock()

    def _github_id_token(self) -> str:
        separator = '&' if '?' in self.request_url else '?'
        response = self.session.request(
            'GET',
            f'{self.request_url}{separator}audience={self.audience}',
            headers={'Authorization': f'Bearer {self._request_token}', 'Accept': 'application/json'},
            timeout=self.timeout_s,
        )
        if int(response.status_code) != 200:
            raise DeploymentError(f'GitHub OIDC token request failed: HTTP {response.status_code}')
        try:
            value = str(response.json().get('value') or '')
        except (ValueError, AttributeError):
            value = ''
        if not value:
            raise DeploymentError('GitHub OIDC token response contained no token')
        return value

    def __call__(self) -> str:
        """Request a new GitHub ID token, exchange it at Entra ID and return the Fabric access token."""
        assertion = self._github_id_token()
        response = self.session.request(
            'POST',
            self.token_url,
            data={
                'grant_type': 'client_credentials',
                'client_id': self.client_id,
                'client_assertion_type': CLIENT_ASSERTION_TYPE,
                'client_assertion': assertion,
                'scope': self.scope,
            },
            timeout=self.timeout_s,
        )
        try:
            body = response.json() or {}
        except ValueError:
            body = {}
        token = str(body.get('access_token') or '')
        if int(response.status_code) != 200 or not token:
            detail = str(body.get('error_description') or body.get('error') or '')[:300]
            raise DeploymentError(f'Entra ID token exchange failed: HTTP {response.status_code} {detail}'.strip())
        expires_in = float(body.get('expires_in') or 0)
        self._expires_at = self.clock() + expires_in
        _log(f'acquired a Fabric token via GitHub OIDC (valid {expires_in:.0f}s)')
        return token


def run_test_notebook(
    client: FabricClient,
    workspace_id: str,
    notebook_id: str,
    *,
    parameters: Mapping[str, Any] | None = None,
    wait: bool = True,
    timeout_s: float = DEFAULT_JOB_TIMEOUT_S,
) -> dict[str, Any]:
    """Start a ``RunNotebook`` job and (optionally) wait for it.

    Parameters are sent as ``executionData.parameters``; booleans retain their boolean type.
    Raises ``DeploymentError`` unless the job ends in ``Completed`` and (when the job exposes a
    notebook exit value) the exit value is a successful ``NotebookResultContract`` whose
    version matches ``parameters['expected_version']``.
    """
    request_parameters = dict(parameters or {})
    request_parameters['_inlineInstallationEnabled'] = True
    body: dict[str, Any] = {
        'executionData': {
            'parameters': {
                name: {'value': value, 'type': 'bool' if isinstance(value, bool) else 'string'}
                for name, value in request_parameters.items()
            }
        }
    }
    _log(f'starting RunNotebook job for notebook {notebook_id}')
    response = client.request(
        'POST',
        f'workspaces/{workspace_id}/items/{notebook_id}/jobs/RunNotebook/instances',
        json=body,
        ok=(202,),
    )
    location = response.headers.get('Location')
    if not location:
        raise DeploymentError('RunNotebook returned 202 without a Location header')
    if not wait:
        return {'status': 'NotStarted', 'location': location}
    first_delay = _retry_after_seconds(response.headers, default=MIN_POLL_S)
    poll_url = f'{location}{"&" if "?" in location else "?"}beta=true'
    job = _poll(
        client, poll_url, terminal=JOB_TERMINAL, timeout_s=timeout_s, first_delay_s=first_delay, what='notebook job'
    )
    if job.get('status') != 'Completed':
        raise DeploymentError(
            f'notebook job ended with status {job.get("status")}: {json.dumps(job.get("failureReason"))}'
        )
    check_exit_value(job, expected_version=str((parameters or {}).get('expected_version') or '') or None)
    return job


# ── CLI ────────────────────────────────────────────────────────────────────


def _resolve_token(args: argparse.Namespace) -> str:
    token = args.token or os.environ.get('FABRIC_TOKEN', '')
    if not token and not args.refresh_token_with_az and not args.token_from_github_oidc:
        raise SystemExit(
            'error: pass --token, set FABRIC_TOKEN or use --token-from-github-oidc '
            '(scope https://api.fabric.microsoft.com/.default)'
        )
    return token


def _parse_params(items: Iterable[str]) -> dict[str, str]:
    params: dict[str, str] = {}
    for item in items:
        name, sep, value = item.partition('=')
        if not sep or not name:
            raise SystemExit(f'error: --param expects name=value, got {item!r}')
        params[name] = value
    return params


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--token', help='Fabric API bearer token (default: FABRIC_TOKEN env var)')
    parser.add_argument(
        '--refresh-token-with-az',
        action='store_true',
        help='on HTTP 401 (or when no token is given) acquire a fresh token with `az account get-access-token`',
    )
    parser.add_argument(
        '--token-from-github-oidc',
        action='store_true',
        help='mint (and keep renewing) tokens from a new GitHub Actions ID token per exchange; needs id-token: write',
    )
    parser.add_argument('--tenant-id', default=None, help='Entra tenant (default: AZURE_TENANT_ID)')
    parser.add_argument('--client-id', default=None, help='app registration client id (default: AZURE_CLIENT_ID)')
    parser.add_argument('--base-url', default=FABRIC_API, help=argparse.SUPPRESS)
    sub = parser.add_subparsers(dest='command', required=True)

    def _env_args(p: argparse.ArgumentParser) -> None:
        p.add_argument('--workspace-id', required=True)
        p.add_argument('--environment-id', required=True)

    p_deploy = sub.add_parser('deploy', help='upload the wheel, remove stale fabric_utils wheels, publish and wait')
    _env_args(p_deploy)
    p_deploy.add_argument('--wheel', required=True, type=Path)
    p_deploy.add_argument('--no-publish', action='store_true', help='stage only; do not publish')
    p_deploy.add_argument('--timeout-minutes', type=float, default=DEFAULT_PUBLISH_TIMEOUT_S / 60)

    p_upload = sub.add_parser('upload', help='upload a wheel to staging without publishing')
    _env_args(p_upload)
    p_upload.add_argument('--wheel', required=True, type=Path)

    p_publish = sub.add_parser('publish', help='publish the staged environment and wait')
    _env_args(p_publish)
    p_publish.add_argument('--timeout-minutes', type=float, default=DEFAULT_PUBLISH_TIMEOUT_S / 60)

    p_list = sub.add_parser('list', help='list staged (default) or published libraries as JSON')
    _env_args(p_list)
    p_list.add_argument('--published', action='store_true')

    p_run = sub.add_parser('run-notebook', help='run a notebook via the Job Scheduler and wait for it')
    p_run.add_argument('--workspace-id', required=True)
    p_run.add_argument('--notebook-id', required=True)
    p_run.add_argument('--param', action='append', default=[], metavar='NAME=VALUE')
    p_run.add_argument('--no-wait', action='store_true')
    p_run.add_argument('--timeout-minutes', type=float, default=DEFAULT_JOB_TIMEOUT_S / 60)
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entry point; returns the process exit code."""
    args = _build_parser().parse_args(argv)
    provider: Callable[[], str] | None = None
    remaining: Callable[[], float | None] | None = None
    try:
        if args.token_from_github_oidc:
            oidc = GithubOidcTokenProvider(
                args.tenant_id or os.environ.get('AZURE_TENANT_ID', ''),
                args.client_id or os.environ.get('AZURE_CLIENT_ID', ''),
            )
            provider, remaining = oidc, oidc.seconds_remaining
        elif args.refresh_token_with_az:
            provider = az_token_provider()
        client = FabricClient(
            _resolve_token(args),
            base_url=args.base_url,
            token_provider=provider,
            token_seconds_remaining=remaining,
        )
    except DeploymentError as exc:
        print(f'error: {exc}', file=sys.stderr)
        return 1
    try:
        if args.command == 'deploy':
            result = deploy(
                client,
                args.workspace_id,
                args.environment_id,
                args.wheel,
                publish=not args.no_publish,
                timeout_s=args.timeout_minutes * 60,
            )
        elif args.command == 'upload':
            result = {'uploaded': upload_wheel(client, args.workspace_id, args.environment_id, args.wheel)}
        elif args.command == 'publish':
            result = publish_and_wait(
                client, args.workspace_id, args.environment_id, timeout_s=args.timeout_minutes * 60
            )
        elif args.command == 'list':
            result = {
                'libraries': list_libraries(client, args.workspace_id, args.environment_id, published=args.published)
            }
        else:
            result = run_test_notebook(
                client,
                args.workspace_id,
                args.notebook_id,
                parameters=_parse_params(args.param),
                wait=not args.no_wait,
                timeout_s=args.timeout_minutes * 60,
            )
    except (FabricApiError, DeploymentError, FileNotFoundError, ValueError) as exc:
        print(f'error: {exc}', file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2, default=str))
    return 0


if __name__ == '__main__':
    sys.exit(main())

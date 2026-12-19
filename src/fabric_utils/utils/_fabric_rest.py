"""Retrying REST clients for the Fabric API and the OneLake table API (Spark-free).

``FabricRestClient`` talks to ``https://api.fabric.microsoft.com/v1``: bearer token from
:class:`~fabric_utils.utils._fabric_credential.FabricNotebookCredential`, retry on 429 and 5xx honouring
``Retry-After``, long-running-operation polling and ``continuationToken`` / ``continuationUri`` paging.
``OneLakeTableClient`` shares the same request, retry and token code for the OneLake Delta table endpoint
(``next_page_token`` paging). ``requests`` stays the HTTP library.

``scripts/deploy_environment.py`` keeps its own copy of this behaviour because it runs without the wheel.
"""

from __future__ import annotations

import json
import logging
import time
from dataclasses import replace
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

from ._retry import RetryPolicy, retry_call

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator, Mapping

__all__ = [
    'FABRIC_API_BASE_URL',
    'ONELAKE_TABLE_API_BASE_URL',
    'RETRYABLE_STATUS',
    'FabricApiError',
    'FabricOperationError',
    'FabricRestClient',
    'OneLakeTableClient',
]

logger = logging.getLogger(__name__)

FABRIC_API_BASE_URL = 'https://api.fabric.microsoft.com/v1'
ONELAKE_TABLE_API_BASE_URL = 'https://onelake.table.fabric.microsoft.com/delta'
FABRIC_SCOPE = 'https://api.fabric.microsoft.com/.default'

#: HTTP statuses that are retried (rate limiting and transient server errors).
RETRYABLE_STATUS: frozenset[int] = frozenset({429, 500, 502, 503, 504})

#: Terminal ``status`` values of a Fabric long-running operation.
OPERATION_TERMINAL: frozenset[str] = frozenset({'Succeeded', 'Failed', 'Cancelled', 'Undefined'})

_MIN_POLL_S = 5.0
_DEFAULT_RETRY = RetryPolicy(max_attempts=8, base_delay=1.0, max_delay=60.0)


class FabricApiError(RuntimeError):
    """A non-success HTTP response; ``retry_after`` carries the ``Retry-After`` seconds when present."""

    def __init__(self, method: str, url: str, status: int, body: str, retry_after: float | None = None) -> None:
        self.method, self.url, self.status, self.body = method, url, status, body
        self.retry_after = retry_after
        super().__init__(f'{method} {url} -> HTTP {status}: {body[:800]}')


class FabricOperationError(RuntimeError):
    """A long-running operation ended unsuccessfully or did not finish in time."""


class _DeadlineError(TimeoutError):
    """A request could not be sent, retried or answered before the caller's deadline."""


def _retry_after_seconds(headers: Mapping[str, str], default: float | None = None) -> float | None:
    raw = headers.get('Retry-After')
    if raw is None:
        return default
    try:
        return max(0.0, float(raw))
    except ValueError:
        return default


def _is_retryable_response(exc: BaseException) -> bool:
    return isinstance(exc, FabricApiError) and exc.status in RETRYABLE_STATUS


def _poll_delay(headers: Mapping[str, str]) -> float:
    """Return the wait before the next poll: the server's ``Retry-After`` (uncapped), else 5 s, at least 1 s."""
    return max(_retry_after_seconds(headers) or _MIN_POLL_S, 1.0)


def _json_or_empty(response: Any) -> dict[str, Any]:
    try:
        return response.json() or {}
    except ValueError:
        if response.text.strip():
            raise
        return {}


class _RestClient:
    """Shared request, retry and token handling for the REST clients below."""

    def __init__(
        self,
        base_url: str,
        token_provider: Callable[[], str],
        *,
        on_unauthorized: Callable[[], None] | None = None,
        session: Any | None = None,
        policy: RetryPolicy | None = None,
        timeout_s: float = 300.0,
    ) -> None:
        if session is None:
            import requests

            session = requests.Session()
        self.base_url = base_url.rstrip('/')
        base = urlsplit(self.base_url)
        self._origin = (base.scheme.lower(), base.netloc.lower())
        self.session = session
        self.policy = policy or _DEFAULT_RETRY
        self.timeout_s = timeout_s
        self._token_provider = token_provider
        self._on_unauthorized = on_unauthorized

    def url(self, path: str) -> str:
        """Return an absolute URL for ``path``.

        Every request carries the bearer token, so an absolute URL is used unchanged only when it is HTTPS on the
        base URL's host. That includes ``continuationUri`` and ``Location`` values taken from responses.

        Raises
        ------
        ValueError
            For an absolute URL with another scheme or host.
        """
        if '://' not in path:
            return f'{self.base_url}/{path.lstrip("/")}'
        parts = urlsplit(path)
        origin = (parts.scheme.lower(), parts.netloc.lower())
        if origin[0] != 'https' or origin != self._origin:
            raise ValueError(
                f'refusing to send the bearer token to {parts.scheme}://{parts.netloc}; '
                f'only https://{self._origin[1]} is allowed'
            )
        return path

    def request(
        self,
        method: str,
        path: str,
        *,
        ok: Iterable[int] = (200, 201, 202, 204),
        deadline: float | None = None,
        clock: Callable[[], float] = time.monotonic,
        **kwargs: Any,
    ) -> Any:
        """Send a request, retrying 429 and 5xx responses and refreshing the token once on 401.

        Parameters
        ----------
        method : str
            HTTP method.
        path : str
            Path relative to the base URL, or an absolute URL.
        ok : Iterable[int]
            Statuses treated as success.
        deadline : float | None
            ``clock()`` value by which the request, its retries and its response must finish. Each attempt's
            timeout is cut to the time left. A retry whose wait would pass the deadline is not made, and a response
            that arrives after the deadline is discarded.
        clock : Callable[[], float]
            Clock for ``deadline``, replaceable in tests.
        **kwargs : Any
            Forwarded to ``session.request`` (``params``, ``json``, ``data``, ``headers``, ``timeout``).

        Returns
        -------
        Any
            The ``requests`` response.

        Raises
        ------
        FabricApiError
            For a final status outside ``ok`` (after retries for 429 and 5xx).
        ValueError
            For an absolute URL outside the base URL's HTTPS origin.
        TimeoutError
            When ``deadline`` passes before a usable response arrives.
        """
        url = self.url(path)
        accepted = set(ok)
        extra_headers = kwargs.pop('headers', {})
        timeout = kwargs.pop('timeout', self.timeout_s)
        refreshed = False
        policy = self.policy

        def time_left() -> float | None:
            if deadline is None:
                return None
            remaining = deadline - clock()
            if remaining <= 0:
                raise _DeadlineError(f'{method} {url}: deadline passed')
            return remaining

        if deadline is not None:
            stop = deadline

            def bounded_sleep(seconds: float) -> None:
                if clock() + seconds > stop:
                    raise _DeadlineError(f'{method} {url}: the next retry would start after the deadline')
                self.policy.sleep(seconds)

            policy = replace(self.policy, sleep=bounded_sleep)

        def attempt(_: int) -> Any:
            nonlocal refreshed
            while True:
                remaining = time_left()
                headers = {'Authorization': f'Bearer {self._token_provider()}', **extra_headers}
                attempt_timeout = timeout if remaining is None else min(timeout, remaining)
                response = self.session.request(method, url, headers=headers, timeout=attempt_timeout, **kwargs)
                time_left()  # a response that arrives after the deadline is not used
                status = int(response.status_code)
                if status == 401 and self._on_unauthorized is not None and not refreshed and 401 not in accepted:
                    refreshed = True
                    logger.info('%s %s -> HTTP 401; refreshing the token', method, url)
                    self._on_unauthorized()
                    continue
                if status in accepted:
                    return response
                raise FabricApiError(
                    method,
                    url,
                    status,
                    getattr(response, 'text', '') or '',
                    _retry_after_seconds(response.headers),
                )

        return retry_call(
            attempt, policy=policy, description=f'{method} {url}', is_retryable=_is_retryable_response, log=logger
        )

    def get_json(self, path: str, **kwargs: Any) -> dict[str, Any]:
        """GET ``path`` and return the decoded JSON body (``{}`` when empty)."""
        return _json_or_empty(self.request('GET', path, **kwargs))

    def paginate(
        self,
        path: str,
        items_key: str,
        *,
        params: Mapping[str, str] | None = None,
        token_key: str = 'continuationToken',
        token_param: str = 'continuationToken',
        uri_key: str | None = 'continuationUri',
    ) -> Iterator[dict[str, Any]]:
        """Yield every item of a paged collection.

        Follows ``uri_key`` (an absolute URL) when the response has one, otherwise passes ``token_key`` back as the
        ``token_param`` query parameter. An empty token or the string ``'null'`` ends the listing.

        Parameters
        ----------
        path : str
            Collection path or URL.
        items_key : str
            Response key holding the page's items.
        params : Mapping[str, str] | None
            Query parameters of the first request.
        token_key : str
            Response key holding the continuation token.
        token_param : str
            Query parameter that carries the token on the next request.
        uri_key : str | None
            Response key holding a ready-made next-page URL (``None`` disables it).
        """
        next_path = path
        next_params: dict[str, str] | None = dict(params or {})
        while True:
            page = self.get_json(next_path, params=next_params) if next_params else self.get_json(next_path)
            yield from page.get(items_key) or []
            uri = page.get(uri_key) if uri_key else None
            token = page.get(token_key)
            if uri and uri != 'null':
                next_path, next_params = str(uri), None
            elif token and token != 'null':
                next_path, next_params = path, {**(params or {}), token_param: str(token)}
            else:
                return


class FabricRestClient(_RestClient):
    """Client for the Fabric REST API with retry, long-running-operation polling and paging.

    Parameters
    ----------
    credential : Any | None
        Object with ``get_token(*scopes)``; defaults to
        :class:`~fabric_utils.utils._fabric_credential.FabricNotebookCredential`.
    base_url : str
        API root (default ``https://api.fabric.microsoft.com/v1``).
    session : Any | None
        ``requests.Session``-compatible object (default: a new ``requests.Session``).
    policy : RetryPolicy | None
        Retry bounds for 429 and 5xx responses (default: 8 attempts, 1 s doubling up to 60 s).
    timeout_s : float
        Per-request timeout.
    """

    def __init__(
        self,
        credential: Any | None = None,
        *,
        base_url: str = FABRIC_API_BASE_URL,
        session: Any | None = None,
        policy: RetryPolicy | None = None,
        timeout_s: float = 300.0,
    ) -> None:
        if credential is None:
            from ._fabric_credential import FabricNotebookCredential

            credential = FabricNotebookCredential()
        self.credential = credential
        clear = getattr(credential, 'clear_cache', None)

        def on_unauthorized() -> None:
            if callable(clear):
                clear()

        super().__init__(
            base_url,
            lambda: str(credential.get_token(FABRIC_SCOPE).token),
            on_unauthorized=on_unauthorized if callable(clear) else None,
            session=session,
            policy=policy,
            timeout_s=timeout_s,
        )

    def run_long_operation(
        self,
        method: str,
        path: str,
        *,
        timeout_s: float = 30 * 60,
        fetch_result: bool = False,
        monotonic: Callable[[], float] = time.monotonic,
        **kwargs: Any,
    ) -> dict[str, Any]:
        """Send a request and, when the API answers 202, poll the long-running operation to its end.

        Parameters
        ----------
        method : str
            HTTP method of the initial request.
        path : str
            Path or URL of the initial request.
        timeout_s : float
            Total time allowed for polling: the waits, the poll requests and their retries, and fetching the
            result. When a ``Retry-After`` is longer than the time left, the call times out instead of polling early.
        fetch_result : bool
            After ``Succeeded``, return ``GET operations/{id}/result`` instead of the operation state.
        monotonic : Callable[[], float]
            Clock, replaceable in tests.
        **kwargs : Any
            Forwarded to :meth:`request`.

        Returns
        -------
        dict[str, Any]
            The synchronous response body, the final operation state, or the operation result.

        Raises
        ------
        FabricOperationError
            When the operation ends in ``Failed``, ``Cancelled`` or ``Undefined``, cannot be polled, or does
            not finish within ``timeout_s``.
        ValueError
            When the ``Location`` header points outside the base URL's HTTPS origin.
        """
        response = self.request(method, path, **kwargs)
        if int(response.status_code) != 202:
            return _json_or_empty(response)

        operation_id = response.headers.get('x-ms-operation-id')
        poll_url = response.headers.get('Location') or (f'operations/{operation_id}' if operation_id else None)
        if not poll_url:
            raise FabricOperationError('202 response without Location or x-ms-operation-id headers')
        if not operation_id:
            operation_id = poll_url.rstrip('/').rsplit('/', 1)[-1]
        self.url(poll_url)  # refuse a foreign Location before waiting on it

        deadline = monotonic() + timeout_s
        delay = _poll_delay(response.headers)
        try:
            while True:
                if monotonic() + delay > deadline:
                    raise _DeadlineError(f'the next poll of operation {operation_id} would start after the deadline')
                self.policy.sleep(delay)
                poll = self.request('GET', poll_url, deadline=deadline, clock=monotonic)
                body = _json_or_empty(poll)
                status = str(body.get('status') or '')
                logger.debug('operation %s: %s', operation_id, status or 'unknown')
                if status in OPERATION_TERMINAL:
                    if status != 'Succeeded':
                        raise FabricOperationError(
                            f'operation {operation_id} ended with status {status}: {json.dumps(body.get("error"))}'
                        )
                    if not fetch_result:
                        return body
                    return self.get_json(f'operations/{operation_id}/result', deadline=deadline, clock=monotonic)
                delay = _poll_delay(poll.headers)
        except _DeadlineError as exc:
            raise FabricOperationError(
                f'operation {operation_id} did not finish within {timeout_s:g} seconds ({exc})'
            ) from exc


class OneLakeTableClient(_RestClient):
    """Client for the OneLake Delta table API (``next_page_token`` paging, storage token).

    Parameters
    ----------
    token_provider : Callable[[], str]
        Returns a bearer token for the ``storage`` audience.
    base_url : str
        API root (default ``https://onelake.table.fabric.microsoft.com/delta``).
    session : Any | None
        ``requests.Session``-compatible object.
    policy : RetryPolicy | None
        Retry bounds for 429 and 5xx responses.
    timeout_s : float
        Per-request timeout.
    """

    def __init__(
        self,
        token_provider: Callable[[], str],
        *,
        base_url: str = ONELAKE_TABLE_API_BASE_URL,
        session: Any | None = None,
        policy: RetryPolicy | None = None,
        timeout_s: float = 30.0,
    ) -> None:
        super().__init__(base_url, token_provider, session=session, policy=policy, timeout_s=timeout_s)

    def list_pages(self, path: str, items_key: str, params: Mapping[str, str] | None = None) -> list[dict[str, Any]]:
        """Return every item of a ``next_page_token``-paged collection."""
        return list(
            self.paginate(
                path, items_key, params=params, token_key='next_page_token', token_param='page_token', uri_key=None
            )
        )

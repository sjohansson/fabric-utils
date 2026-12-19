"""Fabric-native credential for every audience notebookutils can mint tokens for.

In Microsoft Fabric notebooks, ``DefaultAzureCredential`` cannot discover the
workspace identity because Fabric does not expose an IMDS endpoint.  This module
provides a lightweight credential that obtains tokens via
``notebookutils.credentials.getToken()`` — the same mechanism already used
elsewhere in this package for Key Vault, Power BI, and storage tokens.

``FabricFirstCredential`` wraps a Fabric-native path with a fallback to any
standard ``azure-identity`` credential, so local development workflows
(``az login``, environment variables, etc.) continue to work unchanged.

The credential is scope-aware: the OAuth2 scope requested by callers
(``https://database.windows.net/.default``, ``https://vault.azure.net/.default``,
...) is mapped to the audience name ``notebookutils.credentials.getToken()``
expects (see :func:`resolve_fabric_audience`). Tokens are cached per audience and
refreshed ``TOKEN_REFRESH_MARGIN`` seconds before their ``expires_on`` (read from
the JWT ``exp`` claim when available).
"""

from __future__ import annotations

import base64
import json
import logging
import time
from threading import Lock
from typing import Any, NamedTuple

__all__ = [
    'TOKEN_REFRESH_MARGIN',
    'FabricFirstCredential',
    'FabricNotebookCredential',
    'FabricUnavailableError',
    'resolve_fabric_audience',
]

logger = logging.getLogger(__name__)

# notebookutils.credentials.getToken() expects an *audience* (a resource URI or
# one of Fabric's short names), not an OAuth2 scope.
_SQL_RESOURCE = 'https://database.windows.net/'

#: Ordered (scope prefix, notebookutils audience) pairs; first match wins.
_SCOPE_AUDIENCES: tuple[tuple[str, str], ...] = (
    ('https://database.windows.net', _SQL_RESOURCE),
    ('https://vault.azure.net', 'keyvault'),
    ('https://storage.azure.com', 'storage'),
    ('https://api.fabric.microsoft.com', 'pbi'),
    ('https://analysis.windows.net/powerbi', 'pbi'),
)

#: Seconds before ``expires_on`` at which a cached token is considered stale.
TOKEN_REFRESH_MARGIN = 300

#: Lifetime assumed when the token carries no readable ``exp`` claim.
_DEFAULT_TOKEN_LIFETIME = 3600


class FabricUnavailableError(RuntimeError):
    """Raised when the real Fabric ``notebookutils`` is definitively not present."""


def _is_fabric_runtime() -> bool:
    """Return True if running inside Microsoft Fabric (not the local stub)."""
    from ._notebookutils_stub import real_notebookutils

    return real_notebookutils() is not None


def _get_fabric_notebookutils() -> Any:
    """Return the *real* Fabric ``notebookutils`` module, or raise.

    Raises
    ------
    FabricUnavailableError
        If the real Fabric ``notebookutils`` is not available (local dev,
        container, CI, etc.).
    """
    from ._notebookutils_stub import real_notebookutils

    mod = real_notebookutils()
    if mod is None:
        raise FabricUnavailableError('Not running inside Microsoft Fabric — real notebookutils unavailable.')
    return mod


def resolve_fabric_audience(scope: str) -> str:
    """Map an OAuth2 scope to the audience understood by ``notebookutils.credentials.getToken``.

    Parameters
    ----------
    scope : str
        The scope requested through the ``get_token(*scopes)`` protocol.

    Returns
    -------
    str
        ``https://database.windows.net/`` for SQL scopes, ``keyvault`` for Key
        Vault, ``storage`` for Azure Storage, ``pbi`` for Fabric / Power BI
        scopes; any other scope is passed through unchanged.
    """
    if not scope or not scope.strip():
        raise ValueError('An OAuth scope is required.')
    normalized = scope.strip()
    lowered = normalized.lower()
    for prefix, audience in _SCOPE_AUDIENCES:
        if lowered.startswith(prefix):
            return audience
    return normalized


def _jwt_expiry(token: str) -> int | None:
    """Best-effort extraction of the ``exp`` claim from a JWT; ``None`` if unreadable."""
    try:
        payload_segment = token.split('.')[1]
        padded = payload_segment + '=' * (-len(payload_segment) % 4)
        claims = json.loads(base64.urlsafe_b64decode(padded.encode('ascii')).decode('utf-8'))
        exp = claims.get('exp')
        return int(exp) if exp is not None else None
    except Exception:
        return None


class _AccessToken(NamedTuple):
    """Minimal ``azure.identity.AccessToken``-compatible container."""

    token: str
    expires_on: int


def _is_fresh(token: Any, now: float) -> bool:
    expires_on = getattr(token, 'expires_on', None)
    return expires_on is not None and now < float(expires_on) - TOKEN_REFRESH_MARGIN


class FabricNotebookCredential:
    """Credential that obtains tokens via Fabric's ``notebookutils``.

    Implements the ``get_token(*scopes)`` protocol expected by
    ``direct_interface.connection`` (and any other azure-identity consumer).
    It serves every audience :func:`resolve_fabric_audience` knows about; tokens are cached per audience
    until ``TOKEN_REFRESH_MARGIN`` seconds before expiry.
    """

    def __init__(self) -> None:
        self._cached: dict[str, _AccessToken] = {}
        self._lock = Lock()

    def get_token(self, *scopes: str, **kwargs: Any) -> _AccessToken:
        """Return an access token for the audience matching the first scope.

        Parameters
        ----------
        *scopes : str
            OAuth2 scopes; the first one is mapped with
            :func:`resolve_fabric_audience`. At least one scope is required.
        **kwargs : Any
            Ignored.

        Returns
        -------
        _AccessToken
            A named tuple with ``.token`` (str) and ``.expires_on`` (int).

        Raises
        ------
        FabricUnavailableError
            If ``notebookutils`` is unavailable (not running in Fabric).
        """
        if not scopes:
            raise ValueError('At least one OAuth scope is required.')
        audience = resolve_fabric_audience(scopes[0])
        with self._lock:
            now = time.time()
            cached = self._cached.get(audience)
            if cached is not None and _is_fresh(cached, now):
                return cached
            nbu = _get_fabric_notebookutils()
            if not callable(getattr(getattr(nbu, 'credentials', None), 'getToken', None)):
                raise FabricUnavailableError('notebookutils.credentials.getToken is not available.')
            raw_token: str = nbu.credentials.getToken(audience)
            expires_on = _jwt_expiry(raw_token)
            if expires_on is None:
                # notebookutils does not expose expiry; assume 1 hour (Fabric default).
                expires_on = int(now) + _DEFAULT_TOKEN_LIFETIME
            token = _AccessToken(token=raw_token, expires_on=expires_on)
            self._cached[audience] = token
            return token

    def clear_cache(self) -> None:
        """Drop all cached tokens so the next call fetches fresh ones."""
        with self._lock:
            self._cached.clear()


class FabricFirstCredential:
    """Try the Fabric-native credential first, then fall back.

    This allows the same code path to work in Fabric notebooks (where
    ``notebookutils`` provides the token) *and* in local development
    (where ``DefaultAzureCredential`` or another ``azure-identity``
    credential is used).

    The Fabric path is only disabled permanently on a *definitive* failure
    (``notebookutils`` missing or lacking the credentials API). Transient
    failures fall back for the current call and the Fabric path is retried
    next time.

    Parameters
    ----------
    fallback : Any
        Any credential implementing ``get_token(*scopes)`` — typically
        ``DefaultAzureCredential``.
    """

    def __init__(self, fallback: Any) -> None:
        self._fabric = FabricNotebookCredential()
        self._fallback = fallback
        self._fabric_available: bool | None = None
        self._cached_fallback: dict[tuple[str, ...], Any] = {}

    def close(self) -> None:
        """Close the fallback credential if it supports closing."""
        close = getattr(self._fallback, 'close', None)
        if callable(close):
            close()

    def get_token(self, *scopes: str, **kwargs: Any) -> Any:
        """Obtain a token, preferring Fabric's native mechanism.

        Parameters
        ----------
        *scopes : str
            OAuth2 scopes (forwarded to the fallback credential).
        **kwargs : Any
            Forwarded to the fallback credential.

        Returns
        -------
        AccessToken
            From either the Fabric credential or the fallback.
        """
        fabric_exc: Exception | None = None
        first = scopes[0] if scopes else ''
        audience = resolve_fabric_audience(first) if first.strip() else '<none>'
        if self._fabric_available is not False:
            try:
                token = self._fabric.get_token(*scopes, **kwargs)
                self._fabric_available = True
                logger.debug('Obtained token for audience %r via notebookutils.credentials.getToken()', audience)
                return token
            except (FabricUnavailableError, ImportError) as exc:
                self._fabric_available = False
                logger.info(
                    'Fabric-native token unavailable (%s: %s); using %s from now on',
                    type(exc).__name__,
                    exc,
                    type(self._fallback).__name__,
                )
            except Exception as exc:
                fabric_exc = exc
                logger.warning(
                    'Fabric-native token for audience %r failed transiently (%s: %s); falling back to %s for this call',
                    audience,
                    type(exc).__name__,
                    exc,
                    type(self._fallback).__name__,
                )

        cached = self._cached_fallback.get(scopes)
        if cached is not None and _is_fresh(cached, time.time()):
            return cached
        try:
            token = self._fallback.get_token(*scopes, **kwargs)
        except Exception as fallback_exc:
            if fabric_exc is not None:
                fallback_exc.add_note(f'notebookutils.credentials.getToken failed first: {fabric_exc!r}')
            raise
        if getattr(token, 'expires_on', None) is not None:
            self._cached_fallback[scopes] = token
        else:
            self._cached_fallback.pop(scopes, None)
        return token

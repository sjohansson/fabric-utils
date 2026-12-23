"""SQLAlchemy engine factory for Direct Control orchestration workloads.

Connections authenticate with an Entra ID access token passed through the ODBC
``SQL_COPT_SS_ACCESS_TOKEN`` (1256) pre-connect attribute. Per Microsoft's
driver documentation the connection string must then *not* contain
``Authentication``, ``UID`` or ``PWD``, and the attribute value must be an
``ACCESSTOKEN`` structure: a 4-byte little-endian byte length followed by the
UTF-16-LE encoded token.

Connections run in autocommit mode. DIRECT's procedures manage their own transactions, and with
the driver's default implicit transaction every wrapper that ends in ``IF @@TRANCOUNT > 0 ROLLBACK``
would undo the work it just did and fail with error 266.
"""

from __future__ import annotations

import importlib
import logging
import struct
from functools import partial
from threading import Lock
from typing import Any, ClassVar

from .config import Config, ConfigError
from .retry import RetryPolicy, is_transient_error, retry_call

__all__ = ['DirectEngineFactory', 'pack_access_token']

logger = logging.getLogger(__name__)

_SQL_DRIVER = 'ODBC Driver 18 for SQL Server'
_SQL_SCOPE = 'https://database.windows.net/.default'
_SQL_COPT_SS_ACCESS_TOKEN = 1256
_FORBIDDEN_WITH_TOKEN = ('Authentication', 'UID', 'PWD')

EngineKey = tuple[str, ...]


def pack_access_token(token: str) -> bytes:
    """Encode a bearer token as the ODBC ``ACCESSTOKEN`` structure.

    Parameters
    ----------
    token : str
        The raw JWT access token.

    Returns
    -------
    bytes
        ``<uint32 little-endian byte length><UTF-16-LE token bytes>``.
    """
    encoded = token.encode('utf-16-le')
    return struct.pack(f'<I{len(encoded)}s', len(encoded), encoded)


class DirectEngineFactory:
    """Process-wide cache of SQLAlchemy engines keyed by every setting that shapes the engine (server, database, auth mode, identity, timeouts).

    Use :meth:`shared` to obtain the cached factory for the active
    :class:`~fabric_utils.direct_interface.config.Config`; every
    ``DirectDatabaseClient`` / ``DirectOrchestrator`` reuses the same engine and
    connection pool. Instantiating the class directly creates an uncached factory
    (useful for tests or ad-hoc settings).
    """

    _instances: ClassVar[dict[EngineKey, DirectEngineFactory]] = {}
    _registry_lock: ClassVar[Lock] = Lock()

    def __init__(self, *, settings: dict[str, Any] | None = None):
        """Configure the factory with explicit settings."""
        self._settings = settings
        self._engine: Any | None = None
        self._credential: Any | None = None
        self._lock = Lock()
        self._disposed = False

    # Registry -------------------------------------------------------------

    @classmethod
    def shared(cls) -> DirectEngineFactory:
        """Return the cached factory for the current configuration, creating it if needed."""
        settings = Config.get_engine_settings()
        key = cls._key_for(settings)
        with cls._registry_lock:
            factory = cls._instances.get(key)
            if factory is None:
                factory = cls(settings=settings)
                cls._instances[key] = factory
        return factory

    @classmethod
    def reset(cls) -> None:
        """Dispose every cached engine and clear the registry."""
        with cls._registry_lock:
            factories = list(cls._instances.values())
            cls._instances.clear()
        for factory in factories:
            factory.dispose()

    @classmethod
    def cached_keys(cls) -> tuple[EngineKey, ...]:
        """Return the keys of the currently cached factories."""
        with cls._registry_lock:
            return tuple(cls._instances)

    @staticmethod
    def _key_for(settings: dict[str, Any]) -> EngineKey:
        fields = (
            'server',
            'database',
            'auth_mode',
            'client_id',
            'tenant_id',
            'authority_host',
            'allow_interactive',
            'login_timeout',
            'query_timeout',
            'retry_attempts',
        )
        return tuple(
            str(settings.get(name, 'default') if name == 'auth_mode' else settings.get(name)) for name in fields
        )

    # Instance API -----------------------------------------------------------

    @property
    def settings(self) -> dict[str, Any]:
        """Return the (non-secret) engine settings this factory was built from."""
        if self._settings is None:
            self._settings = Config.get_engine_settings()
        return self._settings

    @property
    def key(self) -> EngineKey:
        """Return the settings-derived cache identity of this factory."""
        return self._key_for(self.settings)

    @property
    def retry_policy(self) -> RetryPolicy:
        """Return the retry policy derived from ``direct_control_retry_attempts``."""
        return RetryPolicy(max_attempts=int(self.settings.get('retry_attempts', 3)))

    @property
    def disposed(self) -> bool:
        """Whether :meth:`dispose` has been called; a disposed factory is closed for good."""
        return self._disposed

    def get_engine(self) -> Any:
        """Return a cached Engine instance, constructing it on first use.

        Raises
        ------
        RuntimeError
            If the factory was disposed. A disposed factory is closed (an engine built now
            would no longer be in the registry, so :meth:`reset` could never dispose it);
            call :meth:`shared` for a fresh factory.
        """
        engine = self._engine
        if engine is not None and not self._disposed:
            return engine
        with self._lock:
            if self._disposed:
                raise RuntimeError(
                    'DirectEngineFactory has been disposed and cannot build engines; '
                    'call DirectEngineFactory.shared() to obtain a fresh factory.'
                )
            if self._engine is None:
                self._engine = self._build_engine()
            return self._engine

    def dispose(self) -> None:
        """Dispose the pooled engine (if built), remove this factory from the registry and close it.

        Idempotent. Afterwards :meth:`get_engine` raises ``RuntimeError``; obtain a new
        factory with :meth:`shared`.
        """
        with self._lock:
            self._disposed = True
            engine, self._engine = self._engine, None
            self._credential = None
        if engine is not None:
            try:
                engine.dispose()
            except Exception:  # pragma: no cover - best effort cleanup
                logger.exception('Failed to dispose Direct Control engine')
        with self._registry_lock:
            if self._settings is not None:
                key = self._key_for(self._settings)
                if self._instances.get(key) is self:
                    del self._instances[key]

    def __enter__(self) -> DirectEngineFactory:
        """Return self so the factory can scope engine lifetime to a ``with`` block."""
        return self

    def __exit__(self, *_exc: object) -> None:
        """Dispose the engine on block exit."""
        self.dispose()

    # Internal helpers -------------------------------------------------------

    def _build_engine(self) -> Any:
        try:
            sqlalchemy_module = importlib.import_module('sqlalchemy')
        except ModuleNotFoundError as exc:  # pragma: no cover - surfaced in envs missing dependency
            raise ConfigError('sqlalchemy must be installed to build Direct Control connections.') from exc

        settings = self.settings
        credential = _create_credential(settings)
        self._credential = credential
        conn_str = _build_connection_string(settings)
        creator = partial(
            _connect_with_token,
            conn_str,
            credential,
            login_timeout=int(settings.get('login_timeout', 30)),
            query_timeout=int(settings.get('query_timeout', 300)),
            policy=self.retry_policy,
        )
        logger.info(
            'Creating Direct Control engine for %s/%s (auth_mode=%s, login_timeout=%ss, query_timeout=%ss)',
            settings['server'],
            settings['database'],
            settings.get('auth_mode'),
            settings.get('login_timeout'),
            settings.get('query_timeout'),
        )
        return sqlalchemy_module.create_engine(
            'mssql+pyodbc://',
            creator=creator,
            pool_pre_ping=True,
            pool_recycle=2700,
        )


def _create_credential(settings: dict[str, Any]) -> Any:
    """Instantiate the Azure credential matching the configured auth mode.

    * ``default`` → ``FabricFirstCredential`` which tries
    ``notebookutils.credentials.getToken('https://database.windows.net/')`` first (workspace identity or the
      notebook user) and falls back to ``DefaultAzureCredential`` for local
      development. Interactive browser login is excluded unless
      ``direct_control_allow_interactive`` is set.
    * ``service_principal`` → ``ClientSecretCredential``; the secret is resolved
      here and only retained inside the credential object.
    """
    auth_mode = settings.get('auth_mode', 'default')
    authority = settings.get('authority_host')
    try:
        identity_module = importlib.import_module('azure.identity')
    except ModuleNotFoundError as exc:  # pragma: no cover - surfaced when dependency missing
        raise ConfigError('azure-identity must be installed to build Direct Control connections.') from exc

    if auth_mode == 'service_principal':
        return identity_module.ClientSecretCredential(
            tenant_id=settings['tenant_id'],
            client_id=settings['client_id'],
            client_secret=Config.resolve_client_secret(),
            authority=authority,
        )

    from fabric_utils.utils._fabric_credential import FabricFirstCredential

    allow_interactive = bool(settings.get('allow_interactive', False))
    dac = identity_module.DefaultAzureCredential(
        exclude_interactive_browser=not allow_interactive,
        authority=authority,
    )
    return FabricFirstCredential(fallback=dac)


def _build_connection_string(settings: dict[str, Any]) -> str:
    """Build the ODBC connection string for token authentication (no Authentication/UID/PWD)."""
    server = settings['server']
    database = settings['database']
    for label, value in (('direct_control_server', server), ('direct_control_database', database)):
        # A separator or brace would let the value add or override attributes (the first occurrence wins in ODBC).
        if any(char in str(value) for char in ';{}'):
            raise ConfigError(f'{label} must not contain ";", "{{" or "}}".')
    conn_str = f'Driver={{{_SQL_DRIVER}}};Server={server};Database={database};Encrypt=yes;TrustServerCertificate=no;'
    lowered = conn_str.lower()
    for keyword in _FORBIDDEN_WITH_TOKEN:
        if f'{keyword.lower()}=' in lowered:  # pragma: no cover - defensive guard
            raise ConfigError(f'{keyword} must not be present when using an access token.')
    return conn_str


def _connect_with_token(
    conn_str: str,
    credential: Any,
    *,
    login_timeout: int,
    query_timeout: int,
    policy: RetryPolicy,
) -> Any:
    """Create a new pyodbc connection using an access token, retrying transient failures."""
    try:
        pyodbc_module = importlib.import_module('pyodbc')
    except ModuleNotFoundError as exc:  # pragma: no cover
        raise ConfigError('pyodbc must be installed to connect to Direct Control.') from exc

    def _attempt(attempt: int) -> Any:
        token = credential.get_token(_SQL_SCOPE)
        attrs_before: dict[int, Any] = {_SQL_COPT_SS_ACCESS_TOKEN: pack_access_token(token.token)}
        logger.debug('Opening Direct Control connection (attempt %d, login_timeout=%ss)', attempt, login_timeout)
        connection = pyodbc_module.connect(conn_str, attrs_before=attrs_before, timeout=login_timeout, autocommit=True)
        connection.timeout = query_timeout
        return connection

    return retry_call(
        _attempt,
        policy=policy,
        description='Direct Control connect',
        is_retryable=is_transient_error,
        log=logger,
    )

"""Configuration for Direct Control connections using canonical naming.

Canonical naming rules:

* Fabric Variable Library entries and environment overrides are ``direct_control_*``
  (environment variables are the upper-cased form, e.g. ``DIRECT_CONTROL_SERVER``).
* Key Vault secrets use the hyphenated form (``direct-control-client-secret``).
* Authentication is Entra ID only.

Lookup order for every setting: explicit :meth:`Config.reconfigure` overrides,
the Fabric Variable Library (name configurable via ``direct_control_variable_library`` /
``DIRECT_CONTROL_VARIABLE_LIBRARY``, default ``variables``), then environment variables.
"""

from __future__ import annotations

import os
import warnings
from pathlib import Path
from typing import Any, ClassVar

from fabric_utils.utils._notebookutils_stub import lazy_notebookutils

notebookutils = lazy_notebookutils()

__all__ = ['DEFAULT_LOGIN_TIMEOUT', 'DEFAULT_QUERY_TIMEOUT', 'DEFAULT_RETRY_ATTEMPTS', 'Config', 'ConfigError']

_PACKAGE_DIR = str(Path(__file__).resolve().parents[1])


class ConfigError(RuntimeError):
    """Raised when the Direct Control configuration cannot be hydrated."""


# Auth modes accepted by Config.
_VALID_AUTH_MODES = frozenset({'default', 'service_principal'})

DEFAULT_LOGIN_TIMEOUT = 30
DEFAULT_QUERY_TIMEOUT = 300
DEFAULT_RETRY_ATTEMPTS = 3
_DEFAULT_LIBRARY_NAME = 'variables'

_TRUE_VALUES = frozenset({'1', 'true', 'yes', 'y', 'on'})
_FALSE_VALUES = frozenset({'0', 'false', 'no', 'n', 'off', ''})


class Config:
    """Configuration for Direct Control connections with graceful fallbacks.

    Values are resolved once per process (``_ensure_initialized``) and cached on
    the class. Secrets are never cached: :meth:`resolve_client_secret` returns
    the value to the caller building the credential and nothing else retains it.
    """

    _variables: ClassVar[Any | None] = None
    _variables_error: ClassVar[BaseException | None] = None
    _initialized: ClassVar[bool] = False
    _overrides: ClassVar[dict[str, str]] = {}

    _ENV_OVERRIDES: ClassVar[dict[str, str]] = {
        'direct_control_variable_library': 'DIRECT_CONTROL_VARIABLE_LIBRARY',
        'direct_control_server': 'DIRECT_CONTROL_SERVER',
        'direct_control_database': 'DIRECT_CONTROL_DATABASE',
        'direct_control_auth_mode': 'DIRECT_CONTROL_AUTH_MODE',
        'direct_control_client_id': 'DIRECT_CONTROL_CLIENT_ID',
        'direct_control_client_secret': 'DIRECT_CONTROL_CLIENT_SECRET',
        'direct_control_tenant_id': 'DIRECT_CONTROL_TENANT_ID',
        'direct_control_authority_host': 'DIRECT_CONTROL_AUTHORITY_HOST',
        'direct_control_login_timeout': 'DIRECT_CONTROL_LOGIN_TIMEOUT',
        'direct_control_query_timeout': 'DIRECT_CONTROL_QUERY_TIMEOUT',
        'direct_control_retry_attempts': 'DIRECT_CONTROL_RETRY_ATTEMPTS',
        'direct_control_allow_interactive': 'DIRECT_CONTROL_ALLOW_INTERACTIVE',
        'key_vault_name': 'KEY_VAULT_NAME',
    }

    _CLIENT_SECRET_NAME: ClassVar[str] = 'direct-control-client-secret'

    # Resolved (non-secret) values -------------------------------------------
    direct_control_server: ClassVar[str | None] = None
    direct_control_database: ClassVar[str | None] = None
    direct_control_auth_mode: ClassVar[str | None] = None
    direct_control_client_id: ClassVar[str | None] = None
    direct_control_tenant_id: ClassVar[str | None] = None
    direct_control_authority_host: ClassVar[str | None] = None
    direct_control_login_timeout: ClassVar[int] = DEFAULT_LOGIN_TIMEOUT
    direct_control_query_timeout: ClassVar[int] = DEFAULT_QUERY_TIMEOUT
    direct_control_retry_attempts: ClassVar[int] = DEFAULT_RETRY_ATTEMPTS
    direct_control_allow_interactive: ClassVar[bool] = False

    # Variable library -------------------------------------------------------

    @classmethod
    def get_variable_library_name(cls) -> str:
        """Return the Fabric Variable Library name (override, env var, or ``variables``)."""
        override = cls._overrides.get('direct_control_variable_library')
        if override:
            return override
        env_value = os.getenv(cls._ENV_OVERRIDES['direct_control_variable_library'])
        return env_value or _DEFAULT_LIBRARY_NAME

    @classmethod
    def _load_variables(cls) -> Any | None:
        """Attempt to load the Fabric Variable Library once."""
        if cls._variables is not None or cls._variables_error is not None:
            return cls._variables

        library_name = cls.get_variable_library_name()
        try:
            cls._variables = notebookutils.variableLibrary.getLibrary(library_name)
        except Exception as exc:
            cls._variables_error = exc
            warnings.warn(
                f'Unable to load Fabric variables library "{library_name}" ({exc}). '
                'Variable libraries are read with the notebook identity, are not supported for service principals, '
                'and must be in the same workspace. Falling back to environment variables.',
                stacklevel=2,
                skip_file_prefixes=(_PACKAGE_DIR,),
            )
            cls._variables = None

        return cls._variables

    # Value resolution -------------------------------------------------------

    @classmethod
    def _env_name(cls, attr: str) -> str | None:
        return cls._ENV_OVERRIDES.get(attr)

    @classmethod
    def _get_value(cls, attr: str, *, required: bool, default: str | None = None) -> str | None:
        """Return a value from overrides, the Fabric library or environment variables."""
        override = cls._overrides.get(attr)
        if override not in (None, ''):
            return override

        library = cls._load_variables()
        if library is not None and hasattr(library, attr):
            value = getattr(library, attr)
            if value not in (None, ''):
                return str(value)

        env_var = cls._env_name(attr)
        if env_var:
            value = os.getenv(env_var)
            if value not in (None, ''):
                return value

        if default is not None:
            return default

        if required:
            library_name = cls.get_variable_library_name()
            library_status = f'not loaded: {cls._variables_error}' if cls._variables_error is not None else 'loaded'
            env_var = env_var or '<not configured>'
            raise ConfigError(
                f'Missing configuration value "{attr}". Looked in: overrides, Fabric Variable Library '
                f'"{library_name}" ({library_status}), environment variable {env_var}. Add a variable named {attr} '
                f'to the library or set {env_var}.'
            )

        return None

    @classmethod
    def _get_int(cls, attr: str, default: int, *, minimum: int = 0) -> int:
        raw = cls._get_value(attr, required=False)
        if raw is None:
            return default
        try:
            value = int(str(raw).strip())
        except ValueError as exc:
            raise ConfigError(f'{attr} must be an integer (got {raw!r}).') from exc
        if value < minimum:
            raise ConfigError(f'{attr} must be >= {minimum} (got {value}).')
        return value

    @classmethod
    def _get_bool(cls, attr: str, default: bool) -> bool:
        raw = cls._get_value(attr, required=False)
        if raw is None:
            return default
        normalized = str(raw).strip().lower()
        if normalized in _TRUE_VALUES:
            return True
        if normalized in _FALSE_VALUES:
            return False
        raise ConfigError(f'{attr} must be a boolean (got {raw!r}).')

    @classmethod
    def _resolve_secret(cls) -> str:
        """Resolve a secret from overrides/env first, then Key Vault. Never cached."""
        value = cls._get_value('direct_control_client_secret', required=False)
        if value not in (None, ''):
            return str(value)

        key_vault_name = cls._get_value('key_vault_name', required=True)
        from fabric_utils.utils.keyvault import get_secret_identity

        secret_name = cls._CLIENT_SECRET_NAME
        result = get_secret_identity(str(key_vault_name), secret_name)
        if not result.success:
            raise ConfigError(
                f'Unable to read secret "{secret_name}" from Key Vault "{key_vault_name}": {result.error_message}'
            )
        if result.data is None:
            raise ConfigError(f'Key Vault returned no value for secret "{secret_name}".')
        return result.data.get_secret_value()

    @classmethod
    def resolve_client_secret(cls) -> str:
        """Return the service principal client secret (env/override, else Key Vault).

        The value is returned to the caller and deliberately not stored on the
        class so that it only lives inside the credential object.
        """
        return cls._resolve_secret()

    # Lifecycle ----------------------------------------------------------------

    @classmethod
    def _ensure_initialized(cls) -> None:
        """Load configuration values once per interpreter session."""
        if cls._initialized:
            return

        cls.direct_control_server = cls._get_value('direct_control_server', required=True)
        cls.direct_control_database = cls._get_value('direct_control_database', required=True)

        auth_mode = (cls._get_value('direct_control_auth_mode', required=False, default='default') or 'default').lower()
        auth_mode = auth_mode.strip()
        if auth_mode not in _VALID_AUTH_MODES:
            raise ConfigError(f'direct_control_auth_mode must be one of {sorted(_VALID_AUTH_MODES)}.')
        cls.direct_control_auth_mode = auth_mode
        cls.direct_control_authority_host = cls._get_value('direct_control_authority_host', required=False)
        cls.direct_control_client_id = None
        cls.direct_control_tenant_id = None

        if auth_mode == 'service_principal':
            cls.direct_control_client_id = cls._get_value('direct_control_client_id', required=True)
            cls.direct_control_tenant_id = cls._get_value('direct_control_tenant_id', required=True)

        cls.direct_control_login_timeout = cls._get_int('direct_control_login_timeout', DEFAULT_LOGIN_TIMEOUT)
        cls.direct_control_query_timeout = cls._get_int('direct_control_query_timeout', DEFAULT_QUERY_TIMEOUT)
        cls.direct_control_retry_attempts = cls._get_int(
            'direct_control_retry_attempts', DEFAULT_RETRY_ATTEMPTS, minimum=1
        )
        cls.direct_control_allow_interactive = cls._get_bool('direct_control_allow_interactive', False)

        cls._initialized = True

    @classmethod
    def _reset(cls) -> None:
        """Reset cached configuration (useful for tests). Does not touch engines."""
        cls._variables = None
        cls._variables_error = None
        cls._initialized = False
        cls._overrides = {}
        cls.direct_control_server = None
        cls.direct_control_database = None
        cls.direct_control_auth_mode = None
        cls.direct_control_client_id = None
        cls.direct_control_tenant_id = None
        cls.direct_control_authority_host = None
        cls.direct_control_login_timeout = DEFAULT_LOGIN_TIMEOUT
        cls.direct_control_query_timeout = DEFAULT_QUERY_TIMEOUT
        cls.direct_control_retry_attempts = DEFAULT_RETRY_ATTEMPTS
        cls.direct_control_allow_interactive = False

    @classmethod
    def reconfigure(cls, **overrides: Any) -> None:
        """Replace the active configuration and dispose any cached engines.

        Parameters
        ----------
        **overrides : Any
            ``direct_control_*`` / ``key_vault_name`` values that take precedence
            over the Variable Library and environment variables. Pass no overrides
            to simply re-read the configuration sources. Values are stringified;
            ``None`` removes an override.

        Raises
        ------
        ConfigError
            If an override name is not a known setting.
        """
        unknown = sorted(set(overrides) - set(cls._ENV_OVERRIDES))
        if unknown:
            raise ConfigError(f'Unknown configuration override(s): {", ".join(unknown)}.')

        cls._reset()
        cls._overrides = {key: str(value) for key, value in overrides.items() if value is not None}

        from .connection import DirectEngineFactory  # local import: connection depends on config

        DirectEngineFactory.reset()

    # Public accessors -------------------------------------------------------

    @classmethod
    def get_engine_settings(cls) -> dict[str, Any]:
        """Return the non-secret fields required to build a SQLAlchemy engine."""
        cls._ensure_initialized()
        return {
            'server': cls.direct_control_server,
            'database': cls.direct_control_database,
            'auth_mode': cls.direct_control_auth_mode or 'default',
            'client_id': cls.direct_control_client_id,
            'tenant_id': cls.direct_control_tenant_id,
            'authority_host': cls.direct_control_authority_host,
            'login_timeout': cls.direct_control_login_timeout,
            'query_timeout': cls.direct_control_query_timeout,
            'retry_attempts': cls.direct_control_retry_attempts,
            'allow_interactive': cls.direct_control_allow_interactive,
        }

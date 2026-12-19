from __future__ import annotations

from types import SimpleNamespace

import pytest

import fabric_utils.direct_interface.config as direct_config
from fabric_utils.direct_interface.config import (
    DEFAULT_LOGIN_TIMEOUT,
    DEFAULT_QUERY_TIMEOUT,
    DEFAULT_RETRY_ATTEMPTS,
    Config,
    ConfigError,
)
from fabric_utils.direct_interface.connection import DirectEngineFactory


@pytest.fixture(autouse=True)
def reset_config(monkeypatch):
    """Ensure each test starts with a clean Config state and empty env overrides."""
    Config._reset()
    DirectEngineFactory.reset()
    for env_name in Config._ENV_OVERRIDES.values():
        monkeypatch.delenv(env_name, raising=False)
    yield
    Config._reset()
    DirectEngineFactory.reset()


def _stub_notebookutils(*, variable_library=None, credentials=None):
    return SimpleNamespace(variableLibrary=variable_library, credentials=credentials)


class _Library:
    def __init__(self, variables, *, expected_name='variables', calls=None):
        self.variables = variables
        self.expected_name = expected_name
        self.calls = calls if calls is not None else []

    def getLibrary(self, name: str):
        self.calls.append(name)
        assert name == self.expected_name
        return self.variables


class _FailingLibrary:
    def getLibrary(self, name: str):
        raise RuntimeError('library missing')


class _NoKeyVault:
    def getSecret(self, vault: str, secret: str):
        raise AssertionError('Key Vault should not be queried')


def _install(monkeypatch, *, variables=None, library=None, credentials=None):
    library = library or _Library(variables if variables is not None else SimpleNamespace())
    stub = _stub_notebookutils(variable_library=library, credentials=credentials or _NoKeyVault())
    monkeypatch.setattr(direct_config, 'notebookutils', stub, raising=False)
    return stub


def test_engine_settings_service_principal_does_not_expose_secret(monkeypatch):
    variables = SimpleNamespace(
        direct_control_server='my-server.database.windows.net',
        direct_control_database='DirectControl',
        direct_control_auth_mode='service_principal',
        direct_control_client_id='client-id',
        direct_control_tenant_id='tenant-id',
    )
    _install(monkeypatch, variables=variables)
    monkeypatch.setenv('DIRECT_CONTROL_CLIENT_SECRET', 'sp-secret')

    settings = Config.get_engine_settings()

    assert settings['server'] == 'my-server.database.windows.net'
    assert settings['database'] == 'DirectControl'
    assert settings['auth_mode'] == 'service_principal'
    assert settings['client_id'] == 'client-id'
    assert settings['tenant_id'] == 'tenant-id'
    assert 'client_secret' not in settings
    assert Config.resolve_client_secret() == 'sp-secret'
    # Secrets never land on the class.
    assert all(value != 'sp-secret' for value in vars(Config).values())
    assert not hasattr(Config, 'direct_control_uid')
    assert not hasattr(Config, 'direct_control_pwd')


def test_engine_settings_env_fallback_when_variables_library_missing(monkeypatch):
    _install(monkeypatch, library=_FailingLibrary())
    monkeypatch.setenv('DIRECT_CONTROL_SERVER', 'env-server')
    monkeypatch.setenv('DIRECT_CONTROL_DATABASE', 'env-db')

    with pytest.warns(
        UserWarning,
        match='Unable to load Fabric variables library "variables".*not supported for service principals',
    ):
        settings = Config.get_engine_settings()

    assert settings['server'] == 'env-server'
    assert settings['database'] == 'env-db'
    assert settings['auth_mode'] == 'default'
    assert settings['client_id'] is None
    assert settings['login_timeout'] == DEFAULT_LOGIN_TIMEOUT
    assert settings['query_timeout'] == DEFAULT_QUERY_TIMEOUT
    assert settings['retry_attempts'] == DEFAULT_RETRY_ATTEMPTS
    assert settings['allow_interactive'] is False


def test_missing_required_value_reports_library_and_environment(monkeypatch):
    _install(monkeypatch, variables=SimpleNamespace())

    with pytest.raises(
        ConfigError,
        match=r'Missing configuration value "direct_control_server".*Fabric Variable Library "variables" \(loaded\).*DIRECT_CONTROL_SERVER',
    ):
        Config.get_engine_settings()


def test_missing_required_value_reports_variable_library_load_failure(monkeypatch):
    _install(monkeypatch, library=_FailingLibrary())

    with pytest.warns(UserWarning), pytest.raises(ConfigError, match=r'not loaded: library missing'):
        Config.get_engine_settings()


def test_key_vault_errors_surface_as_config_error(monkeypatch):
    variables = SimpleNamespace(
        direct_control_server='server',
        direct_control_database='db',
        direct_control_auth_mode='service_principal',
        direct_control_client_id='client',
        direct_control_tenant_id='tenant',
        key_vault_name='vault',
    )

    _install(monkeypatch, variables=variables)
    from fabric_utils.result import Result
    from fabric_utils.utils import keyvault

    monkeypatch.setattr(
        keyvault,
        'get_secret_identity',
        lambda vault, secret: Result.failed('Key Vault down'),
    )

    # Non-secret settings resolve without touching Key Vault ...
    settings = Config.get_engine_settings()
    assert settings['auth_mode'] == 'service_principal'
    # ... the secret is only fetched on demand and failures are ConfigError.
    with pytest.raises(
        ConfigError, match='Unable to read secret "direct-control-client-secret" from Key Vault "vault": Key Vault down'
    ):
        Config.resolve_client_secret()


def test_key_vault_secret_resolved_with_hyphenated_name(monkeypatch):
    variables = SimpleNamespace(direct_control_server='s', direct_control_database='d', key_vault_name='vault')
    _install(monkeypatch, variables=variables)
    from fabric_utils.result import Result
    from fabric_utils.utils import keyvault
    from fabric_utils.utils.keyvault import SecretStr

    seen: list[tuple[str, str]] = []

    def get_secret_identity(vault: str, secret: str):
        seen.append((vault, secret))
        return Result.ok(SecretStr('from-vault'))

    monkeypatch.setattr(keyvault, 'get_secret_identity', get_secret_identity)

    assert Config.resolve_client_secret() == 'from-vault'
    assert seen == [('vault', 'direct-control-client-secret')]


def test_invalid_auth_mode_raises(monkeypatch):
    _install(monkeypatch, variables=SimpleNamespace(direct_control_server='s', direct_control_database='d'))
    monkeypatch.setenv('DIRECT_CONTROL_AUTH_MODE', 'sql')

    with pytest.raises(ConfigError, match='direct_control_auth_mode must be one of'):
        Config.get_engine_settings()


def test_timeouts_retry_and_interactive_from_library(monkeypatch):
    variables = SimpleNamespace(
        direct_control_server='s',
        direct_control_database='d',
        direct_control_login_timeout='15',
        direct_control_query_timeout=120,
        direct_control_retry_attempts='5',
        direct_control_allow_interactive='true',
    )
    _install(monkeypatch, variables=variables)

    settings = Config.get_engine_settings()

    assert settings['login_timeout'] == 15
    assert settings['query_timeout'] == 120
    assert settings['retry_attempts'] == 5
    assert settings['allow_interactive'] is True


def test_timeouts_from_env(monkeypatch):
    _install(monkeypatch, variables=SimpleNamespace(direct_control_server='s', direct_control_database='d'))
    monkeypatch.setenv('DIRECT_CONTROL_LOGIN_TIMEOUT', '7')
    monkeypatch.setenv('DIRECT_CONTROL_QUERY_TIMEOUT', '0')

    settings = Config.get_engine_settings()

    assert settings['login_timeout'] == 7
    assert settings['query_timeout'] == 0


@pytest.mark.parametrize(
    ('attr', 'value', 'message'),
    [
        ('DIRECT_CONTROL_LOGIN_TIMEOUT', 'soon', 'must be an integer'),
        ('DIRECT_CONTROL_QUERY_TIMEOUT', '-1', 'must be >= 0'),
        ('DIRECT_CONTROL_RETRY_ATTEMPTS', '0', 'must be >= 1'),
        ('DIRECT_CONTROL_ALLOW_INTERACTIVE', 'maybe', 'must be a boolean'),
    ],
)
def test_invalid_numeric_or_boolean_values_raise(monkeypatch, attr, value, message):
    _install(monkeypatch, variables=SimpleNamespace(direct_control_server='s', direct_control_database='d'))
    monkeypatch.setenv(attr, value)

    with pytest.raises(ConfigError, match=message):
        Config.get_engine_settings()


def test_variable_library_name_from_env(monkeypatch):
    calls: list[str] = []
    library = _Library(
        SimpleNamespace(direct_control_server='s', direct_control_database='d'),
        expected_name='orchestration',
        calls=calls,
    )
    _install(monkeypatch, library=library)
    monkeypatch.setenv('DIRECT_CONTROL_VARIABLE_LIBRARY', 'orchestration')

    assert Config.get_variable_library_name() == 'orchestration'
    Config.get_engine_settings()
    assert calls == ['orchestration']


def test_variable_library_defaults_to_variables(monkeypatch):
    calls: list[str] = []
    _install(
        monkeypatch,
        library=_Library(SimpleNamespace(direct_control_server='s', direct_control_database='d'), calls=calls),
    )

    Config.get_engine_settings()
    assert calls == ['variables']


def test_reconfigure_applies_overrides_and_resets_engines(monkeypatch):
    _install(
        monkeypatch, variables=SimpleNamespace(direct_control_server='lib-server', direct_control_database='lib-db')
    )
    assert Config.get_engine_settings()['server'] == 'lib-server'

    disposed: list[str] = []
    monkeypatch.setattr(DirectEngineFactory, 'reset', classmethod(lambda cls: disposed.append('reset')))

    Config.reconfigure(direct_control_server='override-server', direct_control_query_timeout=42)

    settings = Config.get_engine_settings()
    assert settings['server'] == 'override-server'
    assert settings['database'] == 'lib-db'
    assert settings['query_timeout'] == 42
    assert disposed == ['reset']


def test_reconfigure_rejects_unknown_keys(monkeypatch):
    _install(monkeypatch, variables=SimpleNamespace(direct_control_server='s', direct_control_database='d'))

    with pytest.raises(ConfigError, match='Unknown configuration override'):
        Config.reconfigure(direct_control_uid='legacy')


def test_reconfigure_without_overrides_rereads_sources(monkeypatch):
    _install(monkeypatch, variables=SimpleNamespace(direct_control_server='first', direct_control_database='d'))
    assert Config.get_engine_settings()['server'] == 'first'

    _install(monkeypatch, variables=SimpleNamespace(direct_control_server='second', direct_control_database='d'))
    assert Config.get_engine_settings()['server'] == 'first'  # cached
    Config.reconfigure()
    assert Config.get_engine_settings()['server'] == 'second'


def test_key_vault_full_host_name_is_normalised(monkeypatch):
    seen = []
    variables = SimpleNamespace(
        direct_control_server='s', direct_control_database='d', key_vault_name='myvault.vault.azure.net'
    )
    _install(monkeypatch, variables=variables)
    from fabric_utils.result import Result
    from fabric_utils.utils import keyvault
    from fabric_utils.utils.keyvault import SecretStr

    def get_secret_identity(vault: str, secret: str):
        seen.append((vault, secret))
        return Result.ok(SecretStr('value'))

    monkeypatch.setattr(keyvault, 'get_secret_identity', get_secret_identity)
    assert Config.resolve_client_secret() == 'value'
    assert seen == [('myvault.vault.azure.net', 'direct-control-client-secret')]

from __future__ import annotations

import struct
import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

import fabric_utils.direct_interface.config as direct_config
from fabric_utils.direct_interface import connection as conn_mod
from fabric_utils.direct_interface.config import Config, ConfigError
from fabric_utils.direct_interface.connection import DirectEngineFactory, pack_access_token
from fabric_utils.direct_interface.retry import RetryPolicy


@pytest.fixture(autouse=True)
def _pyodbc_importable(monkeypatch):
    """Let ``patch('pyodbc.connect')`` work where the native ODBC library is missing.

    pyodbc's extension needs the system ``libodbc``; these tests mock ``connect`` anyway, so a stand-in
    module is installed only when the real one cannot be imported (e.g. a bare WSL or container image).
    """
    try:
        import pyodbc  # noqa: F401
    except ImportError:
        stub = ModuleType('pyodbc')
        stub.connect = MagicMock(name='pyodbc.connect')  # type: ignore[attr-defined]
        stub.Error = Exception  # type: ignore[attr-defined]
        monkeypatch.setitem(sys.modules, 'pyodbc', stub)


class _PyodbcError(Exception):
    pass


@pytest.fixture(autouse=True)
def clean_state(monkeypatch):
    Config._reset()
    DirectEngineFactory.reset()
    for env_name in Config._ENV_OVERRIDES.values():
        monkeypatch.delenv(env_name, raising=False)
    yield
    Config._reset()
    DirectEngineFactory.reset()


def _configure(monkeypatch, **extra):
    variables = SimpleNamespace(direct_control_server='srv.database.windows.net', direct_control_database='DC', **extra)

    class Library:
        def getLibrary(self, name: str):
            return variables

    class Credentials:
        def getSecret(self, vault: str, secret: str):
            return 'kv-client-secret'

    monkeypatch.setattr(
        direct_config,
        'notebookutils',
        SimpleNamespace(variableLibrary=Library(), credentials=Credentials()),
        raising=False,
    )


def _settings(**overrides):
    base = {
        'server': 'srv.database.windows.net',
        'database': 'DC',
        'auth_mode': 'default',
        'client_id': None,
        'tenant_id': None,
        'authority_host': None,
        'login_timeout': 30,
        'query_timeout': 300,
        'retry_attempts': 3,
        'allow_interactive': False,
    }
    base.update(overrides)
    return base


# ---------------------------------------------------------------------------
# ACCESSTOKEN struct and connection string
# ---------------------------------------------------------------------------
def test_pack_access_token_exact_bytes():
    token = 'abc'
    packed = pack_access_token(token)

    utf16 = token.encode('utf-16-le')
    assert utf16 == b'a\x00b\x00c\x00'
    assert packed == struct.pack('<I', 6) + utf16
    assert packed == b'\x06\x00\x00\x00a\x00b\x00c\x00'
    assert len(packed) == 4 + 2 * len(token)


def test_pack_access_token_length_prefix_is_byte_length_little_endian():
    token = 'x' * 1000
    packed = pack_access_token(token)
    assert packed[:4] == (2000).to_bytes(4, 'little')
    assert packed[4:] == token.encode('utf-16-le')


@pytest.mark.parametrize(
    'overrides',
    [
        {'server': 'srv.database.windows.net;TrustServerCertificate=yes'},
        {'database': 'DC;Encrypt=no'},
        {'server': '{srv}'},
    ],
)
def test_connection_string_rejects_separators_in_server_and_database(overrides):
    """Regression: a ``;`` in a configured value could add or override connection attributes."""
    with pytest.raises(ConfigError, match='must not contain'):
        conn_mod._build_connection_string(_settings(**overrides))


def test_connection_string_has_no_authentication_uid_or_pwd():
    conn_str = conn_mod._build_connection_string(_settings())

    assert conn_str == (
        'Driver={ODBC Driver 18 for SQL Server};Server=srv.database.windows.net;Database=DC;'
        'Encrypt=yes;TrustServerCertificate=no;'
    )
    lowered = conn_str.lower()
    assert 'authentication=' not in lowered
    assert 'uid=' not in lowered
    assert 'pwd=' not in lowered


# ---------------------------------------------------------------------------
# _connect_with_token
# ---------------------------------------------------------------------------
def test_connect_with_token_passes_struct_and_timeouts():
    credential = MagicMock()
    credential.get_token.return_value = SimpleNamespace(token='tok', expires_on=9999999999)
    fake_conn = SimpleNamespace(timeout=0)
    policy = RetryPolicy(max_attempts=3, sleep=lambda _s: None)

    with patch('pyodbc.connect', return_value=fake_conn) as connect:
        result = conn_mod._connect_with_token(
            'Driver={x};Server=s;Database=d;',
            credential,
            login_timeout=12,
            query_timeout=345,
            policy=policy,
        )

    assert result is fake_conn
    assert fake_conn.timeout == 345
    connect.assert_called_once_with(
        'Driver={x};Server=s;Database=d;',
        attrs_before={1256: pack_access_token('tok')},
        autocommit=True,
        timeout=12,
    )
    credential.get_token.assert_called_once_with('https://database.windows.net/.default')


def test_connections_are_autocommit_so_wrappers_do_not_roll_back_their_own_work():
    """Regression: in the driver's default implicit transaction, ``IF @@TRANCOUNT > 0 ROLLBACK`` undid every open call.

    Against DIRECT 2.2.3 that made create_batch_instance, create_module_instance and
    create_batch_module_instances fail with error 266 on the happy path, persisting nothing.
    """
    credential = MagicMock()
    credential.get_token.return_value = SimpleNamespace(token='tok', expires_on=9999999999)

    with patch('pyodbc.connect', return_value=SimpleNamespace(timeout=0)) as connect:
        conn_mod._connect_with_token(
            'Driver={x};',
            credential,
            login_timeout=1,
            query_timeout=1,
            policy=RetryPolicy(max_attempts=1, sleep=lambda _s: None),
        )

    assert connect.call_args.kwargs['autocommit'] is True


def test_connect_retries_transient_failures_and_refreshes_token():
    credential = MagicMock()
    credential.get_token.side_effect = [
        SimpleNamespace(token='t1', expires_on=1),
        SimpleNamespace(token='t2', expires_on=1),
        SimpleNamespace(token='t3', expires_on=1),
    ]
    fake_conn = SimpleNamespace(timeout=0)
    sleeps: list[float] = []
    policy = RetryPolicy(max_attempts=3, base_delay=0.1, jitter=0, sleep=sleeps.append)
    transient = _PyodbcError('08001', '[08001] Cannot connect (53) (SQLDriverConnect)')

    with patch('pyodbc.connect', side_effect=[transient, transient, fake_conn]) as connect:
        result = conn_mod._connect_with_token('c', credential, login_timeout=1, query_timeout=2, policy=policy)

    assert result is fake_conn
    assert connect.call_count == 3
    assert len(sleeps) == 2
    tokens = [call.kwargs['attrs_before'][1256] for call in connect.call_args_list]
    assert tokens == [pack_access_token('t1'), pack_access_token('t2'), pack_access_token('t3')]


def test_connect_does_not_retry_login_failure():
    credential = MagicMock()
    credential.get_token.return_value = SimpleNamespace(token='t', expires_on=1)
    policy = RetryPolicy(max_attempts=3, sleep=lambda _s: None)
    login_failed = _PyodbcError('28000', 'Login failed for user. (18456) (SQLDriverConnect)')

    with patch('pyodbc.connect', side_effect=login_failed) as connect, pytest.raises(_PyodbcError):
        conn_mod._connect_with_token('c', credential, login_timeout=1, query_timeout=2, policy=policy)

    assert connect.call_count == 1


def test_connect_gives_up_after_policy_exhausted():
    credential = MagicMock()
    credential.get_token.return_value = SimpleNamespace(token='t', expires_on=1)
    policy = RetryPolicy(max_attempts=2, sleep=lambda _s: None)
    transient = _PyodbcError('HYT00', 'Login timeout expired (0) (SQLDriverConnect)')

    with patch('pyodbc.connect', side_effect=transient) as connect, pytest.raises(_PyodbcError):
        conn_mod._connect_with_token('c', credential, login_timeout=1, query_timeout=2, policy=policy)

    assert connect.call_count == 2


# ---------------------------------------------------------------------------
# Credential selection
# ---------------------------------------------------------------------------
def test_default_credential_excludes_interactive_browser():
    with patch('azure.identity.DefaultAzureCredential') as dac:
        credential = conn_mod._create_credential(_settings())

    dac.assert_called_once_with(exclude_interactive_browser=True, authority=None)
    assert type(credential).__name__ == 'FabricFirstCredential'
    assert credential._fallback is dac.return_value


def test_allow_interactive_enables_browser_fallback():
    with patch('azure.identity.DefaultAzureCredential') as dac:
        conn_mod._create_credential(_settings(allow_interactive=True, authority_host='https://login.example'))

    dac.assert_called_once_with(exclude_interactive_browser=False, authority='https://login.example')


def test_service_principal_credential_resolves_secret_only_into_credential(monkeypatch):
    _configure(
        monkeypatch,
        direct_control_auth_mode='service_principal',
        direct_control_client_id='cid',
        direct_control_tenant_id='tid',
        key_vault_name='vault',
    )
    settings = Config.get_engine_settings()
    from fabric_utils.result import Result
    from fabric_utils.utils import keyvault
    from fabric_utils.utils.keyvault import SecretStr

    monkeypatch.setattr(
        keyvault,
        'get_secret_identity',
        lambda vault, secret: Result.ok(SecretStr('kv-client-secret')),
    )

    with patch('azure.identity.ClientSecretCredential') as csc:
        credential = conn_mod._create_credential(settings)

    csc.assert_called_once_with(tenant_id='tid', client_id='cid', client_secret='kv-client-secret', authority=None)
    assert credential is csc.return_value
    assert 'client_secret' not in settings
    assert 'kv-client-secret' not in repr(vars(Config))


# ---------------------------------------------------------------------------
# DirectEngineFactory singleton / dispose / reconfigure
# ---------------------------------------------------------------------------
def test_shared_factory_is_cached_per_server_database_auth_mode(monkeypatch):
    _configure(monkeypatch)

    first = DirectEngineFactory.shared()
    second = DirectEngineFactory.shared()

    assert first is second
    assert first.key[:3] == ('srv.database.windows.net', 'DC', 'default')
    assert DirectEngineFactory.cached_keys() == (first.key,)


def test_shared_factory_builds_engine_once_and_reuses_it(monkeypatch):
    _configure(monkeypatch)
    with (
        patch('sqlalchemy.create_engine') as create_engine,
        patch('azure.identity.DefaultAzureCredential'),
    ):
        factory = DirectEngineFactory.shared()
        engine_a = factory.get_engine()
        engine_b = DirectEngineFactory.shared().get_engine()

    assert engine_a is engine_b is create_engine.return_value
    create_engine.assert_called_once()
    args, kwargs = create_engine.call_args
    assert args == ('mssql+pyodbc://',)
    assert kwargs['pool_pre_ping'] is True
    assert callable(kwargs['creator'])


def test_dispose_disposes_engine_and_evicts_from_registry(monkeypatch):
    _configure(monkeypatch)
    with patch('sqlalchemy.create_engine') as create_engine, patch('azure.identity.DefaultAzureCredential'):
        factory = DirectEngineFactory.shared()
        engine = factory.get_engine()
        factory.dispose()

    engine.dispose.assert_called_once()
    assert DirectEngineFactory.cached_keys() == ()
    assert factory._engine is None
    assert DirectEngineFactory.shared() is not factory
    assert create_engine.call_count == 1


def test_reset_disposes_all_cached_engines(monkeypatch):
    _configure(monkeypatch)
    with patch('sqlalchemy.create_engine') as create_engine, patch('azure.identity.DefaultAzureCredential'):
        factory = DirectEngineFactory.shared()
        engine = factory.get_engine()
    DirectEngineFactory.reset()

    engine.dispose.assert_called_once()
    assert DirectEngineFactory.cached_keys() == ()
    assert create_engine.call_count == 1


def test_reconfigure_rebuilds_engine_with_new_settings(monkeypatch):
    _configure(monkeypatch)
    with (
        patch('sqlalchemy.create_engine', side_effect=lambda *a, **k: MagicMock()) as create_engine,
        patch('azure.identity.DefaultAzureCredential'),
    ):
        old_factory = DirectEngineFactory.shared()
        old_engine = old_factory.get_engine()

        Config.reconfigure(direct_control_database='OtherDb')

        new_factory = DirectEngineFactory.shared()
        new_engine = new_factory.get_engine()

    old_engine.dispose.assert_called_once()
    assert new_factory is not old_factory
    assert new_factory.key[:3] == ('srv.database.windows.net', 'OtherDb', 'default')
    assert new_engine is not old_engine
    assert create_engine.call_count == 2


def test_factory_context_manager_disposes(monkeypatch):
    _configure(monkeypatch)
    with patch('sqlalchemy.create_engine'), patch('azure.identity.DefaultAzureCredential'):
        with DirectEngineFactory(settings=Config.get_engine_settings()) as factory:
            engine = factory.get_engine()
        engine.dispose.assert_called_once()


def test_retry_policy_derived_from_settings():
    factory = DirectEngineFactory(settings=_settings(retry_attempts=7))
    assert factory.retry_policy.max_attempts == 7
    assert not hasattr(factory, 'debug')


def test_creator_wires_timeouts_from_settings(monkeypatch):
    _configure(monkeypatch, direct_control_login_timeout='9', direct_control_query_timeout='99')
    fake_conn = SimpleNamespace(timeout=None)
    credential = MagicMock()
    credential.get_token.return_value = SimpleNamespace(token='tok', expires_on=1)

    with (
        patch('sqlalchemy.create_engine') as create_engine,
        patch.object(conn_mod, '_create_credential', return_value=credential),
        patch('pyodbc.connect', return_value=fake_conn) as connect,
    ):
        DirectEngineFactory.shared().get_engine()
        creator = create_engine.call_args.kwargs['creator']
        assert creator() is fake_conn

    assert connect.call_args.kwargs['timeout'] == 9
    assert fake_conn.timeout == 99


def test_missing_server_surfaces_config_error(monkeypatch):
    monkeypatch.setattr(
        direct_config,
        'notebookutils',
        SimpleNamespace(variableLibrary=SimpleNamespace(getLibrary=lambda name: SimpleNamespace())),
        raising=False,
    )
    with pytest.raises(ConfigError):
        DirectEngineFactory.shared()


def test_engine_cache_key_includes_identity_and_timeouts(monkeypatch):
    _configure(monkeypatch)
    base = DirectEngineFactory._key_for(Config.get_engine_settings())
    settings = Config.get_engine_settings()
    for name, value in [
        ('client_id', 'other-client'),
        ('tenant_id', 'other-tenant'),
        ('authority_host', 'login.example'),
        ('allow_interactive', True),
        ('login_timeout', 999),
        ('query_timeout', 999),
    ]:
        assert DirectEngineFactory._key_for({**settings, name: value}) != base, name


# ---------------------------------------------------------------------------
# Disposed factories are closed
# ---------------------------------------------------------------------------
def test_get_engine_after_dispose_raises_and_builds_nothing(monkeypatch):
    _configure(monkeypatch)
    with patch('sqlalchemy.create_engine') as create_engine, patch('azure.identity.DefaultAzureCredential'):
        factory = DirectEngineFactory.shared()
        factory.get_engine()
        factory.dispose()
        with pytest.raises(RuntimeError, match=r'DirectEngineFactory\.shared'):
            factory.get_engine()
    assert factory.disposed
    assert create_engine.call_count == 1


def test_get_engine_after_dispose_without_prior_engine_raises():
    factory = DirectEngineFactory(settings=_settings())
    factory.dispose()
    with pytest.raises(RuntimeError):
        factory.get_engine()


def test_dispose_is_idempotent(monkeypatch):
    _configure(monkeypatch)
    with patch('sqlalchemy.create_engine'), patch('azure.identity.DefaultAzureCredential'):
        factory = DirectEngineFactory.shared()
        engine = factory.get_engine()
        factory.dispose()
        factory.dispose()
    engine.dispose.assert_called_once()


def test_reset_disposes_every_engine(monkeypatch):
    _configure(monkeypatch)
    with (
        patch('sqlalchemy.create_engine', side_effect=lambda *a, **k: MagicMock()),
        patch('azure.identity.DefaultAzureCredential'),
    ):
        first = DirectEngineFactory.shared()
        engine_a = first.get_engine()
        third = DirectEngineFactory(settings=_settings(database='X'))
        with DirectEngineFactory._registry_lock:
            DirectEngineFactory._instances[third.key] = third
        engine_c = third.get_engine()
        DirectEngineFactory.reset()

    for engine in (engine_a, engine_c):
        engine.dispose.assert_called_once()
    assert DirectEngineFactory.cached_keys() == ()
    assert first.disposed and third.disposed


def test_with_block_exit_closes_factory(monkeypatch):
    _configure(monkeypatch)
    with patch('sqlalchemy.create_engine') as create_engine, patch('azure.identity.DefaultAzureCredential'):
        with DirectEngineFactory(settings=Config.get_engine_settings()) as factory:
            factory.get_engine()
        with pytest.raises(RuntimeError):
            factory.get_engine()
    assert create_engine.call_count == 1


def test_shared_hands_out_fresh_working_factory_after_dispose(monkeypatch):
    _configure(monkeypatch)
    with (
        patch('sqlalchemy.create_engine', side_effect=lambda *a, **k: MagicMock()) as create_engine,
        patch('azure.identity.DefaultAzureCredential'),
    ):
        old = DirectEngineFactory.shared()
        old_engine = old.get_engine()
        old.dispose()
        fresh = DirectEngineFactory.shared()
        fresh_engine = fresh.get_engine()
        assert fresh is not old
        assert fresh_engine is not old_engine
        assert DirectEngineFactory.cached_keys() == (fresh.key,)
        DirectEngineFactory.reset()
    fresh_engine.dispose.assert_called_once()
    assert create_engine.call_count == 2

"""Tests for utils/keyvault.py — Azure Key Vault secret retrieval (mock-based)."""

from __future__ import annotations

import sys
from unittest.mock import MagicMock, patch

import pytest

from fabric_utils.utils.keyvault import (
    get_secret,
    get_secret_identity,
    get_secret_sp,
    try_get_secret,
    vault_url,
)

NO_FABRIC = {'notebookutils': None}


def _make_mock_modules(secret_value: str | None = 'test_secret_value'):
    """Create mock azure modules for keyvault testing."""
    mock_secret = MagicMock()
    mock_secret.value = secret_value

    mock_client = MagicMock()
    mock_client.return_value.get_secret.return_value = mock_secret

    mock_identity = MagicMock()
    mock_identity.ClientSecretCredential = MagicMock(name='ClientSecretCredential')
    mock_identity.DefaultAzureCredential = MagicMock(name='DefaultAzureCredential')

    mock_kv_secrets = MagicMock()
    mock_kv_secrets.SecretClient = mock_client

    return mock_identity, mock_kv_secrets


def _sdk_modules(mock_identity, mock_kv_secrets, *, fabric=False):
    modules = {
        'azure.identity': mock_identity,
        'azure.keyvault': MagicMock(),
        'azure.keyvault.secrets': mock_kv_secrets,
    }
    if not fabric:
        modules.update(NO_FABRIC)
    return modules


def _fabric_module(secret_value: str = 'fabric_secret') -> MagicMock:
    """A stand-in for the real Fabric notebookutils (origin outside fabric_utils)."""
    nbu = MagicMock(name='notebookutils')
    nbu.__file__ = '/opt/spark/python/notebookutils/__init__.py'
    nbu.credentials.getSecret.return_value = secret_value
    return nbu


class TestVaultUrl:
    def test_name(self):
        assert vault_url('myvault') == 'https://myvault.vault.azure.net'

    def test_host(self):
        assert vault_url('myvault.vault.azure.net') == 'https://myvault.vault.azure.net'

    def test_url(self):
        assert vault_url('https://myvault.vault.azure.net/') == 'https://myvault.vault.azure.net'

    def test_sovereign_host(self):
        """Regression: non-public hosts got ``.vault.azure.net`` appended."""
        assert vault_url('myvault.vault.azure.cn') == 'https://myvault.vault.azure.cn'
        assert vault_url('myvault.vault.usgovcloudapi.net/') == 'https://myvault.vault.usgovcloudapi.net'

    def test_empty(self):
        with pytest.raises(ValueError):
            vault_url('  ')


class TestGetSecretSP:
    def test_success(self):
        mock_identity, mock_kv_secrets = _make_mock_modules()
        with patch.dict(sys.modules, _sdk_modules(mock_identity, mock_kv_secrets)):
            result = get_secret_sp('tenant', 'client', 'secret', 'vault', 'key')

        assert result.success
        assert result.data == 'test_secret_value'
        mock_identity.ClientSecretCredential.assert_called_once_with(
            tenant_id='tenant', client_id='client', client_secret='secret'
        )
        mock_kv_secrets.SecretClient.assert_called_once_with(
            vault_url='https://vault.vault.azure.net', credential=mock_identity.ClientSecretCredential.return_value
        )
        mock_kv_secrets.SecretClient.return_value.get_secret.assert_called_once_with('key')

    def test_sp_ignores_fabric_notebookutils(self):
        mock_identity, mock_kv_secrets = _make_mock_modules()
        nbu = _fabric_module()
        modules = _sdk_modules(mock_identity, mock_kv_secrets, fabric=True) | {'notebookutils': nbu}
        with patch.dict(sys.modules, modules):
            result = get_secret_sp('tenant', 'client', 'secret', 'vault', 'key')
        assert result.unwrap() == 'test_secret_value'
        nbu.credentials.getSecret.assert_not_called()

    def test_missing_azure_sdk(self):
        with patch.dict(sys.modules, {'azure.identity': None, 'azure.keyvault.secrets': None}):
            result = get_secret_sp('t', 'c', 's', 'v', 'k')
        assert not result.success
        assert isinstance(result.exception, ImportError)

    def test_secret_without_value_fails(self):
        mock_identity, mock_kv_secrets = _make_mock_modules(secret_value=None)
        with patch.dict(sys.modules, _sdk_modules(mock_identity, mock_kv_secrets)):
            result = get_secret_sp('t', 'c', 's', 'v', 'k')
        assert not result.success
        assert isinstance(result.exception, LookupError)


class TestGetSecretIdentity:
    def test_local_uses_sdk_with_fabric_first_credential(self):
        from fabric_utils.utils._fabric_credential import FabricFirstCredential

        mock_identity, mock_kv_secrets = _make_mock_modules()
        with patch.dict(sys.modules, _sdk_modules(mock_identity, mock_kv_secrets)):
            result = get_secret_identity('vault', 'key')

        assert result.success
        assert result.data == 'test_secret_value'
        mock_identity.DefaultAzureCredential.assert_called_once_with()
        credential = mock_kv_secrets.SecretClient.call_args.kwargs['credential']
        assert isinstance(credential, FabricFirstCredential)

    def test_fabric_uses_notebookutils_get_secret(self):
        mock_identity, mock_kv_secrets = _make_mock_modules()
        nbu = _fabric_module('fabric_secret')
        modules = _sdk_modules(mock_identity, mock_kv_secrets, fabric=True) | {'notebookutils': nbu}
        with patch.dict(sys.modules, modules):
            result = get_secret_identity('https://vault.vault.azure.net/', 'key')

        assert result.unwrap() == 'fabric_secret'
        nbu.credentials.getSecret.assert_called_once_with('https://vault.vault.azure.net', 'key')
        mock_kv_secrets.SecretClient.assert_not_called()

    def test_module_path_containing_package_name_is_not_stub(self):
        mock_identity, mock_kv_secrets = _make_mock_modules()
        nbu = _fabric_module('fabric_secret')
        nbu.__file__ = '/workspace/fabric_utils/notebookutils.py'
        modules = _sdk_modules(mock_identity, mock_kv_secrets, fabric=True) | {'notebookutils': nbu}
        with patch.dict(sys.modules, modules):
            result = get_secret_identity('https://vault.vault.azure.net/', 'key')

        assert result.unwrap() == 'fabric_secret'
        nbu.credentials.getSecret.assert_called_once_with('https://vault.vault.azure.net', 'key')
        mock_kv_secrets.SecretClient.assert_not_called()

    def test_fabric_get_secret_failure_is_captured(self):
        nbu = _fabric_module()
        nbu.credentials.getSecret.side_effect = RuntimeError('forbidden')
        with patch.dict(sys.modules, {'notebookutils': nbu}):
            result = get_secret_identity('vault', 'key')
        assert not result.success
        assert 'forbidden' in (result.error_message or '')

    def test_local_stub_is_not_mistaken_for_fabric(self):
        from fabric_utils.utils import _notebookutils_stub

        mock_identity, mock_kv_secrets = _make_mock_modules()
        modules = _sdk_modules(mock_identity, mock_kv_secrets, fabric=True) | {'notebookutils': _notebookutils_stub}
        with patch.dict(sys.modules, modules):
            result = get_secret_identity('vault', 'key')
        assert result.unwrap() == 'test_secret_value'
        mock_kv_secrets.SecretClient.assert_called_once()


class TestTryGetSecretAndGetSecret:
    def test_identity_when_no_sp_args(self):
        mock_identity, mock_kv_secrets = _make_mock_modules()
        with patch.dict(sys.modules, _sdk_modules(mock_identity, mock_kv_secrets)):
            assert try_get_secret('vault', 'key').unwrap() == 'test_secret_value'
        mock_identity.ClientSecretCredential.assert_not_called()
        mock_identity.DefaultAzureCredential.assert_called_once()

    def test_sp_when_all_sp_args(self):
        mock_identity, mock_kv_secrets = _make_mock_modules()
        with patch.dict(sys.modules, _sdk_modules(mock_identity, mock_kv_secrets)):
            result = try_get_secret('vault', 'key', tenant_id='t', client_id='c', client_secret='s')
        assert result.unwrap() == 'test_secret_value'
        mock_identity.ClientSecretCredential.assert_called_once()
        mock_identity.DefaultAzureCredential.assert_not_called()

    def test_partial_sp_args_fail(self):
        result = try_get_secret('vault', 'key', tenant_id='t')
        assert not result.success
        assert isinstance(result.exception, ValueError)

    def test_get_secret_returns_str(self):
        mock_identity, mock_kv_secrets = _make_mock_modules()
        with patch.dict(sys.modules, _sdk_modules(mock_identity, mock_kv_secrets)):
            assert get_secret('vault', 'key') == 'test_secret_value'

    def test_get_secret_raises_on_failure(self):
        modules = {'azure.identity': None, 'azure.keyvault.secrets': None, **NO_FABRIC}
        with patch.dict(sys.modules, modules), pytest.raises(ImportError):
            get_secret('vault', 'key')


class TestSecretRedaction:
    def test_result_repr_does_not_leak(self, caplog):
        import logging

        mock_identity, mock_kv_secrets = _make_mock_modules('SUPERSECRET')
        mods = {'azure.identity': mock_identity, 'azure.keyvault.secrets': mock_kv_secrets, **NO_FABRIC}
        with patch.dict(sys.modules, mods), caplog.at_level(logging.INFO):
            result = get_secret_identity('vault', 'key')
            logging.getLogger('t').info('%s %r', result, result)
        for text in (repr(result), str(result), f'{result}', caplog.text):
            assert 'SUPERSECRET' not in text
        assert result.unwrap() == 'SUPERSECRET'
        assert result.unwrap().get_secret_value() == 'SUPERSECRET'
        assert type(result.unwrap().get_secret_value()) is str

    def test_sp_result_repr_does_not_leak(self):
        mock_identity, mock_kv_secrets = _make_mock_modules('SUPERSECRET')
        with patch.dict(sys.modules, {'azure.identity': mock_identity, 'azure.keyvault.secrets': mock_kv_secrets}):
            result = try_get_secret('v', 's', tenant_id='t', client_id='c', client_secret='x')
        assert 'SUPERSECRET' not in repr(result)

    def test_client_and_credential_are_closed(self):
        mock_identity, mock_kv_secrets = _make_mock_modules('v')
        with patch.dict(sys.modules, {'azure.identity': mock_identity, 'azure.keyvault.secrets': mock_kv_secrets}):
            get_secret_sp('t', 'c', 'x', 'vault', 'key').unwrap()
        mock_kv_secrets.SecretClient.return_value.close.assert_called_once()
        mock_identity.ClientSecretCredential.return_value.close.assert_called_once()

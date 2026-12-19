"""Contract of the local notebookutils stub."""

from __future__ import annotations

import sys
from types import SimpleNamespace

import pytest

from fabric_utils.utils import _notebookutils_stub
from fabric_utils.utils._notebookutils_stub import is_stub, notebookutils

_NEW_CONTEXT_KEYS = (
    'rootRunId',
    'isForInteractive',
    'referenceTreePath',
    'rootNotebookId',
    'rootNotebookName',
    'rootWorkspaceId',
    'rootWorkspaceName',
    'activityId',
    'hcReplId',
    'clusterId',
    'poolName',
    'environmentId',
    'environmentWorkspaceId',
    'userId',
    'userName',
    'currentKernel',
    'productType',
)


def test_stub_marker_is_present_on_module_and_instance():
    assert is_stub(_notebookutils_stub)
    assert is_stub(notebookutils)


def test_path_containing_package_name_is_not_enough_to_be_stub():
    from types import SimpleNamespace

    module = SimpleNamespace(__file__='/workspace/fabric_utils/notebookutils.py')
    assert not is_stub(module)


def test_get_secret_two_arg_signature(monkeypatch):
    monkeypatch.setenv('FABRIC_SECRET_MY_KEY', 's3')
    assert notebookutils.credentials.getSecret('https://vault', 'my-key') == 's3'


def test_get_secret_missing_raises(monkeypatch):
    monkeypatch.delenv('FABRIC_SECRET_NOPE', raising=False)
    with pytest.raises(RuntimeError, match='FABRIC_SECRET_NOPE'):
        notebookutils.credentials.getSecret('v', 'nope')


@pytest.mark.parametrize(
    ('audience', 'var'),
    [
        ('keyvault', 'FABRIC_TOKEN_KEYVAULT'),
        ('storage', 'FABRIC_TOKEN_STORAGE'),
        ('pbi', 'FABRIC_TOKEN_PBI'),
        ('https://vault.azure.net', 'FABRIC_TOKEN_KEYVAULT'),
        ('https://storage.azure.com/', 'FABRIC_TOKEN_STORAGE'),
        ('https://analysis.windows.net/powerbi/api', 'FABRIC_TOKEN_PBI'),
    ],
)
def test_get_token_audiences(monkeypatch, audience, var):
    monkeypatch.setenv(var, 'tok')
    assert notebookutils.credentials.getToken(audience) == 'tok'


def test_get_token_missing_raises(monkeypatch):
    monkeypatch.delenv('FABRIC_TOKEN_KUSTO', raising=False)
    with pytest.raises(RuntimeError, match='FABRIC_TOKEN_KUSTO'):
        notebookutils.credentials.getToken('kusto')


@pytest.mark.parametrize('key', _NEW_CONTEXT_KEYS)
def test_new_runtime_context_keys_default_to_none(key, monkeypatch):
    monkeypatch.delenv(_notebookutils_stub.context_env_var(key), raising=False)
    assert notebookutils.runtime.context[key] is None


def test_lakehouse_list_accepts_max_results():
    with pytest.raises(RuntimeError, match='Not running in Microsoft Fabric'):
        notebookutils.lakehouse.list(workspaceId='workspace', maxResults=12)


def test_real_notebookutils_returns_none_for_stub(monkeypatch):
    monkeypatch.setitem(sys.modules, 'notebookutils', notebookutils)
    assert _notebookutils_stub.real_notebookutils() is None
    assert _notebookutils_stub.load_notebookutils() is notebookutils


def test_real_notebookutils_returns_none_when_module_missing(monkeypatch):
    monkeypatch.setitem(sys.modules, 'notebookutils', None)
    assert _notebookutils_stub.real_notebookutils() is None
    assert _notebookutils_stub.load_notebookutils() is notebookutils


def test_real_notebookutils_returns_module_when_loaded(monkeypatch):
    fabric_module = SimpleNamespace(credentials=SimpleNamespace())
    monkeypatch.setitem(sys.modules, 'notebookutils', fabric_module)
    assert _notebookutils_stub.real_notebookutils() is fabric_module
    assert _notebookutils_stub.load_notebookutils() is fabric_module


def test_fs_exists_resolves_against_local_lakehouse_root(monkeypatch, tmp_path):
    (tmp_path / 'Tables' / 'dbo' / 'orders').mkdir(parents=True)
    monkeypatch.setenv('FABRIC_LOCAL_LAKEHOUSE_ROOT', str(tmp_path))
    assert notebookutils.fs.exists('Tables/dbo/orders') is True
    assert notebookutils.fs.exists('/Tables/dbo/orders') is True
    assert notebookutils.fs.exists('Tables/dbo/missing') is False
    assert notebookutils.fs.exists('abfss://ws@onelake/Tables/dbo/orders') is False


def test_fs_exists_without_root_returns_false(monkeypatch):
    monkeypatch.delenv('FABRIC_LOCAL_LAKEHOUSE_ROOT', raising=False)
    assert notebookutils.fs.exists('Tables/dbo/orders') is False


def test_fs_ls_and_mkdirs_raise_outside_fabric():
    with pytest.raises(RuntimeError, match='Not running in Microsoft Fabric'):
        notebookutils.fs.ls('Files')
    with pytest.raises(RuntimeError, match='Not running in Microsoft Fabric'):
        notebookutils.fs.mkdirs('Files/new')


def test_delta_probe_uses_stub_fs(monkeypatch, tmp_path):
    from unittest.mock import MagicMock

    from fabric_utils.utils import delta

    (tmp_path / 'Tables' / 'dbo' / 'orders').mkdir(parents=True)
    monkeypatch.setenv('FABRIC_LOCAL_LAKEHOUSE_ROOT', str(tmp_path))
    monkeypatch.setattr(delta, 'notebookutils', notebookutils)
    spark = MagicMock()
    spark.catalog.databaseExists.return_value = False
    check = delta.table_exists_and_has_rows('dbo', 'orders', spark=spark)
    assert check.filesystem_path_exists is True

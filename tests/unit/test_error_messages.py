"""Error messages that tell the user what to do next; each test pins the key phrase."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest

from fabric_utils import autorun
from fabric_utils.lakehouse import catalog
from fabric_utils.lakehouse.catalog import LakehouseInfo
from fabric_utils.nb_contract import NotebookResultContract
from fabric_utils.patterns.transforms import deduplicate
from fabric_utils.utils._notebookutils_stub import notebookutils


def test_resolve_spark_message_explains_init_and_python_notebooks():
    with (
        patch('pyspark.sql.SparkSession.getActiveSession', return_value=None),
        pytest.raises(RuntimeError, match=r'call init\(spark=spark\)') as info,
    ):
        autorun._resolve_spark(None)
    assert 'skip init()' in str(info.value)


def test_list_all_tables_without_spark_on_flat_lakehouse_says_how_to_fix(monkeypatch):
    flat = LakehouseInfo(display_name='bronze', id='lh', schema_enabled=False, workspace_id='ws')
    monkeypatch.setattr(catalog, 'get_lakehouse', lambda *a, **k: flat)
    monkeypatch.setattr(catalog, 'is_current_workspace', lambda _id: True)
    with (
        patch('pyspark.sql.SparkSession.getActiveSession', return_value=None),
        pytest.raises(
            RuntimeError, match=r'list tables of a flat lakehouse; pass spark=spark or call init\(spark=spark\)'
        ),
    ):
        catalog.list_all_tables('bronze')


def test_table_path_on_schema_enabled_lakehouse_says_how_to_pass_a_schema():
    info = LakehouseInfo(display_name='silver', id='lh', schema_enabled=True)
    with pytest.raises(ValueError, match=r"schema-enabled; pass schema='dbo' or use 'dbo\.table'"):
        info.table_path('sales')


def test_deduplicate_without_ordering_lists_the_columns_it_looked_for():
    df = MagicMock()
    df.columns = ['id', 'name']
    df.sparkSession.conf.get.return_value = 'false'
    with pytest.raises(ValueError, match='deduplicate needs an ordering column') as info:
        deduplicate(df, ['id'])
    for column in ('__sequence_number', '__effective_start_ts', '__inserted_ts', '__last_seen_ts'):
        assert column in str(info.value)
    assert 'order_by' in str(info.value)


def test_exit_base64_outside_fabric_points_to_inspect_json(monkeypatch):
    monkeypatch.setitem(__import__('sys').modules, 'notebookutils', None)
    with pytest.raises(RuntimeError, match=r'only works inside a Fabric notebook; use inspect_json\(\)'):
        NotebookResultContract.ok().exit_base64()


def test_stub_variable_library_names_the_environment_variable(monkeypatch):
    monkeypatch.delenv('DIRECT_CONTROL_SERVER', raising=False)
    library = notebookutils.variableLibrary.getLibrary('variables')
    with pytest.raises(AttributeError, match='Missing env var: DIRECT_CONTROL_SERVER'):
        _ = library.direct_control_server


def test_stub_secret_and_token_name_the_environment_variable(monkeypatch):
    monkeypatch.delenv('FABRIC_SECRET_MY_SECRET', raising=False)
    monkeypatch.delenv('FABRIC_TOKEN_SQL', raising=False)
    with pytest.raises(RuntimeError, match='set FABRIC_SECRET_MY_SECRET'):
        notebookutils.credentials.getSecret('vault', 'my-secret')
    with pytest.raises(RuntimeError, match='set FABRIC_TOKEN_SQL'):
        notebookutils.credentials.getToken('sql')


def test_stub_lakehouse_accessors_name_the_runtime_context_variables():
    for call in (
        lambda: notebookutils.lakehouse.get('lh'),
        lambda: notebookutils.lakehouse.list(),
        lambda: notebookutils.lakehouse.listTables('lh'),
    ):
        with pytest.raises(RuntimeError, match='FABRIC_DEFAULT_LAKEHOUSE_NAME and FABRIC_CURRENT_WORKSPACE_ID'):
            call()


def test_stub_unknown_runtime_context_key_names_the_environment_variable():
    with pytest.raises(KeyError, match='set FABRIC_SOMETHING_ELSE'):
        notebookutils.runtime.context['somethingElse']

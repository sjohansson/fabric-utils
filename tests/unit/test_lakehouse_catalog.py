"""Catalog path resolution, schema detection and listing (no Spark; stub + env vars)."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from fabric_utils.lakehouse import catalog
from fabric_utils.lakehouse.catalog import LakehouseInfo, TableRef
from fabric_utils.utils._notebookutils_stub import context_env_var, notebookutils


def _artifact(name='lh', *, schema_enabled=True, abfs='abfss://ws@onelake/lh.Lakehouse'):
    props = {'abfsPath': abfs}
    if schema_enabled:
        props['defaultSchema'] = 'dbo'
    return SimpleNamespace(displayName=name, id='lh-id', workspaceId='ws-id', properties=props)


@pytest.fixture()
def fake_lakehouse(monkeypatch):
    api = MagicMock()
    monkeypatch.setattr(catalog.notebookutils, 'lakehouse', api, raising=False)
    return api


def test_context_env_var_mapping():
    assert context_env_var('currentWorkspaceId') == 'FABRIC_CURRENT_WORKSPACE_ID'
    assert context_env_var('defaultLakehouseName') == 'FABRIC_DEFAULT_LAKEHOUSE_NAME'


@pytest.fixture()
def stub_notebookutils(monkeypatch):
    """Point the catalog at the env-var stub, also inside Fabric where it holds the real notebookutils."""
    monkeypatch.setattr(catalog, 'notebookutils', notebookutils)


@pytest.mark.usefixtures('stub_notebookutils')
def test_runtime_context_reads_env_vars(monkeypatch):
    monkeypatch.setenv('FABRIC_CURRENT_WORKSPACE_ID', 'ws-1')
    monkeypatch.setenv('FABRIC_DEFAULT_LAKEHOUSE_NAME', 'bronze')
    monkeypatch.setenv('FABRIC_CURRENT_NOTEBOOK_ID', 'nb-1')
    assert notebookutils.runtime.context['currentNotebookId'] == 'nb-1'
    assert catalog.current_workspace_id() == 'ws-1'
    assert catalog.default_lakehouse_name() == 'bronze'


@pytest.mark.usefixtures('stub_notebookutils')
def test_runtime_context_unset_is_none(monkeypatch):
    monkeypatch.delenv('FABRIC_CURRENT_WORKSPACE_ID', raising=False)
    assert catalog.current_workspace_id() is None


def test_is_current_workspace_normalizes_guid(monkeypatch):
    monkeypatch.setattr(catalog, 'current_workspace_id', lambda: 'ABC-123')
    assert catalog.is_current_workspace(None)
    assert catalog.is_current_workspace(' abc-123 ')
    assert not catalog.is_current_workspace('other')


def test_schema_enabled_path_resolution(fake_lakehouse):
    fake_lakehouse.getWithProperties.return_value = _artifact()
    assert catalog.is_schema_enabled('lh') is True
    base = 'abfss://ws@onelake/lh.Lakehouse/Tables'
    assert catalog.resolve_table_path('orders', schema='sales', lakehouse='lh') == f'{base}/sales/orders'
    assert catalog.resolve_table_path('sales.orders', lakehouse='lh') == f'{base}/sales/orders'
    # schema defaults to the lakehouse default schema, never a hard-coded one
    assert catalog.resolve_table_path('orders', lakehouse='lh') == f'{base}/dbo/orders'


def test_flat_lakehouse_rejects_schema(fake_lakehouse):
    fake_lakehouse.getWithProperties.return_value = _artifact(schema_enabled=False)
    assert catalog.is_schema_enabled('lh') is False
    with pytest.raises(ValueError, match='does not support a schema'):
        catalog.resolve_table_path('orders', schema='sales', lakehouse='lh')


def test_three_part_table_name_and_lakehouse_match():
    info = LakehouseInfo('lh', 'id', True, abfs_path='abfss://x', default_schema='dbo')
    assert info.table_path('lh.sales.orders') == 'abfss://x/Tables/sales/orders'
    with pytest.raises(ValueError, match='targets lakehouse'):
        info.table_path('other.sales.orders')


def test_split_identifier_honors_quoted_dots_and_escaped_backticks():
    assert catalog.split_identifier('lh.`sales.region`.orders') == ['lh', 'sales.region', 'orders']
    assert catalog.split_identifier('`a``b`.table') == ['a`b', 'table']
    assert catalog.quote_identifier('a`b', 'c.d') == '`a``b`.`c.d`'
    assert catalog.split_identifier('`sales` . `orders`') == ['sales', 'orders']


def test_table_name_rejects_schema_mismatch_and_relative_lakehouse():
    info = LakehouseInfo('lh', 'id', True, abfs_path='abfss://x')
    with pytest.raises(ValueError, match='does not match schema'):
        info.table_path('lh.sales.orders', schema='other')
    with pytest.raises(ValueError, match='cannot include a lakehouse'):
        catalog.relative_table_path('lh.sales.orders')


def test_schema_enabled_without_default_requires_schema():
    info = LakehouseInfo('lh', 'id', True, abfs_path='abfss://x')
    with pytest.raises(ValueError, match='schema-enabled; pass schema='):
        info.table_path('t')


def test_relative_path_and_table_ref():
    assert catalog.relative_table_path('t') == 'Tables/t'
    assert catalog.relative_table_path('s.t') == 'Tables/s/t'
    ref = TableRef('lh', 's', 't')
    assert ref.qualified_name == '`lh`.`s`.`t`'
    assert ref.relative_path == 'Tables/s/t'


@pytest.mark.parametrize('table', ['orders.archive', 'a`b'])
def test_table_ref_relative_path_preserves_literal_table_name(table):
    ref = TableRef('lh', 'dbo', table)
    assert ref.relative_path == f'Tables/dbo/{table}'


def test_get_all_lakehouses_survives_property_failure(fake_lakehouse):
    fake_lakehouse.list.return_value = [_artifact('a'), _artifact('b')]

    def getter(name, *args):
        if name == 'b':
            raise RuntimeError('boom')
        return _artifact(name)

    fake_lakehouse.getWithProperties.side_effect = getter
    infos = catalog.get_all_lakehouses()
    assert [i.display_name for i in infos] == ['a', 'b']
    assert infos[0].schema_enabled is True


def test_list_all_tables_never_issues_use(fake_lakehouse, monkeypatch):
    fake_lakehouse.getWithProperties.return_value = _artifact()
    monkeypatch.setattr(catalog, 'current_workspace_id', lambda: 'ws-id')
    spark = MagicMock()

    def sql(stmt):
        df = MagicMock()
        if stmt.startswith('SHOW SCHEMAS'):
            df.collect.return_value = [('dbo',), ('information_schema',), ('sales',)]
        else:
            df.collect.return_value = [{'tableName': 't1', 'isTemporary': False}]
        return df

    spark.sql.side_effect = sql
    refs = catalog.list_all_tables('lh', spark=spark)
    assert [(r.schema, r.table) for r in refs] == [('dbo', 't1'), ('sales', 't1')]
    statements = [c.args[0] for c in spark.sql.call_args_list]
    assert not any(s.upper().startswith('USE') for s in statements)


class _SparkError(Exception):
    def __init__(self, condition: str):
        super().__init__(f'[{condition}] spark error')
        self._condition = condition

    def getCondition(self) -> str:
        return self._condition


@pytest.mark.parametrize('condition', ['SCHEMA_NOT_FOUND', 'TABLE_OR_VIEW_NOT_FOUND'])
def test_spark_listing_skips_only_a_schema_that_cannot_be_found(condition, caplog):
    # Regression: in Fabric, SHOW SCHEMAS listed a schema that SHOW TABLES then reported as SCHEMA_NOT_FOUND,
    # and that one schema failed the whole Spark listing.
    spark = MagicMock()

    def sql(stmt):
        df = MagicMock()
        if stmt.startswith('SHOW SCHEMAS'):
            df.collect.return_value = [('dbo',), ('ghost',)]
        elif 'ghost' in stmt:
            raise _SparkError(condition)
        else:
            df.collect.return_value = [{'tableName': 't1', 'isTemporary': False}]
        return df

    spark.sql.side_effect = sql
    info = LakehouseInfo('lh', 'lh-id', True)
    if condition != 'SCHEMA_NOT_FOUND':
        with pytest.raises(_SparkError):
            catalog._list_tables_spark(spark, info)
        return
    with caplog.at_level('WARNING', logger=catalog.__name__):
        refs = catalog._list_tables_spark(spark, info)
    assert [(r.schema, r.table) for r in refs] == [('dbo', 't1')]
    assert 'ghost' in caplog.text


def test_foreign_schema_lakehouse_uses_rest_instead_of_spark(fake_lakehouse, monkeypatch):
    artifact = SimpleNamespace(
        displayName='remote',
        id='remote-id',
        workspaceId='ws-foreign',
        properties={'defaultSchema': 'dbo'},
    )
    fake_lakehouse.getWithProperties.return_value = artifact
    monkeypatch.setattr(catalog, 'current_workspace_id', lambda: 'ws-current')
    spark = MagicMock()
    expected = [TableRef('remote', 'dbo', 'orders')]
    monkeypatch.setattr(catalog, '_list_tables_rest', lambda info, workspace: expected)

    result = catalog.list_all_tables('remote', workspace_id='ws-foreign', spark=spark)

    assert result == expected
    spark.sql.assert_not_called()


def test_foreign_flat_lakehouse_listing_is_rejected(fake_lakehouse, monkeypatch):
    artifact = SimpleNamespace(
        displayName='remote',
        id='remote-id',
        workspaceId='ws-foreign',
        properties={'abfsPath': 'abfss://remote'},
    )
    fake_lakehouse.getWithProperties.return_value = artifact
    monkeypatch.setattr(catalog, 'current_workspace_id', lambda: 'ws-current')
    with pytest.raises(ValueError, match='flat lakehouse in another workspace'):
        catalog.list_all_tables('remote', workspace_id='ws-foreign', spark=MagicMock())


def test_onelake_url_segments_are_percent_encoded():
    info = LakehouseInfo('my lh', '', True)
    url = catalog._onelake_catalog_url(info, 'My Workspace/1')
    assert 'My%20Workspace%2F1' in url
    assert 'my%20lh.Lakehouse' in url
    assert ' ' not in url


class _Resp:
    def __init__(self, status=200, payload=None, headers=None):
        self.status_code = status
        self._payload = payload
        self.headers = headers or {}
        self.text = ''

    def json(self):
        return self._payload


class _Session:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def request(self, method, url, **kwargs):
        self.calls.append((method, url, kwargs))
        return self.responses.pop(0)


def _patch_onelake_client(monkeypatch, responses):
    from fabric_utils.utils._fabric_rest import OneLakeTableClient
    from fabric_utils.utils._retry import RetryPolicy

    session = _Session(responses)
    sleeps: list[float] = []
    policy = RetryPolicy(max_attempts=4, base_delay=0, jitter=0, sleep=sleeps.append)
    monkeypatch.setattr(
        catalog, '_onelake_client', lambda: OneLakeTableClient(lambda: 'token', session=session, policy=policy)
    )
    return session, sleeps


def test_onelake_listing_follows_schema_and_table_pages(monkeypatch):
    session, _ = _patch_onelake_client(
        monkeypatch,
        [
            _Resp(200, {'schemas': [{'name': 'sales'}], 'next_page_token': 'schema-page-2'}),
            _Resp(200, {'schemas': [{'name': 'support'}]}),
            _Resp(200, {'tables': [{'name': 'orders'}], 'next_page_token': 'table-page-2'}),
            _Resp(200, {'tables': [{'name': 'returns'}]}),
            _Resp(200, {'tables': [{'name': 'tickets'}]}),
        ],
    )
    refs = catalog._list_tables_rest(LakehouseInfo('lh', 'lh-id', True), 'workspace-id')

    assert [(ref.schema, ref.table) for ref in refs] == [
        ('sales', 'orders'),
        ('sales', 'returns'),
        ('support', 'tickets'),
    ]
    assert session.calls[1][2]['params']['page_token'] == 'schema-page-2'
    assert session.calls[3][2]['params']['page_token'] == 'table-page-2'
    assert session.calls[0][2]['headers']['Authorization'] == 'Bearer token'


def test_onelake_listing_retries_429_then_succeeds(monkeypatch):
    session, sleeps = _patch_onelake_client(
        monkeypatch,
        [
            _Resp(429, None, {'Retry-After': '7'}),
            _Resp(503, None),
            _Resp(200, {'schemas': [{'name': 'sales'}]}),
            _Resp(200, {'tables': [{'name': 'orders'}]}),
        ],
    )
    refs = catalog._list_tables_rest(LakehouseInfo('lh', 'lh-id', True), 'workspace-id')

    assert [(ref.schema, ref.table) for ref in refs] == [('sales', 'orders')]
    assert len(session.calls) == 4
    assert sleeps[0] == 7.0


# -- default lakehouse vs foreign workspace ---------------------------------------------------------------------
def test_default_lakehouse_with_foreign_workspace_raises(fake_lakehouse, monkeypatch):
    monkeypatch.setattr(catalog, 'current_workspace_id', lambda: 'ws-current')
    with pytest.raises(ValueError, match='lakehouse name is required'):
        catalog.get_lakehouse(None, 'ws-other')
    fake_lakehouse.getWithProperties.assert_not_called()
    fake_lakehouse.get.assert_not_called()


def test_is_schema_enabled_default_with_foreign_workspace_raises_when_context_unknown(fake_lakehouse, monkeypatch):
    monkeypatch.setattr(catalog, 'current_workspace_id', lambda: None)
    with pytest.raises(ValueError):
        catalog.is_schema_enabled(None, 'ws-other')


def test_default_lakehouse_in_current_workspace_calls_getter_without_none(fake_lakehouse, monkeypatch):
    monkeypatch.setattr(catalog, 'current_workspace_id', lambda: 'WS-Current')
    fake_lakehouse.getWithProperties.return_value = _artifact()
    info = catalog.get_lakehouse(None, 'ws-current')
    fake_lakehouse.getWithProperties.assert_called_once_with()
    assert info.display_name == 'lh'


def test_named_lakehouse_in_foreign_workspace_passes_both(fake_lakehouse):
    fake_lakehouse.getWithProperties.return_value = _artifact()
    catalog.get_lakehouse('lh', 'ws-other')
    fake_lakehouse.getWithProperties.assert_called_once_with('lh', 'ws-other')


# ── TableName ─────────────────────────────────────────────────────────────


def test_table_name_parses_one_to_four_parts():
    from fabric_utils.lakehouse.catalog import TableName

    assert TableName.parse('t') == TableName(None, None, None, 't')
    assert TableName.parse('dbo.t') == TableName(None, None, 'dbo', 't')
    assert TableName.parse('lh.dbo.t') == TableName(None, 'lh', 'dbo', 't')
    assert TableName.parse('ws.lh.dbo.t') == TableName('ws', 'lh', 'dbo', 't')


def test_table_name_parse_is_backtick_aware():
    from fabric_utils.lakehouse.catalog import TableName

    name = TableName.parse('`my.lake`.dbo.`a``b`')
    assert (name.lakehouse, name.schema, name.table) == ('my.lake', 'dbo', 'a`b')
    assert name.sql == '`my.lake`.`dbo`.`a``b`'


@pytest.mark.parametrize('text', ['', 'a..b', '.a', 'a.', 'a.b.c.d.e', '`a.b', 'a.`b'])
def test_table_name_parse_rejects_bad_input(text):
    from fabric_utils.lakehouse.catalog import TableName

    with pytest.raises(ValueError):
        TableName.parse(text)


def test_table_name_sql_and_str_quote_parts_present():
    from fabric_utils.lakehouse.catalog import TableName

    assert TableName(None, None, None, 't').sql == '`t`'
    assert str(TableName('ws', 'lh', 'dbo', 't')) == '`ws`.`lh`.`dbo`.`t`'


def test_table_name_relative_path():
    from fabric_utils.lakehouse.catalog import TableName

    assert TableName.parse('lh.dbo.t').relative_path == 'Tables/dbo/t'
    assert TableName.parse('t').relative_path == 'Tables/t'


def test_table_name_with_defaults_fills_only_missing_parts():
    from fabric_utils.lakehouse.catalog import TableName

    name = TableName.parse('t').with_defaults(lakehouse='lh', schema='dbo')
    assert name == TableName(None, 'lh', 'dbo', 't')
    assert name.with_defaults(lakehouse='x', schema='y') == name


def test_table_name_rejects_workspace_without_lakehouse():
    from fabric_utils.lakehouse.catalog import TableName

    with pytest.raises(ValueError):
        TableName('ws', None, 'dbo', 't')


def test_table_name_rejects_workspace_without_schema():
    """Regression: ``ws.lh.<no schema>.t`` rendered as ``ws.lh.t``, i.e. lakehouse ``ws``, schema ``lh``."""
    from fabric_utils.lakehouse.catalog import TableName

    with pytest.raises(ValueError, match='schema'):
        TableName('ws', 'lh', None, 't')


def test_table_ref_derives_table_name_and_keeps_qualified_name():
    ref = TableRef(lakehouse='lh', schema='dbo', table='t')
    assert ref.name.sql == ref.qualified_name == '`lh`.`dbo`.`t`'
    assert TableRef(lakehouse='lh', schema=None, table='t').qualified_name == '`lh`.`t`'


def test_split_name_accepts_four_parts_and_paths_refuse_workspace():
    assert catalog._split_name('ws.lh.dbo.t', None) == ('ws', 'lh', 'dbo', 't')
    with pytest.raises(ValueError):
        catalog.relative_table_path('ws.lh.dbo.t')
    with pytest.raises(ValueError, match='more than four'):
        catalog._split_name('a.b.c.d.e', None)

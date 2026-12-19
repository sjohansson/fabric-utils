"""Smoke tests that call the real Fabric ``notebookutils`` and a real Fabric lakehouse.

They run only in the in-Fabric runner (``reference-notebooks/test-runner.ipynb``); everywhere else
``tests/conftest.py`` skips the ``fabric`` marker. They cover the runtime context, lakehouse discovery, credentials,
settings, maintenance statements and the PSA current view.
"""

from __future__ import annotations

import time
import uuid
from datetime import datetime

import pytest

pytestmark = pytest.mark.fabric

# Context keys every Fabric notebook run has; the remaining stub keys only exist in some run kinds.
_CORE_CONTEXT_KEYS = (
    'currentNotebookName',
    'currentNotebookId',
    'currentWorkspaceName',
    'currentWorkspaceId',
    'defaultLakehouseName',
    'defaultLakehouseId',
)


@pytest.fixture(scope='module')
def nbu():
    from fabric_utils.utils._notebookutils_stub import real_notebookutils

    module = real_notebookutils()
    if module is None:
        pytest.skip('real notebookutils is not importable')
    return module


@pytest.fixture(scope='module')
def lakehouse_info(nbu):
    from fabric_utils.lakehouse.catalog import get_lakehouse

    return get_lakehouse()


@pytest.fixture(scope='module')
def scratch_schema(spark_session, lakehouse_info):
    """Create a uniquely named schema in the default lakehouse and drop it (CASCADE) afterwards."""
    from fabric_utils.lakehouse.catalog import quote_identifier

    if not lakehouse_info.schema_enabled:
        pytest.skip('the default lakehouse is not schema-enabled; scratch schema tests need CREATE SCHEMA')
    name = f'fu_smoke_{uuid.uuid4().hex[:8]}'
    qualified = quote_identifier(lakehouse_info.display_name, name)
    spark_session.sql(f'CREATE SCHEMA {qualified}')
    try:
        yield name
    finally:
        spark_session.sql(f'DROP SCHEMA IF EXISTS {qualified} CASCADE')


def test_runtime_context_has_stub_keys(nbu):
    from fabric_utils.lakehouse.catalog import runtime_context

    context = runtime_context()
    missing_core = [key for key in _CORE_CONTEXT_KEYS if not context.get(key)]
    assert not missing_core, f'runtime context lacks core keys {missing_core}; keys present: {sorted(context)}'


def test_get_lakehouse_returns_id_path_and_schema_flag(lakehouse_info):
    assert lakehouse_info.id, f'no lakehouse id: {lakehouse_info}'
    assert lakehouse_info.abfs_path.startswith('abfss://'), f'unexpected abfs path: {lakehouse_info.abfs_path!r}'
    assert isinstance(lakehouse_info.schema_enabled, bool)
    if lakehouse_info.schema_enabled:
        assert lakehouse_info.default_schema, f'schema-enabled lakehouse without default schema: {lakehouse_info}'


def test_list_all_tables_spark_and_onelake_rest_agree(spark_session, lakehouse_info, monkeypatch):
    from fabric_utils.lakehouse import catalog

    if not lakehouse_info.schema_enabled:
        pytest.skip('the OneLake table API fallback only applies to schema-enabled lakehouses')

    try:
        via_spark = catalog._list_tables_spark(spark_session, lakehouse_info)
    except Exception as exc:
        if not catalog._error_condition(exc).startswith('SCHEMA_NOT_FOUND'):
            raise
        # Seen on Runtime 2.0: SHOW SCHEMAS IN `<lakehouse>` raises SCHEMA_NOT_FOUND. There is then nothing to
        # compare, so let the real failure drive the real OneLake table API fallback.
        via_rest = catalog.list_all_tables(spark=spark_session)
        assert all(ref.schema and ref.lakehouse == lakehouse_info.display_name for ref in via_rest), via_rest
        return

    # list_all_tables falls back to the REST API when the Spark listing raises (schema-enabled lakehouses).
    def _boom(*_args, **_kwargs):
        raise RuntimeError('forced: exercise the OneLake REST fallback')

    monkeypatch.setattr(catalog, '_list_tables_spark', _boom)
    via_rest = catalog.list_all_tables(spark=spark_session)

    def names(refs):
        return {(ref.schema.lower() if ref.schema else '', ref.table.lower()) for ref in refs}

    assert names(via_spark) == names(via_rest), (
        f'only in Spark: {sorted(names(via_spark) - names(via_rest))}; '
        f'only in REST: {sorted(names(via_rest) - names(via_spark))}'
    )


@pytest.mark.parametrize(
    'scope',
    ['https://storage.azure.com/.default', 'https://database.windows.net/.default'],
    ids=['storage', 'sql'],
)
def test_credential_helper_returns_tokens(nbu, scope):
    from fabric_utils.utils._fabric_credential import FabricNotebookCredential

    token = FabricNotebookCredential().get_token(scope)
    assert isinstance(token.token, str)
    assert token.token.count('.') == 2, f'token for {scope} is not a JWT'
    assert token.expires_on > time.time(), f'token for {scope} is already expired'


def test_init_applies_every_setting_and_runtime_defaults(spark_session):
    from fabric_utils import autorun
    from fabric_utils.spark_settings import SETTINGS

    autorun.reset()
    applied = autorun.init(spark=spark_session)

    rejected = [key for key, ok in applied.items() if not ok]
    assert not rejected, f'init() did not apply: {rejected}'
    wrong = {
        setting.key: spark_session.conf.get(setting.key, None)
        for setting in SETTINGS
        if str(spark_session.conf.get(setting.key, None)).lower() != setting.value.lower()
    }
    assert not wrong, f'settings read back with a different value than applied: {wrong}'

    for key in (
        'spark.microsoft.delta.optimize.fast.enabled',
        'spark.microsoft.delta.optimize.fileLevelTarget.enabled',
        'spark.microsoft.delta.targetFileSize.adaptive.enabled',
    ):
        assert str(spark_session.conf.get(key, None)).lower() == 'true', f'Runtime 2.0 default {key} is not true'


@pytest.fixture(scope='module')
def small_table(spark_session, scratch_schema):
    name = f'{scratch_schema}.maint'
    df = spark_session.range(0, 200).selectExpr('id', 'id % 5 as grp')
    for chunk in range(4):  # several small files
        df.where(f'id % 4 = {chunk}').write.format('delta').mode('append').saveAsTable(name)
    spark_session.sql(f'ALTER TABLE {name} CLUSTER BY (id)')
    return name


def test_maintenance_statements_run(spark_session, small_table):
    from fabric_utils.lakehouse.maintenance import optimize_table, purge_deletion_vectors, vacuum_table

    optimized = optimize_table(spark_session, small_table, full=True)
    assert optimized.success, f'OPTIMIZE FULL failed: {optimized.error_message}'

    vacuumed = vacuum_table(spark_session, small_table, dry_run=True)
    assert vacuumed.success, f'VACUUM DRY RUN failed: {vacuumed.error_message}'

    purged = purge_deletion_vectors(spark_session, small_table)
    assert purged.success, f'REORG PURGE failed: {purged.error_message}'


@pytest.fixture(scope='module')
def psa_table(spark_session, scratch_schema):
    """PSA table with a NULL change type, a tie on the effective start and a tied delete."""
    from fabric_utils.metadata_conventions import active_config

    cfg = active_config()
    name = f'{scratch_schema}.psa'
    t1, t2 = datetime(2026, 1, 1, 8), datetime(2026, 1, 2, 8)
    schema = (
        f'bk string, val string, {cfg.psa_effective_from} timestamp, {cfg.psa_change_type} string, '
        f'{cfg.psa_audit_id} long'
    )
    rows = [
        ('k1', 'k1-v1', t1, cfg.change_type_insert, 1),
        ('k1', 'k1-v2', t2, cfg.change_type_update, 2),  # latest version wins
        ('k2', 'k2-v1', t1, cfg.change_type_insert, 1),
        ('k2', 'k2-v1', t2, cfg.change_type_delete, 2),  # deleted: absent from the view
        ('k3', 'k3-null-type', t1, None, 1),  # NULL change type is not a delete: kept
        ('k4', 'k4-low-audit', t2, cfg.change_type_insert, 5),  # tie on effective start...
        ('k4', 'k4-high-audit', t2, cfg.change_type_update, 6),  # ...higher audit id wins
        ('k5', 'k5-v1', t1, cfg.change_type_insert, 1),
        ('k5', 'k5-update', t2, cfg.change_type_update, 7),  # tie on effective start...
        ('k5', 'k5-delete', t2, cfg.change_type_delete, 8),  # ...the delete has the higher audit id: absent
    ]
    spark_session.createDataFrame(rows, schema).write.format('delta').saveAsTable(name)
    return name


_EXPECTED_CURRENT = {'k1': 'k1-v2', 'k3': 'k3-null-type', 'k4': 'k4-high-audit'}


def _current_rows(spark, mlv: str, *, attempts: int = 12, delay: float = 10.0) -> dict[str, str]:
    """Read the view, retrying while a refresh is still landing."""
    rows: dict[str, str] = {}
    for _ in range(attempts):
        rows = {row['bk']: row['val'] for row in spark.table(mlv).collect()}
        if rows == _EXPECTED_CURRENT:
            break
        time.sleep(delay)
    return rows


def test_psa_current_mlv_default_and_recreate(spark_session, scratch_schema, psa_table):
    from fabric_utils.utils.delta import create_psa_current_mlv, refresh_mlv

    mlv = f'{scratch_schema}.psa_current'  # lowercase: Fabric stores view names in lowercase

    created = create_psa_current_mlv(mlv, psa_table, 'bk', spark=spark_session)
    assert created.success, f'CREATE ... IF NOT EXISTS failed: {created.error_message}'
    assert 'IF NOT EXISTS' in created.data
    assert '<=>' in created.data

    again = create_psa_current_mlv(mlv, psa_table, 'bk', spark=spark_session)
    assert again.success, f'second CREATE ... IF NOT EXISTS failed: {again.error_message}'

    refreshed = refresh_mlv(mlv, spark=spark_session)
    assert refreshed.success, f'REFRESH failed: {refreshed.error_message}'
    assert _current_rows(spark_session, mlv) == _EXPECTED_CURRENT

    replaced = create_psa_current_mlv(mlv, psa_table, 'bk', recreate=True, spark=spark_session)
    assert replaced.success, f'CREATE OR REPLACE failed: {replaced.error_message}'
    assert 'CREATE OR REPLACE' in replaced.data

    refreshed = refresh_mlv(mlv, full_refresh=True, spark=spark_session)
    assert refreshed.success, f'REFRESH FULL failed: {refreshed.error_message}'
    assert _current_rows(spark_session, mlv) == _EXPECTED_CURRENT

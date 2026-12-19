"""Maintenance SQL text and guard rails (MagicMock spark; no Spark session needed)."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from fabric_utils.lakehouse import maintenance as m
from fabric_utils.lakehouse.catalog import LakehouseInfo, TableRef


@pytest.fixture()
def spark():
    s = MagicMock()
    s.conf.get.return_value = None
    return s


def _statements(spark):
    return [c.args[0] for c in spark.sql.call_args_list]


def test_optimize_plain_zorder_vorder_full(spark):
    assert m.optimize_table(spark, 'sales.orders').success
    assert m.optimize_table(spark, 'sales.orders', zorder_by=['a', 'b'], vorder=True).success
    assert m.optimize_table(spark, 'sales.orders', full=True).success
    assert _statements(spark) == [
        'OPTIMIZE `sales`.`orders`',
        'OPTIMIZE `sales`.`orders` ZORDER BY (`a`, `b`) VORDER',
        'OPTIMIZE `sales`.`orders` FULL',
    ]


def test_optimize_zorder_with_full_rejected(spark):
    result = m.optimize_table(spark, 'sales.orders', zorder_by=['a'], full=True)
    assert not result.success
    spark.sql.assert_not_called()


def test_optimize_path_target(spark):
    m.optimize_table(spark, 'abfss://ws@onelake/lh.Lakehouse/Tables/dbo/t')
    assert _statements(spark) == ['OPTIMIZE delta.`abfss://ws@onelake/lh.Lakehouse/Tables/dbo/t`']


def test_failure_is_returned_not_raised(spark):
    spark.sql.side_effect = RuntimeError('nope')
    result = m.optimize_table(spark, 's.t')
    assert not result.success
    assert result.error_message is not None and 'nope' in result.error_message


def test_empty_target_fails(spark):
    assert not m.optimize_table(spark, '  ').success


def test_target_identifier_quotes_parsed_parts():
    assert m.target_identifier('a.`b.c`') == '`a`.`b.c`'


def test_target_identifier_rejects_backticks_in_paths():
    with pytest.raises(ValueError, match='Backticks are not supported'):
        m.target_identifier('abfss://account@onelake/lh/Tables/a`b')


def test_vacuum_default_uses_table_retention(spark):
    assert m.vacuum_table(spark, 's.t').success
    assert _statements(spark) == ['VACUUM `s`.`t`']


def test_vacuum_below_floor_refused_without_force(spark):
    result = m.vacuum_table(spark, 's.t', retention_hours=1)
    assert not result.success
    assert _statements(spark) == ['DESCRIBE DETAIL `s`.`t`']
    spark.conf.set.assert_not_called()


def test_vacuum_force_disables_check_and_restores(spark):
    spark.conf.get.return_value = 'true'
    result = m.vacuum_table(spark, 's.t', retention_hours=1, force=True, dry_run=True)
    assert result.success
    assert _statements(spark) == ['DESCRIBE DETAIL `s`.`t`', 'VACUUM `s`.`t` RETAIN 1 HOURS DRY RUN']
    sets = [c.args for c in spark.conf.set.call_args_list]
    assert sets == [(m._RETENTION_CHECK_KEY, 'false'), (m._RETENTION_CHECK_KEY, 'true')]


def test_vacuum_force_restores_even_on_failure(spark):
    spark.conf.get.return_value = None
    spark.sql.side_effect = RuntimeError('x')
    result = m.vacuum_table(spark, 's.t', retention_hours=0, force=True)
    assert not result.success
    spark.conf.unset.assert_called_once_with(m._RETENTION_CHECK_KEY)


@pytest.mark.parametrize(
    ('text', 'expected'),
    [
        ('interval 7 days', 168),
        ('interval 1 weeks', 168),
        ('168 hours', 168),
        ('30 minutes', 0.5),
        ('not an interval', None),
        (None, None),
    ],
)
def test_parse_interval_hours(text, expected):
    assert m._parse_interval_hours(text) == expected


def test_vacuum_refuses_retention_below_table_property(spark):
    detail = {'properties': {'delta.deletedFileRetentionDuration': 'interval 30 days'}}
    spark.sql.return_value.collect.return_value = [MagicMock(asDict=lambda **kwargs: detail)]

    result = m.vacuum_table(spark, 's.t', retention_hours=168)

    assert not result.success
    assert 'table retention of 720 hours' in result.error_message
    assert _statements(spark) == ['DESCRIBE DETAIL `s`.`t`']


def test_purge_deletion_vectors_sql(spark):
    assert m.purge_deletion_vectors(spark, 's.t').success
    assert _statements(spark) == ['REORG TABLE `s`.`t` APPLY (PURGE)']


def test_set_liquid_clustering_sql(spark):
    m.set_liquid_clustering(spark, 's.t', ['a', 'b'])
    m.set_liquid_clustering(spark, 's.t', [])
    assert _statements(spark) == [
        'ALTER TABLE `s`.`t` CLUSTER BY (`a`, `b`)',
        'ALTER TABLE `s`.`t` CLUSTER BY NONE',
    ]


# ── workspace-wide ───────────────────────────────────────────────────────


@pytest.fixture()
def workspace(monkeypatch):
    lh = LakehouseInfo('lh', 'id', True)
    refs = [TableRef('lh', 'dbo', 'orders'), TableRef('lh', 'dbo', 'orders_bkp')]
    monkeypatch.setattr(m, 'get_all_lakehouses', lambda ws=None: [lh, LakehouseInfo('skip', 'id2', True)])
    monkeypatch.setattr(m, 'list_all_tables', lambda name, wsn, wsid, spark=None: refs)
    monkeypatch.setattr(m, '_table_kind', lambda session, ref: ('MANAGED', 'delta'))
    return refs


def test_optimize_all_dry_run_by_default(spark, workspace):
    result = m.optimize_all_tables(spark=spark, exclude_lakehouses=['skip'])
    assert result.success
    data = result.data
    assert data.dry_run and data.tables_processed == 2
    assert data.statements[0] == 'OPTIMIZE `lh`.`dbo`.`orders`'
    spark.sql.assert_not_called()


def test_optimize_all_executes_when_not_dry_run(spark, workspace):
    result = m.optimize_all_tables(spark=spark, dry_run=False, vorder=True, exclude_lakehouses=['skip'])
    assert result.success
    assert _statements(spark) == [
        'OPTIMIZE `lh`.`dbo`.`orders` VORDER',
        'OPTIMIZE `lh`.`dbo`.`orders_bkp` VORDER',
    ]


def test_vacuum_all_refuses_below_floor(spark, workspace):
    assert not m.vacuum_all_tables(retention_hours=1, spark=spark).success


def test_vacuum_all_defaults_to_each_table_retention(spark, workspace):
    result = m.vacuum_all_tables(spark=spark, exclude_lakehouses=['skip'])
    assert result.success
    assert result.data.statements == ['VACUUM `lh`.`dbo`.`orders`', 'VACUUM `lh`.`dbo`.`orders_bkp`']


def test_vacuum_all_collects_per_table_errors(spark, workspace):
    spark.sql.side_effect = RuntimeError('vacuum failed')
    result = m.vacuum_all_tables(spark=spark, dry_run=False, exclude_lakehouses=['skip'])
    assert result.success and result.data.has_errors
    assert len(result.data.errors) == 2
    assert all('vacuum failed' in error.error for error in result.data.errors)


def test_foreign_workspace_maintenance_fails_without_sql(spark, monkeypatch):
    monkeypatch.setattr(m, 'current_workspace_id', lambda: 'ws-current')
    lakehouses = MagicMock()
    monkeypatch.setattr(m, 'get_all_lakehouses', lakehouses)

    result = m.optimize_all_tables(workspace_id='ws-foreign', spark=spark, dry_run=False)

    assert not result.success
    assert 'only target the current workspace' in result.error_message
    lakehouses.assert_not_called()
    spark.sql.assert_not_called()


def test_foreign_workspace_name_maintenance_fails_without_sql(spark, monkeypatch):
    monkeypatch.setattr(m, 'current_workspace_id', lambda: 'ws-current')
    monkeypatch.setattr(m, 'current_workspace_name', lambda: 'Current')
    lakehouses = MagicMock()
    monkeypatch.setattr(m, 'get_all_lakehouses', lakehouses)

    result = m.count_all_table_rows(workspace_name='Foreign', spark=spark)

    assert not result.success
    assert 'only target the current workspace' in result.error_message
    lakehouses.assert_not_called()
    spark.sql.assert_not_called()


def test_drop_by_pattern_requires_confirm(spark, workspace):
    refused = m.drop_tables_by_pattern(dry_run=False, spark=spark)
    assert not refused.success
    spark.sql.assert_not_called()

    ok = m.drop_tables_by_pattern(dry_run=False, confirm=True, spark=spark, exclude_lakehouses=['skip'])
    assert ok.success
    assert _statements(spark) == ['DROP TABLE IF EXISTS `lh`.`dbo`.`orders_bkp`']
    assert ok.data.tables_skipped == 1


@pytest.mark.parametrize('bad', ['_bkp', [], [''], ['  '], ['_bkp', '']])
def test_drop_by_pattern_rejects_bad_patterns(spark, workspace, bad):
    result = m.drop_tables_by_pattern(dry_run=False, confirm=True, spark=spark, suffix_patterns=bad)
    assert not result.success
    assert result.error_message
    spark.sql.assert_not_called()


def test_drop_by_pattern_scans_only_included_lakehouses(spark, workspace, monkeypatch):
    scanned = []

    def list_tables(name, workspace_name, workspace_id, *, spark=None):
        scanned.append(name)
        return [TableRef(name, 'dbo', f'{name}_bkp')]

    monkeypatch.setattr(m, 'list_all_tables', list_tables)
    result = m.drop_tables_by_pattern(spark=spark, include_lakehouses=['lh'])
    assert result.success
    assert scanned == ['lh']
    assert result.data.statements == ['DROP TABLE IF EXISTS `lh`.`dbo`.`lh_bkp`']


def test_drop_by_pattern_refuses_too_many_matches_before_dropping(spark, workspace, monkeypatch):
    refs = [TableRef('lh', 'dbo', 'orders_bkp'), TableRef('lh', 'dbo', 'customers_bkp')]
    monkeypatch.setattr(m, 'list_all_tables', lambda name, wsn, wsid, spark=None: refs)
    result = m.drop_tables_by_pattern(
        spark=spark,
        dry_run=False,
        confirm=True,
        max_tables=1,
        exclude_lakehouses=['skip'],
    )
    assert not result.success
    assert '2 tables match' in result.error_message
    spark.sql.assert_not_called()


def test_drop_by_pattern_collects_per_table_errors(spark, workspace):
    spark.sql.side_effect = RuntimeError('drop failed')
    result = m.drop_tables_by_pattern(spark=spark, dry_run=False, confirm=True, exclude_lakehouses=['skip'])
    assert result.success and result.data.has_errors
    assert len(result.data.errors) == 1
    assert 'drop failed' in result.data.errors[0].error


def test_failed_tables_not_counted_as_processed(spark, workspace):
    spark.sql.side_effect = RuntimeError('bad')
    result = m.optimize_all_tables(spark=spark, dry_run=False, exclude_lakehouses=['skip'])
    assert result.data.tables_processed == 0
    assert len(result.data.errors) == 2


def test_per_table_errors_are_collected(spark, workspace):
    spark.sql.side_effect = RuntimeError('bad')
    result = m.optimize_all_tables(spark=spark, dry_run=False, exclude_lakehouses=['skip'])
    assert result.success and result.data.has_errors
    assert 'bad' in result.data.render()


def test_workspace_operations_skip_views_and_non_delta_tables(spark, workspace, monkeypatch):
    refs = [
        TableRef('lh', 'dbo', 'view'),
        TableRef('lh', 'dbo', 'mlv'),
        TableRef('lh', 'dbo', 'parquet'),
        TableRef('lh', 'dbo', 'delta'),
    ]
    monkeypatch.setattr(m, 'list_all_tables', lambda name, wsn, wsid, spark=None: refs)
    kinds = {
        'view': ('VIEW', ''),
        'mlv': ('MATERIALIZED LAKE VIEW', 'delta'),
        'parquet': ('MANAGED', 'parquet'),
        'delta': ('MANAGED', 'delta'),
    }
    monkeypatch.setattr(m, '_table_kind', lambda session, ref: kinds[ref.table])

    result = m.optimize_all_tables(spark=spark, exclude_lakehouses=['skip'])

    assert result.success
    assert result.data.tables_skipped == 3
    assert result.data.skipped_reasons == [
        '`lh`.`dbo`.`view`: view',
        '`lh`.`dbo`.`mlv`: materialized view',
        '`lh`.`dbo`.`parquet`: provider parquet',
    ]
    assert result.data.statements == ['OPTIMIZE `lh`.`dbo`.`delta`']
    assert 'Skipped tables:' in result.data.render()


def test_table_kind_reads_type_and_provider(spark):
    spark.sql.return_value.collect.return_value = [
        ('Type', 'VIEW', ''),
        ('Provider', 'delta', ''),
    ]
    assert m._table_kind(spark, TableRef('lh', 'dbo', 'view')) == ('VIEW', 'delta')
    spark.sql.assert_called_once_with('DESCRIBE TABLE EXTENDED `lh`.`dbo`.`view`')


def test_table_kind_allows_view_without_provider(spark):
    spark.sql.return_value.collect.return_value = [('Type', 'VIEW', '')]
    assert m._table_kind(spark, TableRef('lh', 'dbo', 'view')) == ('VIEW', '')


def test_count_all_table_rows(spark, workspace):
    spark.table.return_value.count.return_value = 7
    result = m.count_all_table_rows(spark=spark, exclude_lakehouses=['skip'])
    assert result.success
    assert [c.row_count for c in result.data] == [7, 7]


def test_count_all_table_rows_records_per_table_errors(spark, workspace):
    spark.table.return_value.count.side_effect = RuntimeError('count failed')
    result = m.count_all_table_rows(spark=spark, exclude_lakehouses=['skip'])
    assert result.success
    assert len(result.data) == 2
    assert all(item.row_count == -1 and item.error == 'count failed' for item in result.data)


def test_table_health_parses_describe_detail(spark):
    detail = {
        'numFiles': 40,
        'sizeInBytes': 40 * 1024 * 1024,
        'clusteringColumns': [],
        'partitionColumns': ['p'],
        'location': 'abfss://x',
        'minReaderVersion': 3,
        'minWriterVersion': 7,
        'tableFeatures': ['deletionVectors'],
        'properties': {'k': 'v'},
        'lastModified': None,
    }
    spark.sql.return_value.collect.return_value = [MagicMock(asDict=lambda: detail)]
    spark.sql.return_value.select.return_value.collect.return_value = [({'numDeletionVectorsAdded': '2'},)]
    result = m.table_health(spark, 's.t')
    assert result.success
    health = result.data
    assert health.num_files == 40 and health.deletion_vectors_estimate == 2
    assert health.as_dict()['deletion_vectors_estimate'] == 2
    assert not health.is_clustered
    assert health.as_dict()['partition_columns'] == ['p']
    assert any('About 2 deletion vectors recorded in history' in note for note in health.recommendations)
    assert len(health.recommendations) == 3


def test_vacuum_force_holds_lock_during_statement_and_releases_after(spark):
    spark.conf.get.return_value = 'true'
    seen: list[bool] = []

    def _sql(statement):
        if statement.startswith('VACUUM'):
            seen.append(m._RETENTION_CHECK_LOCK.locked())
        return MagicMock()

    spark.sql.side_effect = _sql
    assert m.vacuum_table(spark, 's.t', retention_hours=1, force=True).success
    assert seen == [True]
    assert not m._RETENTION_CHECK_LOCK.locked()


def test_vacuum_force_releases_lock_and_restores_when_statement_raises(spark):
    spark.conf.get.return_value = 'true'

    def _sql(statement):
        if statement.startswith('VACUUM'):
            assert m._RETENTION_CHECK_LOCK.locked()
            raise RuntimeError('boom')
        return MagicMock()

    spark.sql.side_effect = _sql
    assert not m.vacuum_table(spark, 's.t', retention_hours=1, force=True).success
    assert not m._RETENTION_CHECK_LOCK.locked()
    assert spark.conf.set.call_args_list[-1].args == (m._RETENTION_CHECK_KEY, 'true')


# ── strict mode ──────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    'call',
    [
        lambda spark: m.optimize_all_tables(spark=spark, dry_run=False, exclude_lakehouses=['skip'], strict=True),
        lambda spark: m.vacuum_all_tables(spark=spark, dry_run=False, exclude_lakehouses=['skip'], strict=True),
        lambda spark: m.drop_tables_by_pattern(
            spark=spark, dry_run=False, confirm=True, include_lakehouses=['lh'], strict=True
        ),
    ],
    ids=['optimize', 'vacuum', 'drop'],
)
def test_strict_fails_on_table_errors_and_keeps_bulk_result(spark, workspace, call):
    spark.sql.side_effect = RuntimeError('boom')
    result = call(spark)
    assert not result.success
    assert 'table error' in result.error_message
    assert isinstance(result.data, m.MaintenanceResult)
    assert result.data.has_errors


def test_strict_succeeds_without_errors_and_default_stays_lenient(spark, workspace):
    assert m.optimize_all_tables(spark=spark, dry_run=False, exclude_lakehouses=['skip'], strict=True).success
    spark.sql.side_effect = RuntimeError('boom')
    lenient = m.optimize_all_tables(spark=spark, dry_run=False, exclude_lakehouses=['skip'])
    assert lenient.success and lenient.data.has_errors


def test_target_identifier_accepts_table_name_and_four_parts(spark):
    from fabric_utils.lakehouse.catalog import TableName

    name = TableName.parse('lh.dbo.orders')
    assert m.target_identifier(name) == '`lh`.`dbo`.`orders`'
    assert m.target_identifier('ws.lh.dbo.orders') == '`ws`.`lh`.`dbo`.`orders`'
    with pytest.raises(ValueError):
        m.target_identifier('a.b.c.d.e')
    assert m.optimize_table(spark, name).success
    assert _statements(spark)[0] == 'OPTIMIZE `lh`.`dbo`.`orders`'


def test_column_arguments_reject_a_bare_string(spark):
    """Regression: 'id' was read character by character and rendered as (`i`, `d`)."""
    optimized = m.optimize_table(spark, 'sales.orders', zorder_by='id')
    clustered = m.set_liquid_clustering(spark, 'sales.orders', 'id')
    for result in (optimized, clustered):
        assert not result.success
        assert 'list of column names' in (result.error_message or '')
    assert _statements(spark) == []


def test_target_identifier_reads_a_slash_inside_a_quoted_part_as_a_name():
    """Regression: any slash made the target a storage path, so a quoted name with one was refused."""
    assert m.target_identifier('`a/b`.c') == '`a/b`.`c`'
    assert m.target_identifier('Tables/dbo/sales') == 'delta.`Tables/dbo/sales`'

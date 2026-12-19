"""Spark-free tests for fabric_utils.utils.delta (SQL generation against a mocked session)."""

from __future__ import annotations

import logging
from dataclasses import replace
from unittest.mock import MagicMock

from fabric_utils.lakehouse import quote_identifier, sql_string_literal
from fabric_utils.metadata_conventions import DEFAULT_CONFIG
from fabric_utils.utils.delta import create_psa_current_mlv, refresh_mlv

# ── create_psa_current_mlv ────────────────────────────────────────────────


def test_psa_current_mlv_partitioned_by_precedes_comment_and_escapes_quotes():
    business_key = "bk`'\\id"
    result = create_psa_current_mlv(
        'silver.cust_current',
        'bronze.cust_psa',
        business_key,
        partition_column_name='region',
        spark=MagicMock(),
    )
    assert result.success
    stmt = result.data
    assert stmt.index('PARTITIONED BY (`region`)') < stmt.index('COMMENT')
    comment_text = f'Current PSA snapshot per {business_key} from bronze.cust_psa'
    assert quote_identifier(business_key) in stmt
    assert f'COMMENT {sql_string_literal(comment_text)}' in stmt
    assert 'CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS `silver`.`cust_current`' in stmt
    assert 'FROM `bronze`.`cust_psa`' in stmt


def test_psa_current_mlv_filters_default_delete_marker():
    """Regression: ``delete_marker`` was referenced but never defined (NameError)."""
    result = create_psa_current_mlv('silver.cust_current', 'bronze.cust_psa', 'bk', spark=MagicMock())
    assert result.success
    assert f"NOT (s.t.`{DEFAULT_CONFIG.psa_change_type}` <=> '{DEFAULT_CONFIG.change_type_delete}')" in result.data


def test_psa_current_mlv_uses_configured_delete_marker():
    delete_marker = "X'\\Y"
    cfg = replace(DEFAULT_CONFIG, change_type_delete=delete_marker)
    result = create_psa_current_mlv(
        'silver.cust_current', 'bronze.cust_psa', 'bk', 'chg', spark=MagicMock(), config=cfg
    )
    assert result.success
    assert f'NOT (s.t.`chg` <=> {sql_string_literal(delete_marker)})' in result.data


def test_psa_current_mlv_orders_ties_by_audit_id():
    result = create_psa_current_mlv('silver.cust_current', 'bronze.cust_psa', 'bk', spark=MagicMock())
    assert result.success
    assert 'ORDER BY `__effective_start_ts` DESC, `__audit_id` DESC' in result.data


def test_psa_current_mlv_tiebreak_disabled():
    result = create_psa_current_mlv('silver.cust_current', 'bronze.cust_psa', 'bk', tiebreak=False, spark=MagicMock())
    assert result.success
    assert 'ORDER BY `__effective_start_ts` DESC\n' in result.data
    assert '`__audit_id`' not in result.data


def test_psa_current_mlv_tiebreak_uses_configured_audit_id():
    cfg = replace(DEFAULT_CONFIG, psa_audit_id='load_run')
    result = create_psa_current_mlv('silver.cust_current', 'bronze.cust_psa', 'bk', spark=MagicMock(), config=cfg)
    assert result.success
    assert 'ORDER BY `__effective_start_ts` DESC, `load_run` DESC' in result.data


def test_psa_current_mlv_explicit_tiebreak_column():
    result = create_psa_current_mlv(
        'silver.cust_current', 'bronze.cust_psa', 'bk', tiebreak_column_name='seq', spark=MagicMock()
    )
    assert result.success
    assert 'ORDER BY `__effective_start_ts` DESC, `seq` DESC' in result.data


def test_psa_current_mlv_empty_tiebreak_column_returns_failed_result():
    spark = MagicMock()
    result = create_psa_current_mlv('silver.current', 'bronze.psa', 'bk', tiebreak_column_name='', spark=spark)
    assert not result.success
    spark.sql.assert_not_called()


def test_psa_current_mlv_recreate_uses_create_or_replace():
    spark = MagicMock()
    result = create_psa_current_mlv('silver.current', 'bronze.psa', 'bk', recreate=True, spark=spark)
    assert result.success
    assert result.metadata == {'recreated': True}
    spark.sql.assert_called_once()
    statement = spark.sql.call_args.args[0]
    assert statement.startswith('CREATE OR REPLACE MATERIALIZED LAKE VIEW `silver`.`current`')
    assert 'IF NOT EXISTS' not in statement
    assert 'DROP' not in statement

    spark = MagicMock()
    result = create_psa_current_mlv('silver.current', 'bronze.psa', 'bk', spark=spark)
    spark.sql.assert_called_once()
    assert spark.sql.call_args.args[0].startswith('CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS `silver`.`current`')


def test_psa_current_mlv_invalid_identifier_returns_failed_result():
    spark = MagicMock()
    result = create_psa_current_mlv('silver.`broken', 'bronze.psa', 'bk', spark=spark)
    assert not result.success
    assert 'Unbalanced backtick' in result.error_message
    spark.sql.assert_not_called()


def test_psa_current_mlv_empty_partition_column_returns_failed_result():
    spark = MagicMock()
    result = create_psa_current_mlv('silver.current', 'bronze.psa', 'bk', partition_column_name='', spark=spark)
    assert not result.success
    assert 'identifier parts' in result.error_message
    spark.sql.assert_not_called()


def test_refresh_delta_table_stats_invalid_identifier_returns_failed_result():
    from fabric_utils.utils.delta import refresh_delta_table_stats

    spark = MagicMock()
    result = refresh_delta_table_stats('dbo.`broken', spark=spark)
    assert not result.success
    assert 'Unbalanced backtick' in result.error_message
    spark.sql.assert_not_called()


def test_refresh_mlv_invalid_identifier_returns_failed_result():
    from fabric_utils.utils.delta import refresh_mlv

    spark = MagicMock()
    result = refresh_mlv('dbo.`broken', spark=spark)
    assert not result.success
    assert 'Unbalanced backtick' in result.error_message
    spark.sql.assert_not_called()


def test_refresh_mlv_defaults_to_optimal_refresh():
    spark = MagicMock()
    result = refresh_mlv('silver.current', spark=spark)
    assert result.success
    spark.sql.assert_called_once_with('REFRESH MATERIALIZED LAKE VIEW `silver`.`current`')


def test_table_exists_logs_catalog_errors_at_debug(caplog):
    from fabric_utils.utils.delta import _table_exists

    spark = MagicMock()
    spark.catalog.tableExists.side_effect = RuntimeError('catalog unavailable')
    with caplog.at_level(logging.DEBUG):
        assert not _table_exists(spark, '`dbo`.`table`')
    assert 'Could not check whether table `dbo`.`table` exists' in caplog.text


# ── table_exists_and_has_rows (mocked session) ────────────────────────────


def _probe_session(*, schema_exists=True, table_exists=True, rows=None):
    spark = MagicMock()
    spark.catalog.databaseExists.return_value = schema_exists
    spark.catalog.tableExists.return_value = table_exists
    spark.table.return_value.limit.return_value.take.return_value = rows if rows is not None else []
    return spark


def test_table_probe_schema_missing_reports_all_false():
    from fabric_utils.utils.delta import table_exists_and_has_rows

    spark = _probe_session(schema_exists=False)
    check = table_exists_and_has_rows('dbo', 'orders', spark=spark)
    assert (check.schema_exists, check.table_exists, check.table_has_rows) == (False, False, False)
    spark.catalog.tableExists.assert_not_called()


def test_table_probe_table_missing_keeps_schema_flag():
    from fabric_utils.utils.delta import table_exists_and_has_rows

    check = table_exists_and_has_rows('dbo', 'orders', spark=_probe_session(table_exists=False))
    assert (check.schema_exists, check.table_exists, check.table_has_rows) == (True, False, False)


def test_table_probe_check_rows_false_skips_table_read():
    from fabric_utils.utils.delta import table_exists_and_has_rows

    spark = _probe_session(rows=[('row',)])
    check = table_exists_and_has_rows('dbo', 'orders', check_rows=False, spark=spark)
    assert (check.table_exists, check.table_has_rows) == (True, False)
    spark.table.assert_not_called()


def test_table_probe_reads_one_row():
    from fabric_utils.utils.delta import table_exists_and_has_rows

    spark = _probe_session(rows=[('row',)])
    check = table_exists_and_has_rows('dbo', 'orders', spark=spark)
    assert check.table_has_rows is True
    spark.table.assert_called_once_with('`dbo`.`orders`')
    spark.table.return_value.limit.assert_called_once_with(1)


def test_table_row_probe_logs_at_debug(caplog):
    from fabric_utils.utils.delta import table_exists_and_has_rows

    spark = _probe_session()
    spark.table.side_effect = RuntimeError('files missing')
    with caplog.at_level(logging.DEBUG):
        check = table_exists_and_has_rows('dbo', 'orders', spark=spark)
    assert check.table_has_rows is False
    assert 'Could not probe rows of `dbo`.`orders`' in caplog.text


def test_schema_probe_logs_at_debug(caplog):
    from fabric_utils.utils.delta import table_exists_and_has_rows

    spark = _probe_session()
    spark.catalog.databaseExists.side_effect = RuntimeError('catalog unavailable')
    with caplog.at_level(logging.DEBUG):
        check = table_exists_and_has_rows('dbo', 'orders', spark=spark)
    assert check.schema_exists is False
    assert 'Could not check whether schema dbo exists' in caplog.text


# ── refresh_delta_table_stats / refresh_mlv (mocked session) ─────────────


def test_refresh_delta_table_stats_first_statement_succeeds():
    from fabric_utils.utils.delta import refresh_delta_table_stats

    spark = MagicMock()
    result = refresh_delta_table_stats('dbo.orders', spark=spark)
    assert result.success
    assert result.data == 'ANALYZE TABLE `dbo`.`orders` COMPUTE DELTA STATISTICS'
    assert result.metadata == {'attempted': [result.data], 'errors': []}


def test_refresh_delta_table_stats_falls_back_with_stable_metadata():
    from fabric_utils.utils.delta import refresh_delta_table_stats

    spark = MagicMock()
    spark.sql.side_effect = [RuntimeError('no delta stats'), MagicMock()]
    result = refresh_delta_table_stats('dbo.orders', spark=spark)
    assert result.success
    assert result.data == 'ANALYZE TABLE `dbo`.`orders` COMPUTE STATISTICS'
    assert len(result.metadata['attempted']) == 2
    assert result.metadata['errors'] == ['ANALYZE TABLE `dbo`.`orders` COMPUTE DELTA STATISTICS: no delta stats']


def test_refresh_delta_table_stats_all_fail_reports_both_errors():
    from fabric_utils.utils.delta import refresh_delta_table_stats

    spark = MagicMock()
    spark.sql.side_effect = [RuntimeError('first'), RuntimeError('second')]
    result = refresh_delta_table_stats('dbo.orders', spark=spark)
    assert not result.success
    assert len(result.metadata['attempted']) == 2
    assert [error.rsplit(': ', 1)[1] for error in result.metadata['errors']] == ['first', 'second']


def test_refresh_mlv_full_refresh_appends_full():
    spark = MagicMock()
    result = refresh_mlv('silver.current', full_refresh=True, spark=spark)
    assert result.success
    spark.sql.assert_called_once_with('REFRESH MATERIALIZED LAKE VIEW `silver`.`current` FULL')


# ── TableName support ─────────────────────────────────────────────────────


def test_helpers_accept_table_name():
    from fabric_utils.lakehouse.catalog import TableName

    spark = MagicMock()
    assert refresh_mlv(TableName.parse('lh.silver.current'), spark=spark).success
    spark.sql.assert_called_once_with('REFRESH MATERIALIZED LAKE VIEW `lh`.`silver`.`current`')

    spark = MagicMock()
    res = create_psa_current_mlv(TableName.parse('lh.silver.cur'), TableName.parse('lh.bronze.psa'), 'id', spark=spark)
    assert res.success
    statement = spark.sql.call_args.args[0]
    assert '`lh`.`silver`.`cur`' in statement
    assert 'FROM `lh`.`bronze`.`psa`' in statement

    from fabric_utils.utils.delta import refresh_delta_table_stats

    spark = MagicMock()
    assert refresh_delta_table_stats(TableName.parse('lh.dbo.t'), spark=spark).success
    assert spark.sql.call_args.args[0] == 'ANALYZE TABLE `lh`.`dbo`.`t` COMPUTE DELTA STATISTICS'


def test_table_probe_with_lakehouse_keyword_and_table_name():
    from fabric_utils.lakehouse.catalog import TableName
    from fabric_utils.utils.delta import table_exists_and_has_rows

    spark = _probe_session(rows=[('row',)])
    check = table_exists_and_has_rows('dbo', 'orders', lakehouse='lh', spark=spark)
    assert check.table_has_rows is True
    assert check.qualified_name == '`lh`.`dbo`.`orders`'
    assert check.filesystem_path_exists is False
    spark.catalog.databaseExists.assert_called_once_with('`lh`.`dbo`')
    spark.catalog.tableExists.assert_called_once_with('`lh`.`dbo`.`orders`')

    spark = _probe_session()
    table_exists_and_has_rows(TableName.parse('lh.dbo.orders'), spark=spark)
    spark.table.assert_called_once_with('`lh`.`dbo`.`orders`')


def test_table_probe_rejects_incomplete_or_foreign_names():
    import pytest

    from fabric_utils.lakehouse.catalog import TableName
    from fabric_utils.utils.delta import table_exists_and_has_rows

    spark = _probe_session()
    for args in (
        (TableName.parse('orders'),),
        (TableName.parse('ws.lh.dbo.orders'),),
        (TableName.parse('lh.dbo.orders'), 'x'),
        ('dbo',),
    ):
        with pytest.raises(ValueError):
            table_exists_and_has_rows(*args, spark=spark)


# ── no active session ─────────────────────────────────────────────────────


def test_result_helpers_fail_instead_of_raising_without_a_session(monkeypatch):
    """Regression: a missing session raised RuntimeError from functions that return ``Result``."""
    from fabric_utils.utils import delta as delta_mod

    def no_session(spark=None):
        raise RuntimeError('No active SparkSession detected.')

    monkeypatch.setattr(delta_mod, 'require_spark_session', no_session)

    results = [
        delta_mod.refresh_delta_table_stats('silver.cust'),
        create_psa_current_mlv('silver.cust_current', 'bronze.cust_psa', 'bk'),
        refresh_mlv('silver.cust_current'),
    ]
    for result in results:
        assert not result.success
        assert 'No active SparkSession' in (result.error_message or '')
        assert isinstance(result.exception, RuntimeError)

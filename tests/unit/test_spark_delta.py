"""Spark-dependent tests for fabric_utils.utils.delta."""

from __future__ import annotations

import re
import uuid

import pytest

pytestmark = [pytest.mark.spark, pytest.mark.filterwarnings('ignore::DeprecationWarning')]


# ── Helpers ───────────────────────────────────────────────────────────────

_ERROR_CLASS = re.compile(r'\[([A-Z][A-Z0-9_]*(?:\.[A-Z0-9_]+)*)\]')


def _error_class(message: str) -> str | None:
    """Return the first ``[ERROR_CLASS]`` in a Spark error message."""
    match = _ERROR_CLASS.search(message)
    return match.group(1) if match else None


@pytest.fixture()
def delta_schema(spark_session):
    """Create and return a temporary database/schema for each test."""
    schema = f'test_delta_{uuid.uuid4().hex[:12]}'  # never an existing schema: the teardown drops it with CASCADE
    spark_session.sql(f'CREATE DATABASE {schema}')
    yield schema
    spark_session.sql(f'DROP DATABASE IF EXISTS {schema} CASCADE')


# ── table_exists_and_has_rows ─────────────────────────────────────────────


def test_table_exists_and_has_rows_nonexistent(spark_session):
    """Returns False for schema/table that don't exist."""
    from fabric_utils.utils.delta import table_exists_and_has_rows

    result = table_exists_and_has_rows('no_such_schema', 'no_table', spark=spark_session)
    assert result.schema_exists is False
    assert result.table_exists is False
    assert result.table_has_rows is False


def test_table_exists_and_has_rows_existing(spark_session, delta_schema):
    """Returns True flags for a populated Delta table."""
    from fabric_utils.utils.delta import table_exists_and_has_rows

    spark_session.sql(f"CREATE TABLE {delta_schema}.probe_t USING DELTA AS SELECT 1 AS id, 'x' AS name")

    result = table_exists_and_has_rows(delta_schema, 'probe_t', spark=spark_session)
    assert result.schema_exists is True
    assert result.table_exists is True
    assert result.table_has_rows is True


def test_table_exists_and_has_rows_after_delete(spark_session, delta_schema):
    """Deleted Delta files do not count as current table rows."""
    from fabric_utils.utils.delta import table_exists_and_has_rows

    spark_session.sql(f'CREATE TABLE {delta_schema}.emptied_probe USING DELTA AS SELECT 1 AS id')
    spark_session.sql(f'DELETE FROM {delta_schema}.emptied_probe')

    result = table_exists_and_has_rows(delta_schema, 'emptied_probe', spark=spark_session)
    assert result.table_exists is True
    assert result.table_has_rows is False


# ── refresh_delta_table_stats ─────────────────────────────────────────────


def test_refresh_delta_table_stats_runs(spark_session, delta_schema):
    """Run both statistics forms directly and return the first supported one."""
    from fabric_utils.lakehouse.catalog import quote_identifier
    from fabric_utils.utils.delta import refresh_delta_table_stats

    spark_session.sql(f"CREATE TABLE {delta_schema}.stats_t USING DELTA AS SELECT 1 AS id, 'a' AS name")
    identifier = quote_identifier(delta_schema, 'stats_t')
    first_statement = f'ANALYZE TABLE {identifier} COMPUTE DELTA STATISTICS'
    second_statement = f'ANALYZE TABLE {identifier} COMPUTE STATISTICS'

    supported = []
    direct_errors = []
    for statement in (first_statement, second_statement):
        try:
            spark_session.sql(statement).collect()
        except Exception as exc:
            direct_errors.append(str(exc))
            continue
        supported.append(statement)

    result = refresh_delta_table_stats(f'{delta_schema}.stats_t', spark=spark_session)
    assert result.success is bool(supported)
    if supported:
        assert result.data == supported[0]
    else:
        # The error classes differ by engine (local Spark: PARSE_SYNTAX_ERROR then NOT_SUPPORTED_COMMAND_FOR_V2_TABLE;
        # Fabric: TABLE_OR_VIEW_NOT_FOUND for the second), so compare with what the statements raised directly.
        errors = result.metadata['errors']
        assert [_error_class(e) for e in errors] == [_error_class(e) for e in direct_errors], errors
        assert all(_error_class(e) for e in errors), errors


# ── create_psa_current_mlv ────────────────────────────────────────────────


def test_psa_current_mlv_keeps_null_change_type(spark_session, delta_schema):
    """Regression: ``<> 'D'`` dropped current rows whose change type is NULL."""
    from unittest.mock import MagicMock

    from fabric_utils.utils.delta import create_psa_current_mlv

    spark_session.sql(
        f"""
        CREATE TABLE {delta_schema}.cust_psa USING DELTA AS
        SELECT * FROM VALUES
            ('a', 'I', TIMESTAMP'2025-01-01 00:00:00', 1),
            ('b', 'I', TIMESTAMP'2025-01-01 00:00:00', 1),
            ('b', 'D', TIMESTAMP'2025-01-02 00:00:00', 2),
            ('c', CAST(NULL AS STRING), TIMESTAMP'2025-01-01 00:00:00', 1),
            ('d', 'D', TIMESTAMP'2025-01-03 00:00:00', 1),
            ('d', 'U', TIMESTAMP'2025-01-03 00:00:00', 2)
        AS t(bk, __change_type, __effective_start_ts, __audit_id)
        """
    )
    result = create_psa_current_mlv('silver.cust_current', f'{delta_schema}.cust_psa', 'bk', spark=MagicMock())
    assert result.success
    statement = result.data
    # MLV DDL cannot run on local Spark; run the SELECT that follows ``AS``.
    query = statement[statement.index('\nAS\n') + len('\nAS\n') :]
    rows = {row['bk']: row['__change_type'] for row in spark_session.sql(query).collect()}
    # 'b' is deleted, 'c' has a NULL change type and stays, 'd' ties on start and the higher audit id wins.
    assert rows == {'a': 'I', 'c': None, 'd': 'U'}


@pytest.mark.parametrize('value', ["it's", r'a\b', "'\\'"])
def test_sql_string_literal_round_trips(value, spark_session):
    from fabric_utils.lakehouse import sql_string_literal

    actual = spark_session.sql(f'SELECT {sql_string_literal(value)} AS value').first()['value']
    assert actual == value


def test_table_exists_uses_single_string_form(spark_session, delta_schema):
    from fabric_utils.utils.delta import _table_exists

    spark_session.sql(f'CREATE TABLE {delta_schema}.t_exists (id INT) USING DELTA')
    assert _table_exists(spark_session, f'`{delta_schema}`.`t_exists`') is True
    assert _table_exists(spark_session, f'`{delta_schema}`.`missing`') is False

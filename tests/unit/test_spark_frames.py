"""Spark-dependent tests for fabric_utils.utils.frames.

These tests require a real SparkSession and are skipped on the host
unless PySpark + Delta are installed.  They run inside the Spark container.
"""

from __future__ import annotations

import pytest

pytestmark = pytest.mark.spark


# ── safe_count ────────────────────────────────────────────────────────────


def test_safe_count_empty(spark_session):
    """safe_count returns 0 for an empty DataFrame."""
    from fabric_utils.utils.frames import safe_count

    df = spark_session.createDataFrame([], 'id: int')
    assert safe_count(df) == 0


def test_safe_count_with_rows(spark_session):
    """safe_count returns the correct row count."""
    from fabric_utils.utils.frames import safe_count

    df = spark_session.createDataFrame([(1,), (2,), (3,)], ['id'])
    assert safe_count(df) == 3


# ── create_safe_column_names on real DataFrame ────────────────────────────


def test_create_safe_column_names_spark(spark_session):
    """Sanitize column names on a real Spark DataFrame."""
    from fabric_utils.utils.frames import create_safe_column_names

    df = spark_session.createDataFrame([(1, 2)], ['col name', 'col-val'])
    result = create_safe_column_names(df)
    assert result.columns == ['col_name', 'col_val']
    assert result.collect()[0][0] == 1


# ── schema_check ──────────────────────────────────────────────────────────


def test_schema_check_runs_without_error(spark_session, capsys):
    """schema_check prints diagnostics without raising."""
    from pyspark.sql import types as T

    from fabric_utils.utils.frames import schema_check

    schema = T.StructType(
        [
            T.StructField('id', T.IntegerType()),
            T.StructField('name', T.StringType()),
            T.StructField('score', T.DoubleType()),
        ]
    )
    df = spark_session.createDataFrame([(1, 'a', 1.5)], schema=schema)
    schema_check(df, df_name='test_frame', check_frame_contents=True)
    captured = capsys.readouterr()
    assert 'number of columns' in captured.out


def test_schema_check_full_row_count(spark_session, capsys):
    """schema_check with full_row_count reports the count."""
    from fabric_utils.utils.frames import schema_check

    df = spark_session.createDataFrame([(1,), (2,)], ['id'])
    schema_check(df, full_row_count=True)
    captured = capsys.readouterr()
    assert '2' in captured.out


def test_schema_check_does_not_flag_bigint_columns(spark_session, capsys):
    from fabric_utils.utils.frames import schema_check

    schema_check(spark_session.createDataFrame([(1,)], 'id long'), check_frame_contents=False)
    assert 'long' not in capsys.readouterr().out.lower()


def test_schema_check_warns_for_string_timestamp_suffix(spark_session, capsys):
    from fabric_utils.utils.frames import schema_check

    frame = spark_session.createDataFrame([('not-a-timestamp',)], '__effective_start_ts string')
    schema_check(frame, check_frame_contents=False)
    output = capsys.readouterr().out
    assert 'timestamp_naming' in output
    assert '__effective_start_ts' in output


# ── proper_order_columns ──────────────────────────────────────────────────


def test_proper_order_columns(spark_session):
    """Columns are reordered: PK, metadata, then attributes."""
    from fabric_utils.utils.frames import proper_order_columns

    df = spark_session.createDataFrame(
        [('v1', 's1', 'k1')],
        ['attribute', '__effective_start_ts', 'my_BK'],
    )
    result = proper_order_columns(
        df,
        primary_keys=['my_BK'],
        metadata_column_order=['__effective_start_ts'],
    )
    assert result.columns == ['my_BK', '__effective_start_ts', 'attribute']


def test_proper_order_columns_deduplicates_overlapping_key_lists(spark_session):
    from fabric_utils.utils.frames import proper_order_columns

    df = spark_session.createDataFrame([(1, 2, 3)], ['a', 'b', 'c'])
    result = proper_order_columns(
        df,
        primary_keys=['a', 'a'],
        primary_key_components=['a', 'b', 'b'],
        metadata_column_order=['b', 'b'],
    )
    assert result.columns == ['a', 'b', 'c']


def test_proper_order_columns_unknown_key_raises(spark_session):
    from fabric_utils.utils.frames import proper_order_columns

    df = spark_session.createDataFrame([(1, 2)], ['id', 'value'])
    with pytest.raises(ValueError, match=r"Columns not in DataFrame: \['idd'\]"):
        proper_order_columns(df, primary_keys=['idd'])


def test_proper_order_columns_non_strict_skips_unknown(spark_session):
    from fabric_utils.utils.frames import proper_order_columns

    df = spark_session.createDataFrame([(1, 2)], ['value', 'id'])
    result = proper_order_columns(df, primary_keys=['idd', 'id'], metadata_column_order=['nope'], strict=False)
    assert result.columns == ['id', 'value']


def test_proper_order_columns_resolves_case_insensitively(spark_session):
    from fabric_utils.utils.frames import proper_order_columns

    df = spark_session.createDataFrame([(1, 2)], ['value', 'id'])
    assert proper_order_columns(df, primary_keys=['ID']).columns == ['id', 'value']


def test_proper_order_columns_duplicate_names_raise(spark_session):
    from fabric_utils.utils.frames import proper_order_columns

    left = spark_session.createDataFrame([(1, 'a')], ['k', 'v'])
    right = spark_session.createDataFrame([(1, 'b')], ['k', 'v'])
    joined = left.join(right, 'k')
    assert joined.columns == ['k', 'v', 'v']
    with pytest.raises(ValueError, match='duplicate column names'):
        proper_order_columns(joined, primary_keys=['k'])


def test_proper_order_columns_escapes_backticks(spark_session):
    from fabric_utils.utils.frames import proper_order_columns

    df = spark_session.createDataFrame([(1, 2)], ['value', 'a`b'])
    result = proper_order_columns(df, primary_keys=['a`b'])
    assert result.columns == ['a`b', 'value']
    assert result.collect()[0]['a`b'] == 2


def test_proper_order_columns_defaults_metadata_order_from_config(spark_session):
    from fabric_utils.utils.frames import proper_order_columns

    df = spark_session.createDataFrame(
        [('x', 1, 's', 'k')],
        ['attribute', '__audit_id', '__effective_start_ts', 'bk'],
    )
    result = proper_order_columns(df, primary_keys=['bk'])
    assert result.columns == ['bk', '__effective_start_ts', '__audit_id', 'attribute']


def test_canonical_text_expr_is_bare_and_column_expr_is_length_prefixed(spark_session):
    """canonical_text_expr keeps NULL as NULL; canonical_column_expr wraps it as '<len>:<text>' / '-1:<null>'."""
    from fabric_utils.metadata_conventions import DEFAULT_CONFIG
    from fabric_utils.patterns import hashing

    df = spark_session.createDataFrame([('abcd',), (None,)], 'val: string')
    dt = df.schema['val'].dataType
    rows = df.select(
        hashing.canonical_text_expr('val', dt).alias('t'), hashing.canonical_column_expr('val', dt).alias('c')
    ).collect()
    assert [(r['t'], r['c']) for r in rows] == [('abcd', '4:abcd'), (None, f'-1:{DEFAULT_CONFIG.null_replacement}')]


def test_row_hash_pins_length_prefixed_input(spark_session):
    """The checksum is sha2 of the length-prefixed parts joined by the separator, computed independently."""
    import hashlib

    from fabric_utils.metadata_conventions import DEFAULT_CONFIG as C
    from fabric_utils.patterns import hashing

    df = spark_session.createDataFrame([('x', None)], 'a: string, b: string')
    got = df.select(hashing.row_hash_expr(df.schema).alias('h')).collect()[0]['h']
    text = C.hash_separator.join(['1:x', f'-1:{C.null_replacement}'])
    assert got == hashlib.sha256(text.encode()).hexdigest()


def test_row_hash_uses_active_config_when_config_is_omitted(spark_session):
    from fabric_utils.metadata_conventions import DEFAULT_CONFIG, set_active_config
    from fabric_utils.patterns.hashing import with_row_hash

    previous = set_active_config(DEFAULT_CONFIG.replace(row_checksum='__my_hash'))
    try:
        df = spark_session.createDataFrame([(1,)], 'id: int')
        assert '__my_hash' in with_row_hash(df).columns
    finally:
        set_active_config(previous)

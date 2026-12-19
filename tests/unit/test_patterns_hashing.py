"""Tests for canonical row and key hashing."""

from __future__ import annotations

import pytest


def test_hashable_columns_sort_and_drop_system_and_explicit_exclusions():
    from fabric_utils.metadata_conventions import DEFAULT_CONFIG
    from fabric_utils.patterns.hashing import hashable_columns

    columns = ['z', DEFAULT_CONFIG.row_checksum, 'b', 'excluded', 'a']
    assert hashable_columns(columns, exclude=['excluded']) == ['a', 'b', 'z']


def test_hashable_columns_order_ignores_letter_case():
    """names are ordered by (casefold, name), not by code point (which put 'Name' before 'city')."""
    from fabric_utils.patterns.hashing import hashable_columns

    assert hashable_columns(['Name', 'city', 'Amount']) == ['Amount', 'city', 'Name']
    assert hashable_columns(['name', 'city', 'amount']) == ['amount', 'city', 'name']
    # Names that differ in case only keep a deterministic order.
    assert hashable_columns(['a', 'A']) == ['A', 'a']


def test_hashable_columns_excludes_system_columns_in_any_case():
    """a system column spelled in upper case was hashed because exclusion compared exact names."""
    from fabric_utils.metadata_conventions import DEFAULT_CONFIG
    from fabric_utils.patterns.hashing import hashable_columns

    columns = ['id', DEFAULT_CONFIG.row_checksum.upper(), DEFAULT_CONFIG.row_inserted_ts.title(), 'Skip_Me']
    assert hashable_columns(columns, exclude=['skip_me']) == ['id']


def test_digest_expr_selects_configured_function():
    from unittest.mock import MagicMock, patch

    from pyspark.sql import functions as F

    from fabric_utils.metadata_conventions import DEFAULT_CONFIG
    from fabric_utils.patterns.hashing import digest_expr

    text = MagicMock()
    xxhash_result = MagicMock()
    string_result = MagicMock()
    xxhash_result.cast.return_value = string_result
    with patch.object(F, 'xxhash64', return_value=xxhash_result) as xxhash64, patch.object(F, 'sha2') as sha2:
        result = digest_expr(text, DEFAULT_CONFIG.replace(hash_algorithm='xxhash64'))
        assert result is string_result
        xxhash64.assert_called_once_with(text)
        xxhash_result.cast.assert_called_once_with('string')
        sha2.assert_not_called()

    with patch.object(F, 'xxhash64') as xxhash64, patch.object(F, 'sha2', return_value=text) as sha2:
        result = digest_expr(text, DEFAULT_CONFIG.replace(hash_algorithm='sha2', hash_bits=384))
        assert result is text
        sha2.assert_called_once_with(text, 384)
        xxhash64.assert_not_called()


def test_row_hash_expr_rejects_missing_explicit_columns():
    from pyspark.sql.types import LongType, StructField, StructType

    from fabric_utils.patterns.hashing import row_hash_expr

    schema = StructType([StructField('present', LongType())])
    with pytest.raises(ValueError, match=r"Hash columns not in schema: \['typo'\].*present"):
        row_hash_expr(schema, columns=['typo'])


def test_row_hash_expr_empty_error_lists_excluded_columns():
    from pyspark.sql.types import StringType, StructField, StructType

    from fabric_utils.metadata_conventions import DEFAULT_CONFIG
    from fabric_utils.patterns.hashing import row_hash_expr

    schema = StructType([StructField(DEFAULT_CONFIG.row_checksum, StringType())])
    with pytest.raises(ValueError, match='__row_checksum'):
        row_hash_expr(schema)


@pytest.mark.spark
def test_row_hash_timestamps_are_independent_of_session_timezone(spark_session):
    from fabric_utils.patterns.hashing import row_hash_expr

    spark_session.conf.set('spark.sql.session.timeZone', 'UTC')
    frame = spark_session.sql(
        "SELECT TIMESTAMP '2024-03-10 02:30:00' AS ts, TIMESTAMP_NTZ '2024-03-10 02:30:00' AS ts_ntz"
    )
    try:
        utc_hash = frame.select(row_hash_expr(frame.schema).alias('hash')).first()['hash']
        spark_session.conf.set('spark.sql.session.timeZone', 'America/New_York')
        new_york_hash = frame.select(row_hash_expr(frame.schema).alias('hash')).first()['hash']
        assert new_york_hash == utc_hash
    finally:
        spark_session.conf.set('spark.sql.session.timeZone', 'UTC')


@pytest.mark.spark
def test_maps_with_different_entry_order_hash_equally_at_every_depth(spark_session):
    from pyspark.sql import functions as F

    from fabric_utils.patterns.hashing import row_hash_expr

    first = F.map_from_arrays(F.array(F.lit('b'), F.lit('a')), F.array(F.lit(2), F.lit(1)))
    second = F.map_from_arrays(F.array(F.lit('a'), F.lit('b')), F.array(F.lit(1), F.lit(2)))
    frame = spark_session.range(2).select(F.when(F.col('id') == 0, first).otherwise(second).alias('items'))
    top_level = [row['hash'] for row in frame.select(row_hash_expr(frame.schema).alias('hash')).collect()]
    assert top_level[0] == top_level[1]

    nested = frame.select(F.struct(F.col('items').alias('items')).alias('record'))
    nested_hashes = [row['hash'] for row in nested.select(row_hash_expr(nested.schema).alias('hash')).collect()]
    assert nested_hashes[0] == nested_hashes[1]


@pytest.mark.spark
def test_negative_zero_inside_array_hashes_like_zero(spark_session):
    from pyspark.sql import functions as F

    from fabric_utils.patterns.hashing import row_hash_expr

    negative = F.array(F.lit(-0.0).cast('double'))
    positive = F.array(F.lit(0.0).cast('double'))
    frame = spark_session.range(2).select(F.when(F.col('id') == 0, negative).otherwise(positive).alias('values'))
    hashes = [row['hash'] for row in frame.select(row_hash_expr(frame.schema).alias('hash')).collect()]
    assert hashes[0] == hashes[1]


@pytest.mark.spark
def test_nested_map_values_hash_without_analysis_error(spark_session):
    from pyspark.sql import functions as F

    from fabric_utils.patterns.hashing import row_hash_expr

    inner = F.map_from_arrays(F.array(F.lit('inner')), F.array(F.lit(1)))
    outer = F.map_from_arrays(F.array(F.lit('outer')), F.array(inner))
    frame = spark_session.range(1).select(outer.alias('nested'))
    assert frame.select(row_hash_expr(frame.schema).alias('hash')).first()['hash']


@pytest.mark.spark
def test_map_keys_with_normalizable_fields_are_rejected(spark_session):
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    from fabric_utils.patterns.hashing import _normalise

    key_type = T.StructType([T.StructField('f', T.DoubleType())])
    map_type = T.MapType(key_type, T.IntegerType())
    with pytest.raises(ValueError, match='key collisions'):
        _normalise(F.lit(None), map_type)


@pytest.mark.spark
def test_nested_timestamp_microseconds_affect_hash(spark_session):
    from fabric_utils.patterns.hashing import row_hash_expr

    frame = spark_session.sql(
        "SELECT named_struct('ts', TIMESTAMP '2024-01-01 00:00:00.123456') AS value "
        "UNION ALL SELECT named_struct('ts', TIMESTAMP '2024-01-01 00:00:00.123457') AS value"
    )
    hashes = [row['hash'] for row in frame.select(row_hash_expr(frame.schema).alias('hash')).collect()]
    assert hashes[0] != hashes[1]


@pytest.mark.spark
def test_utc_timestamp_text_matches_date_format_at_boundaries(spark_session):
    from pyspark.sql import functions as F

    from fabric_utils.patterns.hashing import TIMESTAMP_FORMAT, _utc_timestamp_text

    spark_session.conf.set('spark.sql.session.timeZone', 'UTC')
    frame = spark_session.sql(
        "SELECT TIMESTAMP '0001-01-01 00:00:00' AS ts UNION ALL "
        "SELECT TIMESTAMP '1850-06-01 12:00:00.000001' UNION ALL "
        "SELECT TIMESTAMP '2024-02-29 23:59:59.999999' UNION ALL "
        "SELECT TIMESTAMP '9999-12-31 23:59:59.999999'"
    )
    try:
        rows = frame.select(
            _utc_timestamp_text(F.col('ts')).alias('actual'),
            F.date_format(F.col('ts'), TIMESTAMP_FORMAT).alias('expected'),
        ).collect()
        assert all(row['actual'] == row['expected'] for row in rows)
    finally:
        spark_session.conf.set('spark.sql.session.timeZone', 'UTC')


@pytest.mark.spark
def test_nan_hashes_like_null(spark_session):
    from fabric_utils.patterns.hashing import row_hash_expr

    frame = spark_session.createDataFrame([(float('nan'),), (None,)], 'value double')
    hashes = [row['hash'] for row in frame.select(row_hash_expr(frame.schema).alias('hash')).collect()]
    assert hashes[0] == hashes[1]


@pytest.mark.spark
def test_canonical_text_for_dates_binary_and_decimal(spark_session):
    from fabric_utils.patterns.hashing import canonical_text_expr

    frame = spark_session.sql(
        "SELECT DATE '2024-02-29' AS date_value, X'0afe' AS binary_value, CAST(1.5 AS DECIMAL(10,2)) AS decimal_value"
    )
    fields = {field.name: field.dataType for field in frame.schema.fields}
    row = frame.select(
        canonical_text_expr('date_value', fields['date_value']).alias('date_text'),
        canonical_text_expr('binary_value', fields['binary_value']).alias('binary_text'),
        canonical_text_expr('decimal_value', fields['decimal_value']).alias('decimal_text'),
    ).first()
    assert row['date_text'] == '2024-02-29'
    assert row['binary_text'] == '0AFE'
    assert row['decimal_text'] == '1.50'


@pytest.mark.spark
def test_row_hash_is_independent_of_column_order(spark_session):
    from fabric_utils.patterns.hashing import row_hash_expr

    first = spark_session.createDataFrame([(1, 'x')], 'a int, b string')
    second = first.select('b', 'a')
    first_hash = first.select(row_hash_expr(first.schema).alias('hash')).first()['hash']
    second_hash = second.select(row_hash_expr(second.schema).alias('hash')).first()['hash']
    assert first_hash == second_hash


@pytest.mark.spark
def test_row_hash_is_independent_of_column_name_case(spark_session):
    """the same row with differently cased column names gives one checksum."""
    from fabric_utils.patterns.hashing import row_hash_expr

    mixed = spark_session.createDataFrame([(10, 'Ada', 'Oslo')], 'Amount int, Name string, city string')
    lower = mixed.toDF('amount', 'name', 'city')
    mixed_hash = mixed.select(row_hash_expr(mixed.schema).alias('hash')).first()['hash']
    lower_hash = lower.select(row_hash_expr(lower.schema).alias('hash')).first()['hash']
    assert mixed_hash == lower_hash


@pytest.mark.spark
def test_business_key_preserves_requested_column_order(spark_session):
    from fabric_utils.patterns.hashing import business_key_expr

    frame = spark_session.createDataFrame([(1, '23')], 'a int, b string')
    forward = business_key_expr(frame.schema, ['a', 'b'])
    reverse = business_key_expr(frame.schema, ['b', 'a'])
    row = frame.select(forward.alias('forward'), reverse.alias('reverse')).first()
    assert row['forward'] != row['reverse']


@pytest.mark.spark
def test_xxhash64_and_sha2_outputs_have_expected_formats(spark_session):
    from fabric_utils.metadata_conventions import DEFAULT_CONFIG
    from fabric_utils.patterns.hashing import row_hash_expr

    frame = spark_session.createDataFrame([(1,)], 'value int')
    xxhash = row_hash_expr(frame.schema, config=DEFAULT_CONFIG.replace(hash_algorithm='xxhash64'))
    xxhash_text = frame.select(xxhash.alias('hash')).first()['hash']
    assert xxhash_text.removeprefix('-').isdigit()

    for bits, length in ((224, 56), (256, 64), (384, 96), (512, 128)):
        sha2 = row_hash_expr(frame.schema, config=DEFAULT_CONFIG.replace(hash_bits=bits))
        assert len(frame.select(sha2.alias('hash')).first()['hash']) == length


@pytest.mark.spark
def test_surrogate_key_is_deterministic_across_actions(spark_session):
    from pyspark.sql import functions as F

    from fabric_utils.patterns.hashing import surrogate_key_expr

    frame = spark_session.range(1).select(
        F.lit('business-digest').alias('business_key'),
        F.lit('2024-01-01 00:00:00').cast('timestamp').alias('effective_from'),
    )
    expression = surrogate_key_expr(F.col('business_key'), F.col('effective_from'))
    first = frame.select(expression.alias('key')).first()['key']
    second = frame.select(expression.alias('key')).first()['key']
    assert second == first


@pytest.mark.spark
def test_null_business_key_produces_deterministic_surrogate_key(spark_session):
    from pyspark.sql import functions as F

    from fabric_utils.metadata_conventions import DEFAULT_CONFIG
    from fabric_utils.patterns.hashing import surrogate_key_expr

    frame = spark_session.range(1).select(
        F.lit(None).cast('string').alias('business_key'),
        F.lit('2024-01-01 00:00:00').cast('timestamp').alias('effective_from'),
    )
    key = surrogate_key_expr(F.col('business_key'), F.col('effective_from'), DEFAULT_CONFIG)
    first = frame.select(key.alias('key')).first()['key']
    second = frame.select(key.alias('key')).first()['key']
    sentinel_key = surrogate_key_expr(
        F.lit(f'-1:{DEFAULT_CONFIG.null_replacement}'), F.col('effective_from'), DEFAULT_CONFIG
    )
    expected = frame.select(sentinel_key.alias('key')).first()['key']
    assert first is not None
    assert first == expected
    assert second == first


@pytest.mark.spark
def test_row_hash_resolves_a_column_name_with_a_backtick(spark_session):
    """Regression: the canonicaliser wrapped names in backticks without doubling one inside."""
    from pyspark.sql import functions as F

    from fabric_utils.patterns.hashing import with_row_hash

    frame = spark_session.range(1).select(F.lit('x').alias('a`b'), F.lit(1).alias('id'))
    plain = spark_session.range(1).select(F.lit('x').alias('ab'), F.lit(1).alias('id'))
    # The hash covers values in name order, not names, so the renamed column gives the same checksum.
    assert with_row_hash(frame).first()['__row_checksum'] == with_row_hash(plain).first()['__row_checksum']

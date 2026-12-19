"""Tests for patterns/transforms.py — checksums and deduplication."""

from __future__ import annotations

from datetime import datetime

import pytest

from fabric_utils.metadata_conventions import DEFAULT_CONFIG
from fabric_utils.patterns.transforms import (
    add_operational_metadata,
    calculate_row_checksum,
    deduplicate,
    enrich_raw,
    filter_watermark,
    flatten_json,
    top_one_with_ties,
)


class TestDeduplicate:
    """deduplicate with Spark DataFrames."""

    @pytest.mark.spark
    def test_removes_duplicates(self, spark_session):
        data = [(1, 'a', 1), (1, 'b', 2), (2, 'c', 1)]
        df = spark_session.createDataFrame(data, ['id', 'val', 'version'])
        result = deduplicate(df, key_columns=['id'], order_by=['version'])
        assert result.count() == 2

    @pytest.mark.spark
    def test_descending_keeps_latest(self, spark_session):
        data = [(1, 'old', 1), (1, 'new', 2)]
        df = spark_session.createDataFrame(data, ['id', 'val', 'version'])
        result = deduplicate(df, key_columns=['id'], order_by=['version'], descending=True)
        assert result.count() == 1
        assert result.collect()[0]['val'] == 'new'

    @pytest.mark.spark
    def test_default_order_uses_sequence_number(self, spark_session):
        """Regression: the default ordering referenced a non-existent ``config.row_cdc_sequence``."""
        from fabric_utils.metadata_conventions import DEFAULT_CONFIG

        data = [(1, 'old', 1), (1, 'new', 2)]
        df = spark_session.createDataFrame(data, ['id', 'val', DEFAULT_CONFIG.int_sequence_number])
        result = deduplicate(df, key_columns=['id'])
        assert [r['val'] for r in result.collect()] == ['new']


@pytest.mark.spark
def test_checksum_uses_active_config_when_config_is_omitted(spark_session):
    from fabric_utils.metadata_conventions import DEFAULT_CONFIG, set_active_config

    previous = set_active_config(DEFAULT_CONFIG.replace(row_checksum='__my_hash'))
    try:
        df = spark_session.createDataFrame([(1,)], 'id: int')
        assert '__my_hash' in calculate_row_checksum(df).columns
    finally:
        set_active_config(previous)


@pytest.mark.spark
def test_checksum_rejects_frame_with_only_system_columns(spark_session):
    from fabric_utils.metadata_conventions import DEFAULT_CONFIG

    frame = spark_session.createDataFrame([(1,)], [DEFAULT_CONFIG.row_checksum])
    with pytest.raises(ValueError, match='No hashable columns left'):
        calculate_row_checksum(frame)


@pytest.mark.spark
def test_checksum_allow_empty_adds_null_column(spark_session):
    from fabric_utils.metadata_conventions import DEFAULT_CONFIG

    frame = spark_session.createDataFrame([(1,)], [DEFAULT_CONFIG.row_checksum])
    result = calculate_row_checksum(frame, allow_empty=True)
    row = result.first()
    assert row is not None
    assert row[DEFAULT_CONFIG.row_checksum] is None


@pytest.mark.spark
def test_filter_watermark_rejects_unparsable_bound(spark_session):
    df = spark_session.createDataFrame([(1,)], 'watermark int')
    with pytest.raises(ValueError, match='start bound'):
        filter_watermark(df, 'not-an-int', None, column='watermark')


@pytest.mark.spark
def test_filter_watermark_rejects_missing_column(spark_session):
    df = spark_session.createDataFrame([(1,)], 'value int')
    with pytest.raises(ValueError, match='watermark'):
        filter_watermark(df, None, None, column='watermark')


@pytest.mark.spark
def test_filter_watermark_allows_missing_column_when_requested(spark_session):
    df = spark_session.createDataFrame([(1,)], 'value int')
    assert filter_watermark(df, None, None, column='watermark', missing_ok=True) is df


@pytest.mark.spark
def test_top_one_with_ties_requires_business_key(spark_session):
    from fabric_utils.metadata_conventions import DEFAULT_CONFIG

    df = spark_session.createDataFrame([(1,)], 'value int')
    with pytest.raises(ValueError, match=DEFAULT_CONFIG.row_business_key):
        top_one_with_ties(df)


@pytest.mark.spark
def test_ranking_helpers_preserve_existing_temporary_columns(spark_session):
    from pyspark.sql.types import StringType, StructField, StructType, TimestampType

    from fabric_utils.metadata_conventions import DEFAULT_CONFIG

    schema = StructType(
        [
            StructField(DEFAULT_CONFIG.row_business_key, StringType()),
            StructField('value', StringType()),
            StructField(DEFAULT_CONFIG.row_last_seen, TimestampType()),
            StructField('_rank', StringType()),
            StructField('_dedup_rank', StringType()),
        ]
    )
    frame = spark_session.createDataFrame(
        [
            ('key', 'old', datetime(2024, 1, 1), 'rank-old', 'dedup-old'),
            ('key', 'new', datetime(2024, 1, 2), 'rank-new', 'dedup-new'),
        ],
        schema,
    )

    tied = top_one_with_ties(frame)
    tied_row = tied.first()
    assert tied.columns == frame.columns
    assert tied_row is not None
    assert tied_row['_rank'] == 'rank-new'

    deduplicated = deduplicate(frame, [DEFAULT_CONFIG.row_business_key], order_by=[DEFAULT_CONFIG.row_last_seen])
    deduplicated_row = deduplicated.first()
    assert deduplicated.columns == frame.columns
    assert deduplicated_row is not None
    assert deduplicated_row['_dedup_rank'] == 'dedup-new'


@pytest.mark.spark
def test_deduplicate_rejects_missing_key_columns(spark_session):
    frame = spark_session.createDataFrame([(1, 2)], ['id', 'version'])
    with pytest.raises(ValueError, match='missing'):
        deduplicate(frame, ['missing'], order_by=['version'])


@pytest.mark.spark
def test_flatten_json_rejects_case_insensitive_alias_collision(spark_session):
    from pyspark.sql import functions as F

    frame = spark_session.range(1).select(F.struct(F.lit(1).alias('b')).alias('a'), F.lit(2).alias('a_b'))
    with pytest.raises(ValueError, match=r'a\.b.*a_b'):
        flatten_json(frame)


@pytest.mark.spark
def test_enrich_raw_adds_null_lineage_for_non_file_frame(spark_session):
    from fabric_utils.metadata_conventions import DEFAULT_CONFIG

    frame = spark_session.createDataFrame([(1,)], 'id int')
    result = enrich_raw(frame, operation_id='run-1')
    row = result.first()
    assert row is not None
    assert row[DEFAULT_CONFIG.row_source_file_name] is None
    assert row[DEFAULT_CONFIG.row_source_file_metadata] is None


@pytest.mark.spark
def test_enrich_raw_reraises_invalid_metadata_field_access(spark_session):
    from pyspark.errors import AnalysisException

    frame = spark_session.createDataFrame([('not-a-struct',)], '_metadata string')
    with pytest.raises(AnalysisException):
        enrich_raw(frame, operation_id='run-1')


@pytest.mark.spark
def test_operational_surrogate_key_is_stable_without_effective_expression(spark_session):
    from fabric_utils.metadata_conventions import DEFAULT_CONFIG

    frame = spark_session.createDataFrame([(1, 'Ada')], ['id', 'name'])
    first = add_operational_metadata(frame, operation_id='run-1', key_columns=['id']).first()
    second = add_operational_metadata(frame, operation_id='run-2', key_columns=['id']).first()
    assert first is not None and second is not None
    assert first[DEFAULT_CONFIG.row_surrogate_key] == second[DEFAULT_CONFIG.row_surrogate_key]


@pytest.mark.spark
def test_operational_metadata_quotes_string_effective_column(spark_session):
    from fabric_utils.metadata_conventions import DEFAULT_CONFIG

    frame = spark_session.createDataFrame([(1, '2024-01-02')], ['id', 'effective.ts'])
    result = add_operational_metadata(frame, operation_id='run-1', effective_expr='effective.ts')
    row = result.first()
    assert row is not None
    assert row[DEFAULT_CONFIG.row_effective_start_ts].day == 2


_PYTHON_CASTABLE = [
    ('42', 'int'),
    ('+42', 'bigint'),
    ('-128', 'tinyint'),
    ('1.5', 'double'),
    ('.5e3', 'float'),
    ('123.456', 'decimal(5,2)'),
    ('2025-01-31', 'date'),
    ('2025-01-31', 'timestamp'),
    ('2025-01-31 10:15:00', 'timestamp'),
    ('2025-01-31T10:15:00.123456Z', 'timestamp'),
    ('2025-01-31T10:15:00+02:00', 'timestamp'),
    ('2025-01-31 10:15:00', 'timestamp_ntz'),
]

_ASK_SPARK = [
    ('128', 'tinyint'),  # out of range
    ('1.5', 'int'),
    ('not-a-number', 'double'),
    ('1234.5', 'decimal(5,2)'),  # overflows precision
    ('2025-13-01', 'date'),
    ('2025-01-31 10:15', 'timestamp'),  # valid for Spark, but not a form the Python check recognises
    ('2025-01-31T10:15:00Z', 'timestamp_ntz'),
    ('abc', 'string'),
]


def _parse_type(name: str):
    from pyspark.sql import types as T

    if name.startswith('decimal('):
        precision, scale = name[len('decimal(') : -1].split(',')
        return T.DecimalType(int(precision), int(scale))
    simple = {
        'tinyint': T.ByteType(),
        'smallint': T.ShortType(),
        'int': T.IntegerType(),
        'bigint': T.LongType(),
        'float': T.FloatType(),
        'double': T.DoubleType(),
        'date': T.DateType(),
        'timestamp': T.TimestampType(),
        'timestamp_ntz': T.TimestampNTZType(),
        'string': T.StringType(),
    }
    return simple[name]


@pytest.mark.parametrize(('value', 'type_name'), _PYTHON_CASTABLE)
def test_watermark_bound_checked_in_python(value: str, type_name: str) -> None:
    """plain ISO and numeric bounds are validated without a Spark job."""
    from fabric_utils.patterns.transforms import _bound_castable_in_python

    assert _bound_castable_in_python(value, _parse_type(type_name)) is True


@pytest.mark.parametrize(('value', 'type_name'), _ASK_SPARK)
def test_watermark_bound_falls_back_to_spark(value: str, type_name: str) -> None:
    from fabric_utils.patterns.transforms import _bound_castable_in_python

    assert _bound_castable_in_python(value, _parse_type(type_name)) is False


@pytest.mark.spark
@pytest.mark.parametrize(('value', 'type_name'), _PYTHON_CASTABLE)
def test_python_castable_bounds_also_cast_in_spark(spark_session, value: str, type_name: str) -> None:
    """Every bound the Python check accepts must also cast in Spark, or a window would silently filter all rows."""
    from pyspark.sql import functions as F

    row = spark_session.range(1).select(F.lit(value).try_cast(type_name)).first()
    assert row is not None
    assert row[0] is not None


@pytest.mark.spark
def test_filter_watermark_iso_bounds_run_no_validation_job(spark_session, monkeypatch):
    """ISO bounds on a timestamp column no longer start a Spark job each to validate them."""
    from pyspark.sql import DataFrame

    # Mid-month values, far from the bounds: naive datetimes shift by the local-vs-session timezone offset.
    df = spark_session.createDataFrame(
        [(1, datetime(2025, 1, 15, 12)), (2, datetime(2025, 2, 15, 12)), (3, datetime(2025, 3, 15, 12))],
        'id int, ts timestamp',
    )

    def _no_session(_self):
        raise AssertionError('bound validation should not need the Spark session')

    with monkeypatch.context() as patch:
        patch.setattr(DataFrame, 'sparkSession', property(_no_session))
        filtered = filter_watermark(df, '2025-02-01', '2025-03-01T00:00:00', column='ts')
    assert [row['id'] for row in filtered.collect()] == [2]


@pytest.mark.spark
def test_filter_watermark_rejects_unparsable_end_bound(spark_session):
    df = spark_session.createDataFrame([(datetime(2025, 1, 1),)], 'ts timestamp')
    with pytest.raises(ValueError, match='end bound'):
        filter_watermark(df, None, 'yesterday-ish', column='ts')


class TestBacktickColumnNames:
    """column names that contain a backtick resolve to the right column."""

    @pytest.mark.spark
    def test_deduplicate(self, spark_session):
        df = spark_session.createDataFrame([(1, 1, 'old'), (1, 2, 'new'), (2, 1, 'only')], ['k`ey', 've`r', 'val'])
        out = deduplicate(df, ['k`ey'], order_by=['ve`r'])
        assert sorted((r['k`ey'], r['val']) for r in out.collect()) == [(1, 'new'), (2, 'only')]

    @pytest.mark.spark
    def test_top_one_with_ties(self, spark_session):
        bk = DEFAULT_CONFIG.row_business_key
        df = spark_session.createDataFrame([('a', 1), ('a', 2), ('a', 2), ('b', 1)], [bk, 'se`en'])
        out = top_one_with_ties(df, order_by=['se`en'])
        assert sorted((r[bk], r['se`en']) for r in out.collect()) == [('a', 2), ('a', 2), ('b', 1)]

    @pytest.mark.spark
    def test_filter_watermark(self, spark_session):
        df = spark_session.createDataFrame([(1,), (2,), (3,)], ['w`m'])
        out = filter_watermark(df, '2', '3', column='w`m')
        assert [r['w`m'] for r in out.collect()] == [2]

    @pytest.mark.spark
    def test_flatten_json(self, spark_session):
        from pyspark.sql.types import IntegerType, StructField, StructType

        schema = StructType(
            [
                StructField('i`d', IntegerType()),
                StructField('pa`rent', StructType([StructField('ch`ild', IntegerType())])),
            ]
        )
        df = spark_session.createDataFrame([(1, (7,))], schema)
        out = flatten_json(df)
        assert out.columns == ['i`d', 'pa`rent_ch`ild']
        assert out.first()['pa`rent_ch`ild'] == 7

    @pytest.mark.spark
    def test_add_operational_metadata(self, spark_session):
        cfg = DEFAULT_CONFIG
        df = spark_session.createDataFrame([('k1', datetime(2025, 1, 1))], ['k`ey', 'e`ff'])
        out = add_operational_metadata(df, operation_id='run-1', effective_expr='e`ff', key_columns=['k`ey']).first()
        assert out[cfg.row_key_column] == 'k1'
        assert out[cfg.row_effective_start_ts] == datetime(2025, 1, 1)


@pytest.mark.spark
def test_deduplicate_resolves_order_by_without_regard_to_case(spark_session):
    """Regression: key columns were matched case-insensitively but order_by was not."""
    frame = spark_session.createDataFrame([(1, 1, 'old'), (1, 2, 'new')], ['id', 'seq', 'label'])
    rows = deduplicate(frame, ['ID'], order_by=['SEQ']).collect()
    assert [row['label'] for row in rows] == ['new']

"""Table provisioning SQL text and guards (MagicMock spark; Spark tests: test_lakehouse_tables_spark.py)."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from pyspark.sql import types as T

from fabric_utils.lakehouse import TableName
from fabric_utils.lakehouse import tables as t


@pytest.fixture()
def spark():
    s = MagicMock()
    s.catalog.tableExists.return_value = False
    return s


def _statements(spark):
    return [c.args[0] for c in spark.sql.call_args_list]


def _detail(spark, **detail):
    row = SimpleNamespace(asDict=lambda recursive=False: detail)
    spark.sql.return_value.collect.return_value = [row]


# ── TablePolicy ───────────────────────────────────────────────────────────


def test_presets_set_auto_compaction_as_a_table_property():
    for preset in (t.TablePolicy.bronze(), t.TablePolicy.silver(), t.TablePolicy.gold()):
        assert preset.properties()['delta.autoOptimize.autoCompact'] == 'true'


def test_silver_and_gold_turn_on_the_change_data_feed_and_only_gold_sets_vorder():
    assert 'delta.enableChangeDataFeed' not in t.TablePolicy.bronze().properties()
    assert t.TablePolicy.silver().properties()['delta.enableChangeDataFeed'] == 'true'
    assert 'delta.parquet.vorder.enabled' not in t.TablePolicy.silver().properties()
    assert t.TablePolicy.gold().properties() == {
        'delta.enableChangeDataFeed': 'true',
        'delta.parquet.vorder.enabled': 'true',
        'delta.autoOptimize.autoCompact': 'true',
    }


def test_presets_take_clustering_columns():
    assert t.TablePolicy.gold(cluster_by=['a', 'b']).cluster_by == ('a', 'b')


def test_every_field_maps_to_its_property():
    policy = t.TablePolicy(
        change_data_feed=False,
        vorder=False,
        auto_compact=True,
        deletion_vectors=True,
        deleted_file_retention='interval 14 days',
        log_retention='interval 60 days',
    )
    assert policy.properties() == {
        'delta.enableChangeDataFeed': 'false',
        'delta.parquet.vorder.enabled': 'false',
        'delta.autoOptimize.autoCompact': 'true',
        'delta.enableDeletionVectors': 'true',
        'delta.deletedFileRetentionDuration': 'interval 14 days',
        'delta.logRetentionDuration': 'interval 60 days',
    }
    assert t.TablePolicy().properties() == {}


@pytest.mark.parametrize(
    ('kwargs', 'error'),
    [
        ({'cluster_by': 'id'}, TypeError),
        ({'cluster_by': ['']}, ValueError),
        ({'cluster_by': ['id', 'ID']}, ValueError),
        ({'vorder': 'yes'}, TypeError),
        ({'auto_compact': 1}, TypeError),
        ({'deleted_file_retention': '7 days please'}, ValueError),
        ({'log_retention': 30}, ValueError),
    ],
)
def test_policy_rejects_bad_values(kwargs, error):
    with pytest.raises(error):
        t.TablePolicy(**kwargs)


@pytest.mark.parametrize('preset', [t.TablePolicy.bronze, t.TablePolicy.silver, t.TablePolicy.gold])
def test_presets_reject_a_string_cluster_by(preset):
    """Regression: the presets ran ``tuple('id')`` first, so ``cluster_by='id'`` became ``('i', 'd')``."""
    with pytest.raises(TypeError, match='the string'):
        preset(cluster_by='id')
    assert preset(cluster_by=['id']).cluster_by == ('id',)


def test_cluster_by_list_becomes_a_tuple_so_the_policy_stays_hashable():
    policy = t.TablePolicy(cluster_by=['a'])
    assert policy.cluster_by == ('a',)
    assert hash(policy) == hash(t.TablePolicy(cluster_by=('a',)))


# ── ensure_schema / ensure_table ──────────────────────────────────────────


def test_ensure_schema_quotes_every_part(spark):
    assert t.ensure_schema(spark, '`my.lake`.silver').data == '`my.lake`.`silver`'
    assert _statements(spark) == ['CREATE SCHEMA IF NOT EXISTS `my.lake`.`silver`']


def test_ensure_schema_rejects_more_than_three_parts(spark):
    res = t.ensure_schema(spark, 'a.b.c.d')
    assert not res.success
    spark.sql.assert_not_called()


def test_ensure_schema_failure_is_a_result(spark):
    spark.sql.side_effect = RuntimeError('boom')
    res = t.ensure_schema(spark, 'silver')
    assert not res.success and 'boom' in (res.error_message or '')


def test_ensure_table_renders_columns_clustering_comment_and_properties(spark):
    schema = T.StructType(
        [
            T.StructField('id', T.IntegerType(), False, metadata={'comment': "the 'key'"}),
            T.StructField('a`b', T.StringType()),
            T.StructField('amount', T.DecimalType(18, 2)),
        ]
    )
    res = t.ensure_table(
        spark, 'silver.orders', schema, policy=t.TablePolicy.silver(cluster_by=['ID']), comment='Orders'
    )
    assert res.success, res.error_message
    assert res.data == '`silver`.`orders`'
    assert res.metadata['created'] is True
    assert _statements(spark) == [
        "CREATE TABLE IF NOT EXISTS `silver`.`orders` (`id` int NOT NULL COMMENT 'the \\'key\\'', `a``b` string, "
        "`amount` decimal(18,2)) USING DELTA CLUSTER BY (`ID`) COMMENT 'Orders' "
        "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true', 'delta.autoOptimize.autoCompact' = 'true')"
    ]


def test_ensure_table_quotes_nested_field_names(spark):
    nested = T.StructType(
        [
            T.StructField(
                'st',
                T.StructType(
                    [
                        T.StructField('a b', T.IntegerType(), False),
                        T.StructField('m', T.MapType(T.StringType(), T.ArrayType(T.TimestampType()))),
                    ]
                ),
            )
        ]
    )
    t.ensure_table(spark, 't', nested)
    assert _statements(spark) == [
        'CREATE TABLE IF NOT EXISTS `t` (`st` STRUCT<`a b`: int NOT NULL, `m`: MAP<string, ARRAY<timestamp>>>) '
        'USING DELTA'
    ]


def test_ensure_table_takes_a_column_string_and_a_table_name(spark):
    res = t.ensure_table(spark, TableName(None, 'lh', 'meta', 'x'), 'id INT NOT NULL')
    assert res.data == '`lh`.`meta`.`x`'
    assert _statements(spark) == ['CREATE TABLE IF NOT EXISTS `lh`.`meta`.`x` (id INT NOT NULL) USING DELTA']


def test_ensure_table_reports_an_existing_table(spark):
    spark.catalog.tableExists.return_value = True
    res = t.ensure_table(spark, 't', 'id INT')
    assert res.success and res.metadata['created'] is False


def test_ensure_table_cannot_tell_when_the_catalog_fails(spark):
    spark.catalog.tableExists.side_effect = RuntimeError('unsupported name')
    res = t.ensure_table(spark, 'ws.lh.dbo.t', 'id INT')
    assert res.success and res.metadata['created'] is None


@pytest.mark.parametrize(
    ('kwargs', 'message'),
    [
        ({'name': 'a..b', 'schema': 'id INT'}, 'Empty part'),
        ({'name': 't', 'schema': ' '}, 'must not be empty'),
        ({'name': 't', 'schema': T.StructType([])}, 'no columns'),
        (
            {'name': 't', 'schema': T.StructType([T.StructField('id', T.IntegerType())]), 'policy': 'gold'},
            'TablePolicy',
        ),
        (
            {
                'name': 't',
                'schema': T.StructType([T.StructField('id', T.IntegerType())]),
                'policy': t.TablePolicy(cluster_by=['nope']),
            },
            'not in the schema',
        ),
    ],
)
def test_ensure_table_rejects_bad_input_before_running_sql(spark, kwargs, message):
    res = t.ensure_table(spark, **kwargs)
    assert not res.success
    assert message in (res.error_message or '')
    spark.sql.assert_not_called()


def test_ensure_table_failure_is_a_result(spark):
    spark.sql.side_effect = RuntimeError('SCHEMA_NOT_FOUND')
    res = t.ensure_table(spark, 'nope.t', 'id INT')
    assert not res.success and isinstance(res.exception, RuntimeError)


# ── ensure_table_for ──────────────────────────────────────────────────────


def _frame(spark, schema):
    return SimpleNamespace(schema=schema, sparkSession=spark)


def test_ensure_table_for_adds_the_checksum_and_drops_not_null(spark):
    schema = T.StructType([T.StructField('id', T.IntegerType(), False), T.StructField('name', T.StringType())])
    res = t.ensure_table_for(_frame(spark, schema), 'silver.c', policy=t.TablePolicy.bronze())
    assert res.success, res.error_message
    assert _statements(spark) == [
        'CREATE TABLE IF NOT EXISTS `silver`.`c` (`id` int, `name` string, `__row_checksum` string) USING DELTA '
        "TBLPROPERTIES ('delta.autoOptimize.autoCompact' = 'true')"
    ]
    assert res.metadata['validation'].error_count == 0


def test_ensure_table_for_scd2_adds_the_history_columns_once(spark):
    schema = T.StructType([T.StructField('id', T.IntegerType()), T.StructField('__is_current', T.StringType())])
    t.ensure_table_for(_frame(spark, schema), 's.d', scd2=True, audit=False)
    statement = _statements(spark)[0]
    assert statement.count('`__is_current`') == 1
    for column in ('`__row_checksum` string', '`__effective_start_ts` timestamp', '`__effective_end_ts` timestamp'):
        assert column in statement
    assert '`__change_type` string' in statement


@pytest.mark.parametrize(('column', 'scd2'), [('__ROW_CHECKSUM', False), ('__IS_CURRENT', True)])
def test_ensure_table_for_rejects_an_audit_column_in_another_case(spark, column, scd2):
    """Regression: an input ``__ROW_CHECKSUM`` was kept, but the merges match the configured spelling exactly.

    ``scd2_merge`` then computed ``__row_checksum`` on the source and left the target's ``__ROW_CHECKSUM`` NULL, so a
    replayed batch was no longer recognised as unchanged.
    """
    schema = T.StructType([T.StructField('id', T.IntegerType()), T.StructField(column, T.StringType())])
    res = t.ensure_table_for(_frame(spark, schema), 's.d', scd2=scd2)
    assert not res.success
    assert column in (res.error_message or '') and 'only in case' in (res.error_message or '')
    spark.sql.assert_not_called()


def test_ensure_table_for_without_audit_uses_the_frame_only(spark):
    schema = T.StructType([T.StructField('id', T.IntegerType())])
    t.ensure_table_for(_frame(spark, schema), 'b.raw', audit=False)
    assert _statements(spark) == ['CREATE TABLE IF NOT EXISTS `b`.`raw` (`id` int) USING DELTA']


def test_ensure_table_for_follows_the_config():
    from fabric_utils.metadata_conventions import DEFAULT_CONFIG

    spark = MagicMock()
    cfg = DEFAULT_CONFIG.replace(row_checksum='row_hash')
    t.ensure_table_for(_frame(spark, T.StructType([T.StructField('id', T.IntegerType())])), 't', config=cfg)
    assert '`row_hash` string' in spark.sql.call_args.args[0]


def test_ensure_table_for_stops_on_schema_errors_before_creating_anything(spark):
    schema = T.StructType([T.StructField('bad name', T.IntegerType()), T.StructField('nothing', T.NullType())])
    res = t.ensure_table_for(_frame(spark, schema), 'silver.c')
    assert not res.success
    assert 'bad name' in (res.error_message or '') and 'nothing' in (res.error_message or '')
    assert res.metadata['validation'].error_count == 2
    spark.sql.assert_not_called()


def test_ensure_table_for_allows_warnings(spark):
    schema = T.StructType([T.StructField('price', T.DoubleType())])
    res = t.ensure_table_for(_frame(spark, schema), 'silver.p')
    assert res.success
    assert res.metadata['validation'].warning_count == 1


# ── Features and compatibility ────────────────────────────────────────────


def test_describe_table_features_reads_describe_detail(spark):
    _detail(
        spark,
        minReaderVersion=3,
        minWriterVersion=7,
        tableFeatures=['appendOnly', 'deletionVectors'],
        properties={'delta.enableDeletionVectors': 'true'},
        clusteringColumns=['id'],
    )
    features = t.describe_table_features(spark, 'dbo.sales').unwrap()
    assert _statements(spark) == ['DESCRIBE DETAIL `dbo`.`sales`']
    assert features.features == ('appendOnly', 'deletionVectors')
    assert (features.min_reader_version, features.min_writer_version) == (3, 7)
    assert features.clustering_columns == ('id',)
    assert features.fabric_issues() == []


def test_describe_failure_is_a_result(spark):
    spark.sql.side_effect = RuntimeError('TABLE_OR_VIEW_NOT_FOUND')
    assert not t.describe_table_features(spark, 'nope').success


def test_compatible_table_passes(spark):
    _detail(spark, tableFeatures=['clustering', 'deletionVectors', 'typeWidening'], properties={})
    assert t.assert_fabric_compatible(spark, 't').success


@pytest.mark.parametrize(
    ('features', 'properties', 'expected'),
    [
        (['timestampNtz'], {}, 'timestampNtz'),
        (['variantType'], {}, 'variantType'),
        (['collations-preview'], {}, 'collations-preview'),
        (['columnMapping'], {'delta.columnMapping.mode': 'id'}, 'delta.columnMapping.mode=id'),
    ],
)
def test_unreadable_features_fail_the_guard(spark, features, properties, expected):
    _detail(spark, tableFeatures=features, properties=properties)
    res = t.assert_fabric_compatible(spark, 't')
    assert not res.success
    assert expected in (res.error_message or '')
    assert res.data is not None and res.data.features == tuple(features)
    assert res.metadata['source'] == t.FABRIC_COMPATIBILITY_SOURCE


def test_column_mapping_by_name_is_readable(spark):
    _detail(spark, tableFeatures=['columnMapping'], properties={'delta.columnMapping.mode': 'name'})
    assert t.assert_fabric_compatible(spark, 't').success


def test_matrix_records_where_and_when_it_was_checked():
    assert t.FABRIC_COMPATIBILITY_SOURCE.startswith('https://learn.microsoft.com/')
    assert t.FABRIC_COMPATIBILITY_CHECKED == '2026-11-16'


# ── apply_policy ──────────────────────────────────────────────────────────


def test_apply_policy_changes_only_what_differs(spark):
    _detail(
        spark,
        properties={'delta.autoOptimize.autoCompact': 'TRUE', 'delta.enableChangeDataFeed': 'false'},
        clusteringColumns=['id'],
    )
    res = t.apply_policy(spark, 'gold.sales', t.TablePolicy.gold(cluster_by=['ID']))
    assert res.success, res.error_message
    assert res.data == [
        "ALTER TABLE `gold`.`sales` SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true', "
        "'delta.parquet.vorder.enabled' = 'true')"
    ]


def test_apply_policy_reclusters_and_reads_quoted_clustering_columns(spark):
    _detail(spark, properties={}, clusteringColumns=['`a``b`'])
    assert t.apply_policy(spark, 't', t.TablePolicy(cluster_by=['a`b'])).data == []
    res = t.apply_policy(spark, 't', t.TablePolicy(cluster_by=['c', 'a`b']))
    assert res.data == ['ALTER TABLE `t` CLUSTER BY (`c`, `a``b`)']


def test_apply_policy_leaves_clustering_alone_without_cluster_by(spark):
    _detail(spark, properties={}, clusteringColumns=['id'])
    assert t.apply_policy(spark, 't', t.TablePolicy()).data == []


def test_apply_policy_reports_the_statements_that_ran_before_a_failure(spark):
    _detail(spark, properties={}, clusteringColumns=[])
    detail = spark.sql.return_value

    def sql(statement):
        if statement.startswith('ALTER TABLE `t` CLUSTER BY'):
            raise RuntimeError('clustering not allowed')
        return detail

    spark.sql.side_effect = sql
    res = t.apply_policy(spark, 't', t.TablePolicy(auto_compact=True, cluster_by=['id']))
    assert not res.success
    assert res.data == ["ALTER TABLE `t` SET TBLPROPERTIES ('delta.autoOptimize.autoCompact' = 'true')"]


def test_apply_policy_rejects_a_non_policy(spark):
    assert not t.apply_policy(spark, 't', {'vorder': True}).success  # type: ignore[arg-type]
    spark.sql.assert_not_called()

"""Spark tests for table provisioning in fabric_utils.lakehouse.tables."""

from __future__ import annotations

import uuid

import pytest

from fabric_utils.lakehouse import tables as t
from fabric_utils.metadata_conventions import DEFAULT_CONFIG as CFG
from fabric_utils.patterns import merge as m

pytestmark = pytest.mark.spark

# A new name per run: in Fabric the session is the notebook's lakehouse, and the teardown drops the schema with
# CASCADE, so it must never be one that already exists.
SCHEMA = f'tables_test_{uuid.uuid4().hex[:12]}'

#: Open-source Delta rejects table properties it does not know, such as Fabric's V-Order property.
_ARBITRARY_PROPERTIES = 'spark.databricks.delta.allowArbitraryProperties.enabled'


@pytest.fixture()
def db(spark_session):
    assert t.ensure_schema(spark_session, SCHEMA).success
    yield spark_session
    spark_session.sql(f'DROP DATABASE IF EXISTS {SCHEMA} CASCADE')


@pytest.fixture()
def fabric_properties(spark_session):
    spark_session.conf.set(_ARBITRARY_PROPERTIES, 'true')
    yield
    spark_session.conf.unset(_ARBITRARY_PROPERTIES)


def _detail(spark, name):
    return spark.sql(f'DESCRIBE DETAIL {name}').collect()[0].asDict()


def test_ensure_schema_is_idempotent(db):
    assert t.ensure_schema(db, SCHEMA).data == f'`{SCHEMA}`'


def test_ensure_table_creates_clustering_properties_and_comment_once(db):
    name = f'{SCHEMA}.orders'
    schema = 'id INT NOT NULL, `a``b` STRING, amount DECIMAL(18,2)'
    first = t.ensure_table(db, name, schema, policy=t.TablePolicy.silver(cluster_by=['id']), comment='Orders')
    assert first.success, first.error_message
    assert first.metadata['created'] is True
    detail = _detail(db, name)
    assert detail['clusteringColumns'] == ['id']
    assert detail['description'] == 'Orders'
    assert detail['properties']['delta.enableChangeDataFeed'] == 'true'
    assert detail['properties']['delta.autoOptimize.autoCompact'] == 'true'
    assert not db.table(name).schema['id'].nullable

    again = t.ensure_table(db, name, 'other INT', policy=t.TablePolicy.bronze())
    assert again.success and again.metadata['created'] is False
    assert db.table(name).columns == ['id', 'a`b', 'amount']  # an existing table is left alone


def test_ensure_table_renders_a_nested_struct_type(db):
    from pyspark.sql import types as T

    nested = T.StructType(
        [
            T.StructField('id', T.IntegerType()),
            T.StructField(
                'st',
                T.StructType(
                    [
                        T.StructField('a`b', T.IntegerType(), False),
                        T.StructField('m', T.MapType(T.StringType(), T.ArrayType(T.DecimalType(10, 2)))),
                    ]
                ),
            ),
        ]
    )
    name = f'{SCHEMA}.nested'
    assert t.ensure_table(db, name, nested).success
    created = db.table(name).schema
    assert created['st'].dataType['a`b'].dataType == T.IntegerType()
    assert created['st'].dataType['m'].dataType == T.MapType(T.StringType(), T.ArrayType(T.DecimalType(10, 2)))


def test_gold_preset_sets_vorder(db, fabric_properties):
    name = f'{SCHEMA}.sales'
    assert t.ensure_table(db, name, 'id INT', policy=t.TablePolicy.gold()).success
    assert _detail(db, name)['properties']['delta.parquet.vorder.enabled'] == 'true'


def test_apply_policy_changes_properties_and_clustering_then_is_a_no_op(db):
    name = f'{SCHEMA}.p'
    assert t.ensure_table(db, name, 'id INT, d DATE').success
    policy = t.TablePolicy(auto_compact=True, log_retention='interval 60 days', cluster_by=['d'])
    res = t.apply_policy(db, name, policy)
    assert res.success, res.error_message
    assert len(res.data) == 2
    detail = _detail(db, name)
    assert detail['clusteringColumns'] == ['d']
    assert detail['properties']['delta.logRetentionDuration'] == 'interval 60 days'
    assert t.apply_policy(db, name, policy).data == []


def test_describe_and_guard_a_readable_table(db):
    name = f'{SCHEMA}.ok'
    assert t.ensure_table(db, name, 'id INT, ts TIMESTAMP', policy=t.TablePolicy.silver(cluster_by=['id'])).success
    res = t.assert_fabric_compatible(db, name)
    assert res.success, res.error_message
    assert 'clustering' in res.data.features
    assert 'deletionVectors' in res.data.features  # the test session turns them on, as Runtime 2.0 does
    assert res.data.min_reader_version == 3


@pytest.mark.parametrize(
    ('columns', 'properties', 'issue'),
    [
        ('id INT, ts TIMESTAMP_NTZ', '', 'timestampNtz'),
        ('id INT, v VARIANT', '', 'variantType'),
        ('id INT', "TBLPROPERTIES ('delta.columnMapping.mode' = 'id')", 'delta.columnMapping.mode=id'),
    ],
)
def test_guard_fails_on_features_fabric_readers_cannot_read(db, columns, properties, issue):
    name = f'{SCHEMA}.bad'
    db.sql(f'CREATE TABLE {name} ({columns}) USING DELTA {properties}')
    res = t.assert_fabric_compatible(db, name)
    assert not res.success
    assert issue in (res.error_message or '')


def test_ensure_table_for_lets_scd1_upsert_load_the_first_batch(db):
    from pyspark.sql import functions as F

    name = f'{SCHEMA}.customers'
    frame = db.createDataFrame([(1, 'Ada'), (2, 'Bo')], 'id int, name string').withColumn('loaded', F.lit('x'))
    res = t.ensure_table_for(frame, name, policy=t.TablePolicy.silver(cluster_by=['id']))
    assert res.success, res.error_message
    assert db.table(name).columns == ['id', 'name', 'loaded', CFG.row_checksum]
    assert all(f.nullable for f in db.table(name).schema.fields)  # lit() is NOT NULL in the frame

    upsert = m.scd1_upsert(db, frame, name, keys=['id'], counts=None)
    assert upsert.success, upsert.error_message
    assert upsert.data.inserted == 2
    again = m.scd1_upsert(db, frame, name, keys=['id'], counts=None)
    assert (again.data.inserted, again.data.updated) == (0, 0)


def test_ensure_table_for_scd2_lets_scd2_merge_load_the_first_batch(db):
    name = f'{SCHEMA}.dim'
    frame = db.createDataFrame(
        [(1, 'Ada', '2026-01-01 00:00:00')], 'id int, name string, valid_from string'
    ).selectExpr('id', 'name', 'CAST(valid_from AS TIMESTAMP) AS valid_from')
    assert t.ensure_table_for(frame, name, scd2=True).success
    res = m.scd2_merge(db, frame, name, keys=['id'], effective_from='valid_from', counts=None)
    assert res.success, res.error_message
    row = db.table(name).first()
    assert row[CFG.row_is_current] == CFG.current_flag_true
    assert row[CFG.row_change_type] == CFG.change_type_insert


def test_ensure_table_for_refuses_an_unsafe_column(db):
    frame = db.createDataFrame([(1,)], 'id int').withColumnRenamed('id', 'bad name')
    res = t.ensure_table_for(frame, f'{SCHEMA}.never')
    assert not res.success
    assert not db.catalog.tableExists(f'{SCHEMA}.never')


def test_watermark_control_table_compacts_automatically(db):
    from fabric_utils.patterns import WatermarkStore

    store = WatermarkStore(db, f'{SCHEMA}.watermarks')
    assert store.ensure_table().success
    assert _detail(db, f'{SCHEMA}.watermarks')['properties']['delta.autoOptimize.autoCompact'] == 'true'

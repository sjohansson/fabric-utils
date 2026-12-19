"""Maintenance round trip against real Spark + Delta (run under WSL)."""

from __future__ import annotations

import uuid

import pytest

pytestmark = pytest.mark.spark


def _scratch_name(prefix: str) -> str:
    # A new name per run: in Fabric the session is the notebook's lakehouse, so a fixed name could drop a real table.
    return f'{prefix}_{uuid.uuid4().hex[:12]}'


_AUTO_COMPACT_KEY = 'spark.databricks.delta.autoCompact.enabled'


@pytest.fixture()
def delta_path(spark_session):
    # The storage path of a scratch managed table. A local tmp_path is not writable from Fabric's Spark, but the
    # table's own location is valid both locally (file:) and in Fabric (abfss:).
    name = _scratch_name('maint_path')
    df = spark_session.range(0, 200).selectExpr('id', 'id % 5 as grp')
    # autorun.init() turns auto compaction on for the session (in Fabric the smoke tests call it in the same session),
    # and it would merge the small files this fixture needs into one.
    auto_compact = spark_session.conf.get(_AUTO_COMPACT_KEY, None)
    spark_session.conf.set(_AUTO_COMPACT_KEY, 'false')
    try:
        for chunk in range(4):  # several small files
            df.where(f'id % 4 = {chunk}').write.format('delta').mode('append').saveAsTable(name)
    finally:
        if auto_compact is None:
            spark_session.conf.unset(_AUTO_COMPACT_KEY)
        else:
            spark_session.conf.set(_AUTO_COMPACT_KEY, auto_compact)
    try:
        yield spark_session.sql(f'DESCRIBE DETAIL {name}').first()['location']
    finally:
        spark_session.sql(f'DROP TABLE IF EXISTS {name}')


def test_optimize_then_table_health(spark_session, delta_path):
    from fabric_utils.lakehouse.maintenance import optimize_table, table_health

    before = table_health(spark_session, delta_path)
    assert before.success
    assert before.data.num_files >= 4

    opt = optimize_table(spark_session, delta_path)
    assert opt.success, opt

    after = table_health(spark_session, delta_path)
    assert after.success
    assert after.data.num_files <= before.data.num_files
    assert after.data.size_bytes > 0
    assert after.data.location


def test_vacuum_dry_run_and_floor(spark_session, delta_path):
    from fabric_utils.lakehouse.maintenance import vacuum_table

    assert vacuum_table(spark_session, delta_path, dry_run=True).success
    refused = vacuum_table(spark_session, delta_path, retention_hours=0)
    assert not refused.success
    key = 'spark.databricks.delta.retentionDurationCheck.enabled'
    before = spark_session.conf.get(key, None)
    forced = vacuum_table(spark_session, delta_path, retention_hours=0, force=True, dry_run=True)
    assert forced.success
    # the retention check is restored afterwards
    assert spark_session.conf.get(key, None) == before


def test_liquid_clustering_and_purge(spark_session):
    from fabric_utils.lakehouse.maintenance import (
        optimize_table,
        purge_deletion_vectors,
        set_liquid_clustering,
        table_health,
    )

    name = _scratch_name('maint_clustered')
    spark_session.sql(f'CREATE TABLE {name} (id BIGINT, grp BIGINT) USING DELTA CLUSTER BY (id)')
    spark_session.range(0, 50).selectExpr('id', 'id % 3').write.insertInto(name)
    try:
        assert optimize_table(spark_session, name, full=True).success
        health = table_health(spark_session, name)
        assert health.success and health.data.clustering_columns == ('id',)
        assert set_liquid_clustering(spark_session, name, ['grp']).success
        spark_session.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")
        spark_session.sql(f'DELETE FROM {name} WHERE id >= 45')
        before_purge = table_health(spark_session, name)
        assert before_purge.success
        assert before_purge.data.deletion_vectors_estimate is not None
        assert before_purge.data.deletion_vectors_estimate > 0
        assert purge_deletion_vectors(spark_session, name).success
    finally:
        spark_session.sql(f'DROP TABLE IF EXISTS {name}')

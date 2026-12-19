"""Run the code cells of reference-notebooks/walkthrough-medallion.ipynb on a local Spark session.

``test_reference_notebooks.py`` checks the cells against the API without running them; this test runs them: batch 1,
the same batch again, then batch 2. Only ``%run setup`` (replaced by ``inject``) and the exit cell are skipped.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from fabric_utils.metadata_conventions import DEFAULT_CONFIG as CFG

pytestmark = pytest.mark.spark

NOTEBOOK = Path(__file__).resolve().parents[2] / 'reference-notebooks' / 'walkthrough-medallion.ipynb'
SCHEMAS = ('bronze', 'silver', 'gold', CFG.control_schema)
ARBITRARY_PROPERTIES = 'spark.databricks.delta.allowArbitraryProperties.enabled'


def _cells() -> list[str]:
    nb = json.loads(NOTEBOOK.read_text(encoding='utf-8'))
    return [''.join(c['source']) for c in nb['cells'] if c['cell_type'] == 'code']


@pytest.fixture()
def notebook(spark_session):
    from fabric_utils.autorun import inject

    # The teardown drops these schemas with CASCADE. In Fabric conftest reuses the notebook's session, where they are
    # real lakehouse schemas, so run only when none of them exists yet: then every object dropped is one this test made.
    existing = [schema for schema in SCHEMAS if spark_session.catalog.databaseExists(schema)]
    if existing:
        pytest.skip(f'schemas {existing} already exist; the walkthrough would write to them and then drop them')
    ns: dict[str, object] = {'spark': spark_session}
    inject(ns, include={'patterns', 'lakehouse'})
    # Open-source Delta rejects Fabric's V-Order table property, which TablePolicy.gold() sets.
    spark_session.conf.set(ARBITRARY_PROPERTIES, 'true')
    yield ns
    spark_session.conf.unset(ARBITRARY_PROPERTIES)
    for schema in SCHEMAS:
        spark_session.sql(f'DROP SCHEMA IF EXISTS `{schema}` CASCADE')


@pytest.mark.skipif(not NOTEBOOK.is_file(), reason='Reference notebooks are not included in the in-Fabric test archive')
def test_the_walkthrough_loads_bronze_silver_and_gold(notebook, spark_session):
    cells = _cells()
    assert cells[0].strip() == '%run setup'
    assert 'exit_base64' in cells[-1]
    body = cells[1:-1]
    sample = next(i for i, source in enumerate(body) if 'BATCHES = {' in source)

    def run(cells_to_run: list[str]) -> None:
        for source in cells_to_run:
            exec(compile(source, str(NOTEBOOK), 'exec'), notebook)  # our own notebook
        assert notebook['failure'] is None, notebook['failure']

    run(body)
    assert spark_session.table('bronze.brz_sales_orders').count() == 3
    silver = spark_session.table('silver.slv_sales_customer')
    assert silver.count() == 2
    gold = {r['customer_id']: r['city'] for r in spark_session.table('gold.gld_customer').collect()}
    assert gold == {1: 'Oslo', 2: 'Lund'}

    run(body[sample:])  # the same batch again changes nothing
    assert spark_session.table('bronze.brz_sales_orders').count() == 3
    assert spark_session.table('silver.slv_sales_customer').count() == 2

    notebook['BATCH_ID'] = 2
    run(body[sample:])
    assert spark_session.table('bronze.brz_sales_orders').count() == 4
    versions = sorted(
        (r['city'], r[CFG.row_is_current])
        for r in spark_session.table('silver.slv_sales_customer').where('customer_id = 1').collect()
    )
    assert versions == [('Bergen', CFG.current_flag_true), ('Oslo', CFG.current_flag_false)]
    gold = {r['customer_id']: r['city'] for r in spark_session.table('gold.gld_customer').collect()}
    assert gold == {1: 'Bergen', 2: 'Lund'}

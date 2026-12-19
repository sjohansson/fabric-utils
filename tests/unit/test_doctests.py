"""Run the docstring examples; examples that need a Spark session are marked ``# doctest: +SKIP``."""

from __future__ import annotations

import doctest
import importlib

import pytest

MODULES = [
    'fabric_utils.utils.strings',
    'fabric_utils.utils.dates',
    'fabric_utils.utils.validation',
    'fabric_utils.metadata_conventions',
    'fabric_utils.result',
    'fabric_utils.lakehouse.tables',
]


@pytest.mark.parametrize('module_name', MODULES)
def test_module_doctests_pass(module_name):
    module = importlib.import_module(module_name)
    results = doctest.testmod(module)
    assert results.failed == 0
    assert results.attempted > 0


# These examples build ``pyspark.sql.types`` schemas. That module is pure Python, so no JVM is needed.
PYSPARK_TYPES_MODULES = [
    'fabric_utils.utils.schema_compare',
    'fabric_utils.utils.schema_validate',
]


@pytest.mark.parametrize('module_name', PYSPARK_TYPES_MODULES)
def test_pyspark_types_module_doctests_pass(module_name):
    pytest.importorskip('pyspark.sql.types')
    module = importlib.import_module(module_name)
    results = doctest.testmod(module)
    assert results.failed == 0
    assert results.attempted > 0

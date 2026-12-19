"""Public package exports and Spark-free import contracts."""

from __future__ import annotations

import importlib
import os
import subprocess
import sys
from pathlib import Path

import pytest

SRC = Path(__file__).resolve().parents[2] / 'src'
PACKAGES = (
    'fabric_utils.utils',
    'fabric_utils.patterns',
    'fabric_utils.lakehouse',
    'fabric_utils.direct_interface',
)
SPARK_FREE_MODULES = (
    'fabric_utils',
    'fabric_utils.result',
    'fabric_utils.metadata_conventions',
    'fabric_utils.nb_contract',
    'fabric_utils.autorun',
    'fabric_utils.spark_settings',
    'fabric_utils.utils',
    'fabric_utils.patterns',
    'fabric_utils.lakehouse',
    'fabric_utils.direct_interface',
    'fabric_utils.utils._retry',
    'fabric_utils.utils._fabric_rest',
    'fabric_utils.patterns.watermark',
    'fabric_utils.lakehouse.tables',
)


@pytest.mark.parametrize('module_name', PACKAGES)
def test_package_exports_match_lazy_attrs(module_name: str):
    module = importlib.import_module(module_name)

    assert list(module.__all__) == sorted(module.__all__)
    assert set(module.__all__) == set(module._LAZY_ATTRS)
    for name in module.__all__:
        assert getattr(module, name) is not None

    if module_name == 'fabric_utils.lakehouse':
        from fabric_utils.lakehouse import catalog, maintenance

        assert set(catalog.__all__) | set(maintenance.__all__) <= set(module.__all__)


def test_root_package_exports_match_lazy_attrs():
    import fabric_utils

    assert set(fabric_utils.__all__) == (
        fabric_utils._LAZY_SUBMODULES | set(fabric_utils._LAZY_ATTRS) | {'Result', '__version__'}
    )


@pytest.mark.parametrize('module_name', SPARK_FREE_MODULES)
def test_module_import_is_spark_free(module_name: str, tmp_path: Path):
    # Regression: Fabric's notebookutils imports PySpark, so loading it at import time broke this contract in Fabric
    # only. An importable placeholder (it shadows the real one in Fabric too) makes that load visible everywhere.
    (tmp_path / 'notebookutils.py').write_text('', encoding='utf-8')
    code = (
        'import importlib, sys; '
        f'importlib.import_module({module_name!r}); '
        "forbidden = {'pyspark', 'delta', 'pyodbc', 'sqlalchemy', 'azure', 'notebookutils'}; "
        'assert not forbidden.intersection(sys.modules), forbidden.intersection(sys.modules)'
    )
    subprocess.run(
        [sys.executable, '-c', code],
        check=True,
        cwd=Path(__file__).resolve().parents[2],
        env={**os.environ, 'PYTHONPATH': os.pathsep.join((str(SRC), str(tmp_path)))},
    )

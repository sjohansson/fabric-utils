"""utils package import hygiene."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

import fabric_utils.utils as utils

SRC = Path(__file__).resolve().parents[2] / 'src'


def test_import_is_spark_free():
    code = (
        'import sys, fabric_utils.utils as u; u.slugify; u.parse_iso_utc; '
        "assert 'pyspark' not in sys.modules, 'pyspark imported'"
    )
    subprocess.run([sys.executable, '-c', code], check=True, env={**os.environ, 'PYTHONPATH': str(SRC)})


def test_all_sorted_and_lazy_attrs_in_sync():
    assert list(utils.__all__) == sorted(utils.__all__)
    assert set(utils.__all__) == set(utils._LAZY_ATTRS)


def test_readme_documents_every_export():
    """Every name in ``utils.__all__`` (and the Key Vault helpers) appears in the utils readme."""
    from fabric_utils.utils import keyvault

    readme_path = SRC / 'fabric_utils' / 'utils' / 'readme.md'
    if not readme_path.is_file():
        pytest.skip('source tree not available (in-Fabric test run)')
    readme = readme_path.read_text(encoding='utf-8')
    missing = [name for name in (*utils.__all__, *keyvault.__all__) if f'`{name}' not in readme]
    assert not missing, f'Add these names to src/fabric_utils/utils/readme.md: {missing}'

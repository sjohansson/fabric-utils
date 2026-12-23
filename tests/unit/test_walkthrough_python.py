"""Run the code cells of reference-notebooks/walkthrough-python.ipynb in a Python process that has no PySpark.

``test_reference_notebooks.py`` checks the cells against the API without running them; this test runs them the way a
Fabric Python notebook does: no Spark session, and PySpark and Delta cannot be imported. The cells assert what they
show, so a run that ends is a passed walkthrough. The ``%pip`` cell never runs. The other cells that need Fabric
(first line ``# Fabric only:``) run only in the second test, against a small fake ``notebookutils``.
"""

from __future__ import annotations

import base64
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
NOTEBOOK = ROOT / 'reference-notebooks' / 'walkthrough-python.ipynb'
FABRIC_ONLY = '# Fabric only:'

pytestmark = pytest.mark.skipif(
    not NOTEBOOK.is_file(), reason='Reference notebooks are not included in the in-Fabric test archive'
)

# Runs in a child process: blocks PySpark, optionally installs a fake notebookutils, then executes the cells it gets
# on stdin in one namespace, as a notebook kernel would.
RUNNER = """
import json
import sys
import types

sys.modules['pyspark'] = None
sys.modules['delta'] = None

if sys.argv[1] == 'fabric':
    workspace = '11111111-1111-1111-1111-111111111111'
    artifact = {
        'displayName': 'storage',
        'id': '22222222-2222-2222-2222-222222222222',
        'workspaceId': workspace,
        'properties': {'defaultSchema': 'dbo', 'abfsPath': f'abfss://{workspace}@onelake.dfs.fabric.microsoft.com/lh'},
    }
    fake = types.ModuleType('notebookutils')
    fake.runtime = types.SimpleNamespace(
        context={
            'currentWorkspaceId': workspace,
            'currentWorkspaceName': 'ws',
            'currentNotebookName': 'walkthrough-python',
            'defaultLakehouseName': 'storage',
        }
    )
    fake.lakehouse = types.SimpleNamespace(
        getWithProperties=lambda *args: artifact, get=lambda *args: artifact, list=lambda *args: [artifact]
    )
    fake.credentials = types.SimpleNamespace(getToken=lambda audience: 'token')
    fake.notebook = types.SimpleNamespace(exit=lambda value: print('EXIT ' + value))
    sys.modules['notebookutils'] = fake

    from fabric_utils.utils import _fabric_rest

    def list_pages(self, url, collection, params):
        return [{'name': 'dbo'}] if collection == 'schemas' else [{'name': 'orders'}, {'name': 'customers'}]

    _fabric_rest.OneLakeTableClient.list_pages = list_pages

namespace = {'__name__': '__main__'}
for source in json.loads(sys.stdin.read()):
    exec(compile(source, 'walkthrough-python.ipynb', 'exec'), namespace)
print('REPORT ' + namespace['report'].to_json())
"""


def _notebook() -> dict:
    return json.loads(NOTEBOOK.read_text(encoding='utf-8'))


def _code_cells() -> list[str]:
    return [''.join(cell['source']) for cell in _notebook()['cells'] if cell['cell_type'] == 'code']


def _run(mode: str, cells: list[str], tmp_path: Path) -> dict[str, str]:
    """Execute *cells* in a child process and return its marked output lines, keyed by marker."""
    completed = subprocess.run(
        [sys.executable, '-c', RUNNER, mode],
        input=json.dumps(cells),
        capture_output=True,
        text=True,
        encoding='utf-8',
        cwd=tmp_path,
        env={**os.environ, 'PYTHONPATH': str(ROOT / 'src'), 'PYTHONUTF8': '1', 'NO_COLOR': '1'},
        check=False,
    )
    assert completed.returncode == 0, completed.stderr[-4000:]
    marked = (line.split(' ', 1) for line in completed.stdout.splitlines() if line.startswith(('REPORT ', 'EXIT ')))
    return dict(marked)


def test_the_notebook_declares_the_python_kernel():
    """The deploy scripts keep this metadata, so Fabric opens the notebook without Spark and without an Environment."""
    metadata = _notebook()['metadata']

    assert metadata['kernel_info'] == {'name': 'jupyter', 'jupyter_kernel_name': 'python3.12'}
    assert metadata['kernelspec']['name'] == 'jupyter'
    assert metadata['microsoft'] == {'language': 'python', 'language_group': 'jupyter_python'}


def test_the_install_cell_comes_first_and_is_the_only_magic():
    cells = _code_cells()

    assert cells[0].startswith(FABRIC_ONLY)
    assert '%pip install' in cells[0]
    assert not [source for source in cells[1:] if any(line.lstrip().startswith('%') for line in source.splitlines())]


def test_the_walkthrough_runs_without_pyspark(tmp_path):
    cells = [source for source in _code_cells() if not source.startswith(FABRIC_ONLY)]

    report = json.loads(_run('local', cells, tmp_path)['REPORT'])

    assert report['success'] is True
    assert report['extras']['sparkInstalled'] is False
    assert report['extras']['directChecked'] is False
    assert report['extras']['python'].startswith(f'{sys.version_info.major}.{sys.version_info.minor}.')


def test_the_fabric_cells_run_against_a_fake_notebookutils(tmp_path):
    """Regression guard for the cells that only Fabric can run: a renamed attribute fails here, not in a workspace."""
    cells = _code_cells()[1:]  # every cell but the %pip install
    assert sum(source.startswith(FABRIC_ONLY) for source in cells) >= 4
    assert 'exit_base64' in cells[-1]

    output = _run('fabric', cells, tmp_path)

    exit_value = json.loads(base64.b64decode(output['EXIT']))
    assert exit_value['success'] is True
    assert exit_value == json.loads(output['REPORT'])

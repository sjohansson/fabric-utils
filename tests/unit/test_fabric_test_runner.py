"""Cleanup behavior for the in-Fabric test runner."""

from __future__ import annotations

import runpy
import sys
from pathlib import Path
from types import SimpleNamespace

_TESTS_DIR = Path(__file__).resolve().parents[1]
# The repository keeps the runner in tests/; fabric_utils_tests.zip puts it at the archive root, next to tests/.
_RUNNER_CANDIDATES = (_TESTS_DIR / '_fabric_test_runner.py', _TESTS_DIR.parent / '_fabric_test_runner.py')


def _runner() -> Path:
    for path in _RUNNER_CANDIDATES:
        if path.is_file():
            return path
    raise FileNotFoundError(f'_fabric_test_runner.py not found at any of {[str(p) for p in _RUNNER_CANDIDATES]}')


def test_cleanup_test_modules_removes_extracted_modules_and_inserted_path(tmp_path, monkeypatch):
    cleanup_test_modules = runpy.run_path(str(_runner()))['_cleanup_test_modules']
    extraction_dir = tmp_path / 'extracted'
    parent = str(extraction_dir)
    extracted_module = 'fake_extracted_test_module'
    external_module = 'fake_external_test_module'
    monkeypatch.setattr(sys, 'path', [parent])
    monkeypatch.setitem(sys.modules, extracted_module, SimpleNamespace(__file__=str(extraction_dir / 'test.py')))
    monkeypatch.setitem(sys.modules, external_module, SimpleNamespace(__file__=str(tmp_path / 'external.py')))

    cleanup_test_modules(extraction_dir, parent, inserted=True)

    assert parent not in sys.path
    assert extracted_module not in sys.modules
    assert external_module in sys.modules

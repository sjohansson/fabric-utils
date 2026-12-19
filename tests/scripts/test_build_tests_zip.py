from __future__ import annotations

import zipfile
from pathlib import Path

import build_tests_zip as btz
import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]


def _fake_repo(root: Path) -> Path:
    tests = root / 'tests'
    (tests / 'unit').mkdir(parents=True)
    (tests / 'scripts').mkdir()
    (tests / 'unit' / '__pycache__').mkdir()
    (tests / 'conftest.py').write_text('# conftest\n')
    (tests / '_fabric_test_runner.py').write_text('# runner\n')
    (tests / 'unit' / 'test_a.py').write_text('def test_a():\n    pass\n')
    (tests / 'unit' / 'test_a.pyc').write_bytes(b'\x00')
    (tests / 'unit' / '__pycache__' / 'junk.pyc').write_bytes(b'\x00')
    (tests / 'scripts' / 'test_scripts_only.py').write_text('# excluded\n')
    return root


def test_build_layout_and_exclusions(tmp_path):
    root = _fake_repo(tmp_path / 'repo')
    out = btz.build_tests_zip(root, tmp_path / 'dist' / 'fabric_utils_tests.zip')
    with zipfile.ZipFile(out) as zf:
        names = sorted(zf.namelist())
    assert names == ['_fabric_test_runner.py', 'tests/conftest.py', 'tests/unit/test_a.py']


def test_missing_runner_raises(tmp_path):
    root = _fake_repo(tmp_path / 'repo')
    (root / 'tests' / '_fabric_test_runner.py').unlink()
    with pytest.raises(FileNotFoundError):
        btz.build_tests_zip(root, tmp_path / 'out.zip')


def test_no_tests_raises(tmp_path):
    root = _fake_repo(tmp_path / 'repo')
    (root / 'tests' / 'unit' / 'test_a.py').unlink()
    with pytest.raises(RuntimeError, match='no tests/unit/test_'):
        btz.build_tests_zip(root, tmp_path / 'out.zip')


def test_cli_returns_nonzero_on_error(tmp_path, capsys):
    assert btz.main(['--root', str(tmp_path), '--output', str(tmp_path / 'x.zip')]) == 1
    assert 'error:' in capsys.readouterr().err


def test_real_repository_builds(tmp_path):
    out = btz.build_tests_zip(REPO_ROOT, tmp_path / 'fabric_utils_tests.zip')
    with zipfile.ZipFile(out) as zf:
        names = set(zf.namelist())
    assert '_fabric_test_runner.py' in names
    assert 'tests/conftest.py' in names
    assert not any(n.startswith('tests/scripts/') for n in names)
    assert not any('__pycache__' in n for n in names)

"""Build ``fabric_utils_tests.zip`` for the in-Fabric test runner.

Layout of the archive::

    _fabric_test_runner.py      # runner module, imported by reference-notebooks/test-setup.ipynb
    tests/conftest.py           # pytest configuration (reuses the notebook Spark session in Fabric)
    tests/unit/test_*.py        # the unit test suite

``tests/scripts`` (tests for the delivery scripts) is excluded because it needs the
``scripts/`` directory, which is not shipped to Fabric. Caches and byte-code are skipped.

Usage::

    python scripts/build_tests_zip.py                       # -> dist/fabric_utils_tests.zip
    python scripts/build_tests_zip.py --output /tmp/t.zip --root /path/to/repo
"""

from __future__ import annotations

import argparse
import sys
import zipfile
from pathlib import Path

__all__ = ['build_tests_zip', 'main']

RUNNER_NAME = '_fabric_test_runner.py'
EXCLUDED_DIRS = frozenset({'__pycache__', '.pytest_cache', '.ruff_cache', '.mypy_cache', 'scripts'})
EXCLUDED_SUFFIXES = frozenset({'.pyc', '.pyo'})
REQUIRED_MEMBERS = ('tests/conftest.py', RUNNER_NAME)


def _iter_test_files(tests_dir: Path):
    for path in sorted(tests_dir.rglob('*')):
        if not path.is_file():
            continue
        rel = path.relative_to(tests_dir)
        if any(part in EXCLUDED_DIRS for part in rel.parts[:-1]):
            continue
        if path.suffix in EXCLUDED_SUFFIXES or path.name == RUNNER_NAME:
            continue
        yield path, rel


def build_tests_zip(root: Path, output: Path) -> Path:
    """Create the tests archive from *root* (the repository) at *output* and validate it.

    Returns the path to the archive. Raises ``FileNotFoundError`` when the tests
    directory or runner are missing and ``RuntimeError`` when the archive does not
    contain the required members.
    """
    tests_dir = root / 'tests'
    runner = tests_dir / RUNNER_NAME
    if not tests_dir.is_dir():
        raise FileNotFoundError(f'tests directory not found: {tests_dir}')
    if not runner.is_file():
        raise FileNotFoundError(f'runner not found: {runner}')

    output.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with zipfile.ZipFile(output, 'w', compression=zipfile.ZIP_DEFLATED) as zf:
        zf.write(runner, RUNNER_NAME)
        for path, rel in _iter_test_files(tests_dir):
            zf.write(path, 'tests/' + rel.as_posix())
            count += 1

    with zipfile.ZipFile(output) as zf:
        names = set(zf.namelist())
    missing = [m for m in REQUIRED_MEMBERS if m not in names]
    if missing:
        raise RuntimeError(f'{output} is missing required members: {missing}')
    if not any(n.startswith('tests/unit/test_') for n in names):
        raise RuntimeError(f'{output} contains no tests/unit/test_*.py files')
    print(f'[build_tests_zip] wrote {output} ({count + 1} files)')
    return output


def main(argv: list[str] | None = None) -> int:
    """CLI entry point; returns the process exit code."""
    parser = argparse.ArgumentParser(description='Build fabric_utils_tests.zip for the in-Fabric test runner.')
    parser.add_argument('--root', type=Path, default=Path(__file__).resolve().parent.parent, help='repository root')
    parser.add_argument(
        '--output', type=Path, default=None, help='archive path (default: <root>/dist/fabric_utils_tests.zip)'
    )
    args = parser.parse_args(argv)
    output = args.output or (args.root / 'dist' / 'fabric_utils_tests.zip')
    try:
        build_tests_zip(args.root, output)
    except (FileNotFoundError, RuntimeError) as exc:
        print(f'error: {exc}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())

"""Subprocess tests for Spark availability gating."""

from __future__ import annotations

import importlib.util
import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


def _run_spark_test(*, require_spark: bool) -> subprocess.CompletedProcess[str]:
    env = {
        **os.environ,
        'FABRIC_UTILS_SIMULATE_NO_SPARK': '1',
    }
    if require_spark:
        env['FABRIC_UTILS_REQUIRE_SPARK'] = '1'
    else:
        env.pop('FABRIC_UTILS_REQUIRE_SPARK', None)
    return subprocess.run(
        [
            sys.executable,
            '-m',
            'pytest',
            'tests/unit/test_spark_autorun.py',
            '-q',
            '-p',
            'no:cacheprovider',
            '-o',
            'addopts=',
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        env=env,
    )


def test_required_spark_unavailable_fails():
    result = _run_spark_test(require_spark=True)

    assert result.returncode != 0
    assert 'Spark required' in result.stdout


def test_optional_spark_unavailable_skips():
    result = _run_spark_test(require_spark=False)

    assert result.returncode == 0
    assert 'skipped' in result.stdout


def test_markers_registered_without_repository_pyproject():
    env = {key: value for key, value in os.environ.items() if not key.startswith('FABRIC_UTILS_')}
    result = subprocess.run(
        [
            sys.executable,
            '-m',
            'pytest',
            '--collect-only',
            '-c',
            os.devnull,
            '--strict-markers',
            '-p',
            'no:cacheprovider',
            'tests/unit/test_spark_autorun.py',
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        env=env,
    )

    assert 'PytestUnknownMarkWarning' not in result.stdout
    assert 'PytestUnknownMarkWarning' not in result.stderr


def _load_conftest():
    spec = importlib.util.spec_from_file_location('_fu_root_conftest', ROOT / 'tests' / 'conftest.py')
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize(
    ('output', 'expected'),
    [
        ('openjdk version "21.0.13.0.2" 2026-10-22 LTS', 21),
        ('openjdk version "17.0.9" 2023-10-17', 17),
        ('openjdk version "11.0.21" 2023-10-17', 11),
        ('java version "1.8.0_392"', 8),
        ('openjdk version "22" 2024-03-19', 22),
        ('no version here', None),
    ],
)
def test_parse_java_major(output: str, expected: int | None) -> None:
    assert _load_conftest().parse_java_major(output) == expected


def test_deselected_spark_tests_are_not_reported_as_executed():
    """Regression: ``-m "not spark"`` used to print the "executed" line whenever Spark could start."""
    env = {key: value for key, value in os.environ.items() if not key.startswith('FABRIC_UTILS_')}
    result = subprocess.run(
        [
            sys.executable,
            '-m',
            'pytest',
            'tests/unit/test_spark_autorun.py',
            '-q',
            '-p',
            'no:cacheprovider',
            '-o',
            'addopts=',
            '-m',
            'not spark',
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        env=env,
    )

    assert 'tests executed against a live session' not in result.stdout
    assert 'Spark-marked tests NOT executed' in result.stdout

"""Test configuration for fabric_utils.

Pytest auto-discovers this conftest for tests under the same or child directories.
The ``pythonpath`` setting in pyproject.toml handles ``src/`` being importable.

Markers
-------
``spark``
    Needs PySpark 4.1 + delta-spark 4.2 and a reachable Java 21 JVM (the Runtime 2.0 JVM;
    CI uses Temurin 21). On the
    host these tests are skipped unless that is true; set
    ``FABRIC_UTILS_REQUIRE_SPARK=1`` (CI does) to turn the skip into a failure
    so a missing JVM can never silently hide the Spark suite. The
    ``FABRIC_UTILS_SIMULATE_NO_SPARK`` variable is test-only. On Windows a
    ``HADOOP_HOME`` with ``winutils.exe`` is required; use WSL instead.
``fabric``
    Needs the real Fabric runtime (``notebookutils``). Always skipped locally.

Inside a Fabric notebook the ``spark_session`` fixture reuses the notebook's
session and never stops it.
"""

from __future__ import annotations

import importlib
import os
import re
import shutil
import subprocess
import sys
import tempfile

import pytest

_REQUIRE_SPARK = os.environ.get('FABRIC_UTILS_REQUIRE_SPARK', '').lower() in {'1', 'true', 'yes'}
_SIMULATE_NO_SPARK = os.environ.get('FABRIC_UTILS_SIMULATE_NO_SPARK', '').lower() in {'1', 'true', 'yes'}


def _fabric_available() -> bool:
    """Return True if running inside a real Microsoft Fabric runtime.

    Detects the real ``notebookutils`` module (injected by the Fabric Spark
    runtime) vs. the local stub bundled in ``fabric_utils.utils``.
    """
    mod = sys.modules.get('notebookutils')
    if mod is None:
        try:
            mod = importlib.import_module('notebookutils')
        except ImportError:
            return False
    from fabric_utils.utils._notebookutils_stub import is_stub

    return not is_stub(mod)


def _spark_unavailable_reason() -> str | None:
    """Return why a local Spark session cannot be created, or ``None`` if it can."""
    if _SIMULATE_NO_SPARK:
        return 'simulated by FABRIC_UTILS_SIMULATE_NO_SPARK'
    if _fabric_available():
        return None
    try:
        from delta.tables import DeltaTable  # noqa: F401
        from pyspark.sql import SparkSession  # noqa: F401
    except Exception as exc:  # any import failure means no Spark
        return f'PySpark/Delta not importable ({exc})'
    java = _java_executable()
    if java is None:
        return 'no JVM found (java not on PATH and JAVA_HOME unset)'
    major = _java_major_version(java)
    if major is not None and major < _MIN_JAVA_MAJOR:
        return f'Java {major} found at {java}; Spark 4.1 needs Java {_MIN_JAVA_MAJOR} or newer (Runtime 2.0 uses 21)'
    if os.name == 'nt' and not os.environ.get('HADOOP_HOME'):
        return 'Windows needs HADOOP_HOME/winutils.exe for local Spark; run the Spark suite under WSL or CI'
    return None


_MIN_JAVA_MAJOR = 17


def _java_executable() -> str | None:
    """Return the ``java`` that PySpark would launch: ``$JAVA_HOME/bin/java`` first, then ``PATH``."""
    java_home = os.environ.get('JAVA_HOME')
    if java_home:
        candidate = os.path.join(java_home, 'bin', 'java.exe' if os.name == 'nt' else 'java')
        if os.path.isfile(candidate):
            return candidate
    return shutil.which('java')


def parse_java_major(version_output: str) -> int | None:
    """Return the major version from ``java -version`` output (``1.8.0_x`` is 8), or ``None`` if not found."""
    match = re.search(r'(?:version "|(?:openjdk|java) )(\d+)(?:\.(\d+))?', version_output)
    if match is None:
        return None
    major = int(match.group(1))
    if major == 1 and match.group(2) is not None:
        return int(match.group(2))
    return major


def _java_major_version(java: str) -> int | None:
    """Run ``java -version`` and return its major version; ``None`` when it cannot be determined."""
    try:
        completed = subprocess.run([java, '-version'], capture_output=True, text=True, timeout=30, check=False)
    except (OSError, subprocess.SubprocessError):
        return None
    return parse_java_major(completed.stderr + completed.stdout)


_HAVE_FABRIC = _fabric_available()
_SPARK_UNAVAILABLE = _spark_unavailable_reason()
_spark_tests_executed = 0


def pytest_configure(config):
    """Register project markers when the in-Fabric runner has no pyproject.toml."""
    config.addinivalue_line('markers', 'spark: marks tests that require a local PySpark + Delta session (needs a JVM)')
    config.addinivalue_line('markers', 'fabric: marks tests that require the Fabric runtime (notebookutils)')


def pytest_collection_modifyitems(config, items):
    """Skip marker-gated tests whose runtime is unavailable unless Spark is required."""
    if _SPARK_UNAVAILABLE is not None and not _REQUIRE_SPARK:
        marker = pytest.mark.skip(reason=f'Spark unavailable: {_SPARK_UNAVAILABLE}')
        for item in items:
            if 'spark' in item.keywords:
                item.add_marker(marker)

    if not _HAVE_FABRIC:
        skip_fabric = pytest.mark.skip(reason='Fabric runtime not available (run in Fabric notebook)')
        for item in items:
            if 'fabric' in item.keywords:
                item.add_marker(skip_fabric)


def pytest_runtest_setup(item):
    """Fail Spark-marked tests outright when Spark is required but unavailable."""
    if _SPARK_UNAVAILABLE is not None and _REQUIRE_SPARK and 'spark' in item.keywords:
        pytest.fail(
            f'Spark required (FABRIC_UTILS_REQUIRE_SPARK=1) but unavailable: {_SPARK_UNAVAILABLE}',
            pytrace=False,
        )


def pytest_runtest_logreport(report):
    """Count Spark-marked tests whose call phase ran (passed or failed, not skipped)."""
    global _spark_tests_executed
    if report.when == 'call' and not report.skipped and 'spark' in report.keywords:
        _spark_tests_executed += 1


def pytest_terminal_summary(terminalreporter, exitstatus, config):
    """State plainly how many Spark-marked tests ran, so CI logs are unambiguous."""
    if _spark_tests_executed > 0:
        terminalreporter.write_line(
            f'[fabric-utils] {_spark_tests_executed} Spark-marked tests executed against a live session.'
        )
    elif _SPARK_UNAVAILABLE is not None:
        terminalreporter.write_line(f'[fabric-utils] Spark-marked tests NOT executed: {_SPARK_UNAVAILABLE}')
    else:
        terminalreporter.write_line(
            '[fabric-utils] Spark-marked tests NOT executed: no non-skipped call phases ran '
            '(check selection, skips and fixture setup errors)'
        )


@pytest.fixture(autouse=True)
def reset_active_metadata_config():
    """Restore the process-wide metadata config around every test."""
    from fabric_utils.metadata_conventions import set_active_config

    set_active_config(None)
    yield
    set_active_config(None)


@pytest.fixture(scope='session')
def spark_session():
    """Provide a session-scoped SparkSession with Delta Lake support.

    Locally: ``local[2]`` master, temporary warehouse directory, the project's
    ``spark_settings.apply()`` defaults, torn down after the run.

    In Fabric: the notebook's active session is reused as-is and left running.
    """
    if _SPARK_UNAVAILABLE is not None:
        if _REQUIRE_SPARK:
            pytest.fail(
                f'Spark required (FABRIC_UTILS_REQUIRE_SPARK=1) but unavailable: {_SPARK_UNAVAILABLE}',
                pytrace=False,
            )
        pytest.skip(f'Spark unavailable: {_SPARK_UNAVAILABLE}')

    from pyspark.sql import SparkSession

    if _HAVE_FABRIC:
        active = SparkSession.getActiveSession()
        if active is None:  # pragma: no cover - Fabric always has one
            pytest.skip('No active Spark session in the Fabric notebook')
        yield active
        return

    from delta import configure_spark_with_delta_pip

    warehouse_dir = tempfile.mkdtemp(prefix='spark_wh_')
    derby_dir = tempfile.mkdtemp(prefix='spark_derby_')

    builder = (
        SparkSession.builder.master('local[2]')
        .appName('fabric-utils-tests')
        .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
        .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog')
        .config('spark.sql.warehouse.dir', warehouse_dir)
        .config('spark.driver.extraJavaOptions', f'-Dderby.system.home={derby_dir}')
        .config('spark.ui.enabled', 'false')
        .config('spark.sql.shuffle.partitions', '2')
        # Match the Fabric Runtime 2.0 baseline the library targets.
        .config('spark.sql.ansi.enabled', 'false')
        .config('spark.databricks.delta.properties.defaults.enableDeletionVectors', 'true')
    )

    session = configure_spark_with_delta_pip(builder).getOrCreate()

    from fabric_utils.spark_settings import apply

    # spark.microsoft.* keys are accepted by OSS conf.set but have no effect locally
    apply(session)
    session.conf.set('spark.sql.shuffle.partitions', '2')
    yield session

    session.stop()
    shutil.rmtree(warehouse_dir, ignore_errors=True)
    shutil.rmtree(derby_dir, ignore_errors=True)

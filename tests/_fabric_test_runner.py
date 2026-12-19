"""Run the fabric-utils test suite inside a Fabric notebook and report the outcome.

This module is shipped at the root of ``fabric_utils_tests.zip`` (built by
``scripts/build_tests_zip.py``) next to the ``tests/`` package. The
``reference-notebooks/test-setup.ipynb`` notebook extracts the archive on the
driver and imports this file; ``test-runner.ipynb`` then calls :func:`run`,
:func:`publish_to_lakehouse` and exits with a ``NotebookResultContract``.

Design notes
------------
* The notebook's SparkSession is passed in as ``spark`` and reused by
  ``tests/conftest.py`` (which detects Fabric and never stops the session).
  This module never calls ``session.stop()`` either.
* ``pytest`` runs in-process (``pytest.main``) so the extracted tests see the
  ``fabric_utils`` wheel installed in the attached Environment.
* Results are written as JUnit XML, a JSON document and a Markdown summary
  table; :func:`publish_to_lakehouse` copies them to the lakehouse Files area.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import shutil
import sys
import time
import warnings
import xml.etree.ElementTree as ET
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

__all__ = ['TestReport', 'publish_to_lakehouse', 'run']

DEFAULT_LAKEHOUSE_RESULTS_DIR = '/lakehouse/default/Files/test-results'


@dataclass
class TestReport:
    """Structured result of a Fabric test run."""

    success: bool
    total: int = 0
    passed: int = 0
    failed: int = 0
    skipped: int = 0
    errors: int = 0
    duration_sec: float = 0.0
    exit_code: int = 0
    version: str = ''
    expected_version: str | None = None
    spark_version: str = ''
    environment: str = 'fabric'
    timestamp: str = ''
    output_dir: str = ''
    junit_xml_path: str = ''
    summary_path: str = ''
    results_json_path: str = ''
    published_dir: str = ''
    summary_md: str = ''
    failures: list[dict[str, str]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Serialise to a plain dictionary."""
        return asdict(self)

    def to_json(self) -> str:
        """Serialise to an indented JSON string."""
        return json.dumps(self.to_dict(), indent=2)

    @property
    def error(self) -> str | None:
        """Human-readable failure description, or ``None`` when the run passed."""
        if self.success:
            return None
        parts: list[str] = []
        if self.expected_version and self.version != self.expected_version:
            parts.append(f'installed fabric_utils {self.version} != expected {self.expected_version}')
        if self.failed or self.errors:
            parts.append(f'{self.failed} failed, {self.errors} errors out of {self.total} tests')
        if self.failures:
            parts.append('first failures: ' + '; '.join(f['test'] for f in self.failures[:5]))
        if not parts:
            parts.append(f'pytest exit code {self.exit_code}')
        return ' | '.join(parts)

    def to_contract_dict(self) -> dict[str, Any]:
        """Return a ``NotebookResultContract``-compatible payload.

        ``counts`` maps onto ``NotebookRowCounts`` fields (``input`` = tests collected,
        ``inserted`` = passed, ``rejected`` = failed + errors, ``discarded`` = skipped).
        """
        return {
            'success': self.success,
            'counts': {
                'input': self.total,
                'inserted': self.passed,
                'rejected': self.failed + self.errors,
                'discarded': self.skipped,
            },
            'error': self.error,
            'extras': {
                'fabricUtilsVersion': self.version,
                'expectedVersion': self.expected_version,
                'sparkVersion': self.spark_version,
                'environment': self.environment,
                'timestamp': self.timestamp,
                'durationSec': self.duration_sec,
                'resultsPath': self.published_dir or self.output_dir,
                'failures': self.failures[:20],
            },
        }


def _parse_junit_xml(xml_path: str) -> dict[str, Any]:
    """Extract counts and failure details from JUnit XML."""
    root = ET.parse(xml_path).getroot()
    suites = list(root) if root.tag == 'testsuites' else [root]

    total = failed = skipped = errors = 0
    duration = 0.0
    failures: list[dict[str, str]] = []
    for suite in suites:
        total += int(suite.get('tests', 0))
        failed += int(suite.get('failures', 0))
        skipped += int(suite.get('skipped', 0))
        errors += int(suite.get('errors', 0))
        duration += float(suite.get('time', 0))
        for tc in suite.iter('testcase'):
            el = tc.find('failure')
            if el is None:
                el = tc.find('error')
            if el is not None:
                failures.append(
                    {
                        'test': f'{tc.get("classname", "")}.{tc.get("name", "")}',
                        'message': (el.get('message') or (el.text or '').strip())[:500],
                    }
                )
    return {
        'total': total,
        'passed': total - failed - skipped - errors,
        'failed': failed,
        'skipped': skipped,
        'errors': errors,
        'duration_sec': round(duration, 3),
        'failures': failures,
    }


def _summary_table(report: TestReport) -> str:
    """Build the Markdown summary (a status line plus a results table)."""
    status = 'PASSED' if report.success else 'FAILED'
    lines = [
        f'# fabric-utils test run - {status}',
        '',
        f'- Library version: `{report.version}`'
        + (f' (expected `{report.expected_version}`)' if report.expected_version else ''),
        f'- Spark version: `{report.spark_version or "n/a"}`',
        f'- Environment: `{report.environment}`',
        f'- Timestamp (UTC): `{report.timestamp}`',
        f'- Duration: {report.duration_sec:.1f}s',
        '',
        '| Metric | Count |',
        '| --- | --- |',
        f'| Total | {report.total} |',
        f'| Passed | {report.passed} |',
        f'| Failed | {report.failed} |',
        f'| Errors | {report.errors} |',
        f'| Skipped | {report.skipped} |',
    ]
    if report.failures:
        lines += ['', '## Failures', '', '| Test | Message |', '| --- | --- |']
        for f in report.failures[:50]:
            message = f['message'].replace('|', '\\|').replace('\n', ' ')
            lines.append(f'| `{f["test"]}` | {message} |')
    if report.error and not report.failures:
        lines += ['', f'Error: {report.error}']
    return '\n'.join(lines) + '\n'


def _library_version() -> str:
    try:
        import fabric_utils

        return str(getattr(fabric_utils, '__version__', 'unknown'))
    except ImportError:
        return 'not-installed'


def _spark_version(spark: SparkSession | None) -> str:
    if spark is None:
        return ''
    try:
        from pyspark.sql import SparkSession

        active = SparkSession.getActiveSession()
        if active is not None and active is not spark:
            warnings.warn(
                'The SparkSession passed to run() is not the active session; tests use the active one.',
                stacklevel=3,
            )
        return str(spark.version)
    except Exception:  # pragma: no cover - defensive, Spark internals vary
        return ''


def _cleanup_test_modules(extraction_dir: Path, parent: str, *, inserted: bool) -> None:
    """Remove extracted test modules and the import path added for a run."""
    if inserted and parent in sys.path:
        sys.path.remove(parent)

    root = extraction_dir.resolve()
    for name, module in tuple(sys.modules.items()):
        module_file = getattr(module, '__file__', None)
        if module_file is None:
            continue
        try:
            Path(module_file).resolve().relative_to(root)
        except (OSError, RuntimeError, ValueError):
            continue
        del sys.modules[name]


def run(
    tests_dir: str,
    *,
    spark: SparkSession | None = None,
    output_dir: str | None = None,
    version: str | None = None,
    expected_version: str | None = None,
    environment: str = 'fabric',
    extra_pytest_args: list[str] | None = None,
) -> TestReport:
    """Execute the test suite with ``pytest.main`` and return a :class:`TestReport`.

    Parameters
    ----------
    tests_dir
        Absolute path to the extracted ``tests/`` directory on the driver node.
    spark
        The notebook's active SparkSession. It is reused by ``tests/conftest.py`` and
        is never stopped; its version is recorded in the report.
    output_dir
        Where result files are written. Defaults to ``<tests_dir>/../test-output``.
    version
        Library version under test; auto-detected from ``fabric_utils.__version__``.
    expected_version
        When given, the run fails if the installed version differs (guards against
        a stale Environment).
    environment
        Label such as ``'dev'``, ``'test'`` or ``'prod'`` recorded in the report.
    extra_pytest_args
        Additional ``pytest`` CLI arguments (for example ``['-k', 'patterns']``).
    """
    import pytest

    timestamp = dt.datetime.now(dt.UTC).strftime('%Y%m%dT%H%M%SZ')
    resolved_version = version or _library_version()
    spark_version = _spark_version(spark)

    tests_path = Path(tests_dir).resolve()
    if not tests_path.is_dir():
        raise FileNotFoundError(f'tests directory not found: {tests_path}')
    out = Path(output_dir) if output_dir else tests_path.parent / 'test-output'
    out.mkdir(parents=True, exist_ok=True)

    # pytest discovers tests/conftest.py relative to the rootdir; make the parent importable.
    parent = str(tests_path.parent)
    inserted = parent not in sys.path
    if inserted:
        sys.path.insert(0, parent)

    junit_xml = out / 'results.xml'
    args = [
        str(tests_path),
        f'--rootdir={parent}',
        f'--junitxml={junit_xml}',
        '-q',
        '--tb=short',
        '-p',
        'no:cacheprovider',
        '-W',
        'ignore::pytest.PytestRemovedIn10Warning',
        '--ignore',
        str(tests_path / 'scripts'),
    ]
    if extra_pytest_args:
        args.extend(extra_pytest_args)

    start = time.monotonic()
    try:
        exit_code = int(pytest.main(args))
    finally:
        _cleanup_test_modules(tests_path.parent, parent, inserted=inserted)
    elapsed = round(time.monotonic() - start, 3)

    report = TestReport(
        success=exit_code == 0,
        exit_code=exit_code,
        version=resolved_version,
        expected_version=expected_version,
        spark_version=spark_version,
        environment=environment,
        timestamp=timestamp,
        duration_sec=elapsed,
        output_dir=str(out),
        junit_xml_path=str(junit_xml),
    )
    if junit_xml.is_file():
        parsed = _parse_junit_xml(str(junit_xml))
        report.total = parsed['total']
        report.passed = parsed['passed']
        report.failed = parsed['failed']
        report.skipped = parsed['skipped']
        report.errors = parsed['errors']
        report.duration_sec = parsed['duration_sec'] or elapsed
        report.failures = parsed['failures']
    if expected_version and resolved_version != expected_version:
        report.success = False

    report.summary_md = _summary_table(report)
    summary = out / 'summary.md'
    summary.write_text(report.summary_md, encoding='utf-8')
    report.summary_path = str(summary)
    results_json = out / 'results.json'
    results_json.write_text(report.to_json(), encoding='utf-8')
    report.results_json_path = str(results_json)
    return report


def publish_to_lakehouse(report: TestReport, lakehouse_dir: str = DEFAULT_LAKEHOUSE_RESULTS_DIR) -> str:
    """Copy the result files to ``<lakehouse_dir>/<version>/<timestamp>/`` and return that path.

    *lakehouse_dir* is a mounted Files path such as ``/lakehouse/default/Files/test-results``.
    The directory ``<lakehouse_dir>/latest/`` is refreshed with the same files so a
    dashboard can point at a stable location.
    """
    dest = Path(lakehouse_dir) / report.version / report.timestamp
    latest = Path(lakehouse_dir) / 'latest'
    for target in (dest, latest):
        target.mkdir(parents=True, exist_ok=True)
        for src in (report.junit_xml_path, report.summary_path, report.results_json_path):
            if src and os.path.isfile(src):
                shutil.copy2(src, target / Path(src).name)
    report.published_dir = str(dest)
    (dest / 'results.json').write_text(report.to_json(), encoding='utf-8')
    (latest / 'results.json').write_text(report.to_json(), encoding='utf-8')
    return str(dest)

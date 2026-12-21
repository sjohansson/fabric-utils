"""nox sessions for fabric-utils.

Sessions run in the *current* interpreter (``venv_backend='none'``), which is the project
environment that uv manages: ``uv sync`` once, then ``uv run nox -s <session>``. This keeps the
heavy pyspark/delta install out of per-session virtualenvs and every tool on its uv.lock version.

    uv run nox -l                 list sessions
    uv run nox                    lint + typecheck + tests (the default gates)
    uv run nox -s tests_spark     full suite including Spark tests (needs Java 21, Linux/WSL/macOS)
    uv run nox -s build           wheel + tests ZIP into dist/
    uv run nox -s deploy_env -- deploy --workspace-id ... --environment-id ... --wheel dist/x.whl
    uv run --group deploy nox -s deploy_workspace -- --workspace NAME --capacity CAPACITY
"""

from __future__ import annotations

import os
import shutil
import sys
from pathlib import Path

import nox

nox.options.default_venv_backend = 'none'
nox.options.sessions = ['lint', 'typecheck', 'tests']

ROOT = Path(__file__).parent
DIST = ROOT / 'dist'
LINT_PATHS = ('src', 'tests', 'scripts', 'noxfile.py')
SPARK_HELP = """
Spark-marked tests need PySpark 4.1 + Delta 4.2 on a JVM (Java 21) and cannot run natively on
Windows without HADOOP_HOME/winutils. Run them under Linux, macOS or WSL instead, e.g.:

    # inside WSL (Ubuntu) with Temurin/OpenJDK 21 and uv
    export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
    FABRIC_UTILS_REQUIRE_SPARK=1 uv run pytest

    # or from Windows, delegating to a WSL helper script (see scripts/spark-test.sh)
    MSYS_NO_PATHCONV=1 wsl -d Ubuntu -- bash /mnt/<drive>/<path-to-repo>/scripts/spark-test.sh -q

CI runs the Spark suite on ubuntu-latest with actions/setup-java (Temurin 21).
"""


def _python(session: nox.Session, *args: str, env: dict[str, str] | None = None) -> None:
    """Run ``python -m <args>`` with the interpreter that is running nox."""
    session.run(sys.executable, '-m', *args, env=env)


@nox.session
def lint(session: nox.Session) -> None:
    """Ruff lint + format check on src, tests, scripts and noxfile.py."""
    _python(session, 'ruff', 'check', *LINT_PATHS)
    _python(session, 'ruff', 'format', '--check', *LINT_PATHS)


@nox.session
def format(session: nox.Session) -> None:
    """Apply ruff formatting and auto-fixable lint rules."""
    _python(session, 'ruff', 'format', *LINT_PATHS)
    _python(session, 'ruff', 'check', '--fix', *LINT_PATHS)


@nox.session
def typecheck(session: nox.Session) -> None:
    """Ty over src/, scripts/ and noxfile.py (paths and configuration in pyproject.toml)."""
    _python(session, 'ty', 'check')


@nox.session
def tests(session: nox.Session) -> None:
    """Unit tests that do not need a JVM (Spark/Fabric-marked tests are deselected)."""
    _python(session, 'pytest', '-m', 'not spark and not fabric', *session.posargs)


@nox.session
def tests_spark(session: nox.Session) -> None:
    """Full suite including Spark tests; fails loudly when Spark cannot start."""
    if os.name == 'nt' and not os.environ.get('HADOOP_HOME'):
        session.log(SPARK_HELP)
        session.error('Spark tests cannot run natively on Windows; see the instructions above.')
    if not shutil.which('java') and not os.environ.get('JAVA_HOME'):
        session.log(SPARK_HELP)
        session.error('No JVM found (java not on PATH and JAVA_HOME unset).')
    _python(session, 'pytest', *session.posargs, env={'FABRIC_UTILS_REQUIRE_SPARK': '1'})


@nox.session
def build(session: nox.Session) -> None:
    """Build the wheel and fabric_utils_tests.zip into dist/.

    Pass ``-- --version X.Y.Z`` to force the wheel version (sets SETUPTOOLS_SCM_PRETEND_VERSION).
    """
    env: dict[str, str] = {}
    args = list(session.posargs)
    if '--version' in args:
        env['SETUPTOOLS_SCM_PRETEND_VERSION'] = args[args.index('--version') + 1]
    if DIST.exists():
        shutil.rmtree(DIST)
    session.run('uv', 'build', '--wheel', '--out-dir', str(DIST), env=env, external=True)
    session.run(sys.executable, 'scripts/build_tests_zip.py', '--output', str(DIST / 'fabric_utils_tests.zip'))
    for path in sorted(DIST.iterdir()):
        session.log(f'{path.name}  ({path.stat().st_size} bytes)')


@nox.session
def deploy_env(session: nox.Session) -> None:
    """Deploy to a Fabric Environment: ``nox -s deploy_env -- deploy --workspace-id ... --wheel ...``.

    Uses --token-from-github-oidc in CI; locally pass --token, set FABRIC_TOKEN, or use
    --refresh-token-with-az. See scripts/deploy_environment.py --help.
    """
    if not session.posargs:
        session.error(
            'pass arguments after "--", e.g. -- deploy --workspace-id WS --environment-id ENV --wheel dist/x.whl'
        )
    session.run(sys.executable, 'scripts/deploy_environment.py', *session.posargs)


@nox.session
def deploy_workspace(session: nox.Session) -> None:
    """Set up a Fabric workspace by hand with the Fabric CLI: ``nox -s deploy_workspace -- --workspace NAME``.

    Creates the workspace, lakehouse and Environment when missing, then uploads the wheel and tests ZIP from
    dist/ and imports the reference notebooks. Needs the deploy group (``uv sync --group deploy``)
    and ``fab auth login``. See scripts/deploy_workspace.py --help.
    """
    if not session.posargs:
        session.error('pass arguments after "--", e.g. -- --workspace fabric-utils-dev --capacity mycapacity')
    session.run(sys.executable, 'scripts/deploy_workspace.py', *session.posargs)


@nox.session
def changelog_check(session: nox.Session) -> None:
    """Verify CHANGELOG.md has a non-empty [Unreleased] section (``-- --allow-empty`` to warn only)."""
    session.run(sys.executable, 'scripts/changelog_section.py', 'check-unreleased', *session.posargs)

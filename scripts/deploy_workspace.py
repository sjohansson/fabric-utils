"""Stand up a Fabric workspace for fabric-utils by hand, using the Fabric CLI (``fab``).

One run creates whatever is missing and refreshes the rest, so it is safe to repeat after every local build:

1. **Workspace**    ``fab mkdir <workspace>.Workspace -P capacityname=<capacity>`` (only when it does not exist)
2. **Lakehouse**    schema-enabled, the default lakehouse of every notebook
3. **Files**        ``dist/fabric_utils_tests.zip`` and the wheel to ``Files/python/`` of that lakehouse; the wheel
   is there for Python notebooks, which install it with ``%pip`` because they cannot use an Environment
4. **Environment**  ``fab import`` of a definition that holds the local wheel; the CLI publishes it and waits.
   The script then checks that the published Environment lists the wheel and runs Runtime 2.0
5. **Notebooks**    every ``reference-notebooks/*.ipynb``, attached to the lakehouse and the Environment
   (a Python notebook gets the lakehouse only)
6. **Tests**        with ``--run-tests``, runs ``test-runner`` through ``fab job run``

The wheel and the tests ZIP are the ones already in ``dist/`` (``scripts/build.ps1`` or ``nox -s build``);
nothing is built here. The Environment is owned by this script: its definition is replaced on every run, so
libraries added to it by hand are removed.

Sign in first with ``fab auth login`` (the script starts it when run from a terminal). Install the CLI with
``uv sync --group deploy`` or ``scripts/setup.ps1``. CI does not use this script: releases go through
``deploy.yml`` and ``scripts/deploy_environment.py``.

Examples::

    python scripts/deploy_workspace.py --workspace fabric-utils-dev --capacity mycapacity
    python scripts/deploy_workspace.py --workspace fabric-utils-dev --run-tests
    python scripts/deploy_workspace.py --workspace fabric-utils-dev --dry-run
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

__all__ = [
    'Fab',
    'FabError',
    'attach_notebook',
    'deploy_environment',
    'deploy_workspace',
    'ensure_lakehouse',
    'ensure_login',
    'ensure_workspace',
    'find_fab',
    'find_wheel',
    'import_notebooks',
    'main',
    'run_tests',
    'stage_environment',
    'stage_notebook',
    'upload_tests_zip',
    'upload_wheel',
    'wait_for_environment',
    'wheel_version',
]

ROOT = Path(__file__).resolve().parent.parent
DIST = ROOT / 'dist'
NOTEBOOKS = ROOT / 'reference-notebooks'
WHEEL_PREFIX = 'fabric_utils-'
TESTS_ZIP_NAME = 'fabric_utils_tests.zip'
# reference-notebooks/test-setup.ipynb reads /lakehouse/default/Files/python/fabric_utils_tests.zip, and
# walkthrough-python.ipynb installs the newest fabric_utils wheel it finds in the same folder.
TESTS_FOLDER = 'Files/python'
# kernel_info.name of a Fabric Python notebook (no Spark). Such a notebook cannot use an Environment.
PYTHON_KERNEL = 'jupyter'
TEST_NOTEBOOK = 'test-runner'
RUNTIME_VERSION = '2.0'
# Inline Create Item with definition: the wheel travels base64-encoded in a JSON body.
MAX_WHEEL_BYTES = 100 * 1024 * 1024
DEFAULT_PUBLISH_TIMEOUT_S = 45 * 60
DEFAULT_TEST_TIMEOUT_S = 60 * 60
POLL_S = 15.0
PUBLISH_FAILED = frozenset({'failed', 'cancelled'})
# Lakehouse names take letters, digits and underscores only.
LAKEHOUSE_NAME = re.compile(r'[A-Za-z][A-Za-z0-9_]*')
# '/' separates path parts and '.' + type ends one, so neither can be part of a name passed to fab.
ITEM_NAME = re.compile(r'[^/\\]+')
PLACEHOLDER_ID = '00000000-0000-0000-0000-000000000000'


class FabError(RuntimeError):
    """A ``fab`` command failed, or the workspace is not in the state the script needs."""


def _log(message: str) -> None:
    print(f'[deploy_workspace] {message}', file=sys.stderr, flush=True)


def _parse_envelope(stdout: str) -> dict[str, Any]:
    """Return the JSON object ``fab --output_format json`` printed, or ``{}`` when there is none."""
    start = stdout.find('{')
    if start < 0:
        return {}
    try:
        payload, _ = json.JSONDecoder().raw_decode(stdout[start:])
    except ValueError:
        return {}
    return payload if isinstance(payload, dict) else {}


class Fab:
    """Runs ``fab`` commands with JSON output and turns failures into ``FabError``.

    Commands that change Fabric go through ``change``; with *dry_run* they are logged and not run.
    Read-only commands always run, so a dry run still needs a signed-in CLI.
    """

    def __init__(
        self,
        exe: str,
        *,
        dry_run: bool = False,
        runner: Callable[..., Any] | None = None,
    ) -> None:
        self.exe = exe
        self.dry_run = dry_run
        self.runner = runner or subprocess.run

    def _env(self) -> dict[str, str]:
        # fab prints arrows and check marks; without UTF-8 mode they crash a cp1252 pipe on Windows.
        return {**os.environ, 'PYTHONUTF8': '1', 'PYTHONIOENCODING': 'utf-8'}

    def run(self, *args: str, stream: bool = False) -> dict[str, Any]:
        """Run a command and return the ``result`` object of its JSON output.

        With *stream* the command's progress (stderr) goes straight to the terminal.
        """
        proc = self.runner(
            [self.exe, *args, '--output_format', 'json'],
            stdout=subprocess.PIPE,
            stderr=None if stream else subprocess.PIPE,
            text=True,
            encoding='utf-8',
            errors='replace',
            env=self._env(),
            check=False,
        )
        envelope = _parse_envelope(proc.stdout or '')
        result = envelope.get('result')
        result = result if isinstance(result, dict) else {}
        if proc.returncode != 0 or envelope.get('status') == 'Failure':
            detail = result.get('message') or (proc.stderr or proc.stdout or '').strip()[-800:] or 'no output'
            code = result.get('error_code')
            raise FabError(f'fab {" ".join(args)} failed{f" [{code}]" if code else ""}: {detail}')
        return result

    def change(self, *args: str, stream: bool = False) -> dict[str, Any]:
        """Run a command that changes Fabric, or only log it in a dry run."""
        if self.dry_run:
            _log(f'dry run, not running: fab {" ".join(args)}')
            return {}
        return self.run(*args, stream=stream)

    def exists(self, path: str) -> bool:
        """Return whether a workspace, item, folder or file exists."""
        return str(self.run('exists', path).get('message') or '').strip().lower() == 'true'

    def item_id(self, path: str) -> str:
        """Return the id of a workspace or item."""
        data = self.run('get', path, '-q', 'id').get('data') or []
        if not data or not isinstance(data[0], str):
            raise FabError(f'fab get {path} -q id returned no id')
        return data[0]

    def api(self, endpoint: str, *, method: str = 'get', body: dict[str, Any] | None = None, ga: bool = False) -> Any:
        """Call a Fabric REST endpoint through ``fab api`` and return the decoded response body.

        *ga* adds ``beta=False``, which selects the GA contract of the Environment API. It is passed with
        ``-P`` because ``fab api`` drops a query string written into the endpoint.
        """
        args = ['api', '-X', method, endpoint]
        if ga:
            args += ['-P', 'beta=False']
        if body is not None:
            args += ['-i', json.dumps(body, separators=(',', ':'))]
        run = self.run if method == 'get' else self.change
        data = run(*args).get('data') or []
        response = data[0] if data and isinstance(data[0], dict) else {}
        status = int(response.get('status_code') or 200)
        if status >= 400:
            raise FabError(f'{method.upper()} {endpoint} -> HTTP {status}: {json.dumps(response.get("text"))[:800]}')
        text = response.get('text')
        return text if isinstance(text, dict | list) else {}


# ── Local inputs ───────────────────────────────────────────────────────────


def find_fab(explicit: str | None = None) -> str:
    """Return the ``fab`` executable: *explicit*, the one beside this interpreter, or the one on PATH."""
    if explicit:
        if not Path(explicit).is_file():
            raise FabError(f'--fab {explicit} does not exist')
        return explicit
    beside = Path(sys.executable).parent / ('fab.exe' if os.name == 'nt' else 'fab')
    if beside.is_file():
        return str(beside)
    found = shutil.which('fab')
    if found:
        return found
    raise FabError(
        'the Fabric CLI (fab) is not installed; run `uv sync --group deploy` or scripts/setup.ps1 '
        '(https://microsoft.github.io/fabric-cli/)'
    )


def find_wheel(dist: Path = DIST) -> Path:
    """Return the newest ``fabric_utils-*.whl`` in *dist*."""
    wheels = sorted(dist.glob(f'{WHEEL_PREFIX}*.whl'), key=lambda path: path.stat().st_mtime)
    if not wheels:
        raise FabError(f'no {WHEEL_PREFIX}*.whl in {dist}; build one with scripts/build.ps1 or `nox -s build`')
    if len(wheels) > 1:
        _log(f'{len(wheels)} wheels in {dist}; using the newest, {wheels[-1].name}')
    return wheels[-1]


def wheel_version(wheel: Path) -> str:
    """Return the version part of a wheel file name (``fabric_utils-<version>-py3-none-any.whl``)."""
    parts = wheel.name.split('-')
    if len(parts) < 5 or not wheel.name.endswith('.whl'):
        raise FabError(f'{wheel.name} is not a wheel file name')
    return parts[1]


def _check_inputs(wheel: Path, tests_zip: Path | None, notebooks: list[Path]) -> None:
    if not wheel.is_file() or wheel.suffix != '.whl':
        raise FabError(f'wheel not found: {wheel}')
    if wheel.stat().st_size > MAX_WHEEL_BYTES:
        raise FabError(f'{wheel.name} is {wheel.stat().st_size} bytes; the limit is {MAX_WHEEL_BYTES}')
    if '+' in wheel.name:
        _log(
            f'warning: {wheel.name} has a local version part (+...). scripts/build.ps1 builds a public version '
            'that tells manual uploads apart; whether Fabric accepts "+" in a library name is unverified'
        )
    if tests_zip is not None and not tests_zip.is_file():
        raise FabError(f'tests ZIP not found: {tests_zip}; build it with scripts/build.ps1 or `nox -s build`')
    if tests_zip is not None and tests_zip.stat().st_mtime < wheel.stat().st_mtime - 3600:
        _log(f'warning: {tests_zip.name} is more than an hour older than {wheel.name}; it may be from another build')
    names = [path.stem for path in notebooks]
    duplicates = sorted({name for name in names if names.count(name) > 1})
    if duplicates:
        raise FabError(f'duplicate notebook names: {", ".join(duplicates)}')


# ── Sign-in ────────────────────────────────────────────────────────────────


def _logged_in(fab: Fab) -> dict[str, Any] | None:
    data = fab.run('auth', 'status').get('data') or []
    status = data[0] if data and isinstance(data[0], dict) else {}
    return status if status.get('logged_in') is True else None


def ensure_login(fab: Fab, *, interactive: bool) -> str:
    """Return the signed-in account, starting ``fab auth login`` first when *interactive* allows it."""
    status = _logged_in(fab)
    if status is None and interactive:
        _log('not signed in to Fabric; starting `fab auth login`')
        # No capture: the login flow prompts on the terminal and opens a browser.
        fab.runner([fab.exe, 'auth', 'login'], env=fab._env(), check=False)
        status = _logged_in(fab)
    if status is None:
        raise FabError('not signed in to Fabric; run `fab auth login` first')
    return str(status.get('account') or 'unknown account')


# ── Workspace, lakehouse, files ────────────────────────────────────────────


def _capacity_names(fab: Fab) -> list[str]:
    try:
        data = fab.run('ls', '.capacities').get('data') or []
    except FabError:
        return []
    return sorted(str(row.get('name')) for row in data if isinstance(row, dict) and row.get('name'))


def ensure_workspace(fab: Fab, workspace: str, capacity: str | None) -> str:
    """Create the workspace when it does not exist and return its id."""
    path = f'{workspace}.Workspace'
    if fab.exists(path):
        _log(f'workspace {workspace} exists')
        if capacity:
            _log(f'--capacity {capacity} is ignored: it applies only when the workspace is created')
        return fab.item_id(path)
    params: list[str] = []
    if capacity:
        params = ['-P', f'capacityname={capacity}']
    elif not (fab.run('config', 'get', 'default_capacity').get('data') or []):
        names = ', '.join(_capacity_names(fab)) or 'none visible to this account'
        raise FabError(
            f'workspace {workspace} does not exist and no capacity was given; pass --capacity <name> '
            f'or run `fab config set default_capacity <name>` (capacities: {names})'
        )
    _log(f'creating workspace {workspace}')
    fab.change('mkdir', path, *params)
    return PLACEHOLDER_ID if fab.dry_run else fab.item_id(path)


def ensure_lakehouse(fab: Fab, workspace: str, lakehouse: str) -> str:
    """Create the schema-enabled lakehouse when it does not exist and return its id."""
    path = f'{workspace}.Workspace/{lakehouse}.Lakehouse'
    if _exists(fab, path):
        _log(f'lakehouse {lakehouse} exists')
        return fab.item_id(path)
    _log(f'creating schema-enabled lakehouse {lakehouse}')
    fab.change('mkdir', path, '-P', 'enableSchemas=true')
    return PLACEHOLDER_ID if fab.dry_run else fab.item_id(path)


def _exists(fab: Fab, path: str) -> bool:
    """``fab exists``, treating a failure in a dry run (the parent was not created) as missing."""
    try:
        return fab.exists(path)
    except FabError:
        if fab.dry_run:
            return False
        raise


def _upload_file(fab: Fab, workspace: str, lakehouse: str, source: Path, name: str) -> str:
    """Copy *source* to ``Files/python/<name>`` of the lakehouse, replacing an older copy, and return that path."""
    folder = f'{workspace}.Workspace/{lakehouse}.Lakehouse/{TESTS_FOLDER}'
    if not _exists(fab, folder):
        fab.change('mkdir', folder)
    target = f'{folder}/{name}'
    _log(f'uploading {source.name} ({source.stat().st_size} bytes) to {TESTS_FOLDER}')
    fab.change('cp', str(source), target, '-f')
    return target


def upload_tests_zip(fab: Fab, workspace: str, lakehouse: str, tests_zip: Path) -> str:
    """Upload the tests archive to ``Files/python`` of the lakehouse and return its OneLake path."""
    return _upload_file(fab, workspace, lakehouse, tests_zip, TESTS_ZIP_NAME)


def upload_wheel(fab: Fab, workspace: str, lakehouse: str, wheel: Path) -> str:
    """Upload the wheel to ``Files/python`` of the lakehouse, for Python notebooks, and return its OneLake path.

    A Python notebook cannot use an Environment; ``walkthrough-python.ipynb`` installs the wheel from here with
    ``%pip``. Wheels of earlier versions stay in the folder, and the notebook takes the newest file.
    """
    return _upload_file(fab, workspace, lakehouse, wheel, wheel.name)


# ── Environment ────────────────────────────────────────────────────────────


def stage_environment(stage: Path, environment: str, wheel: Path) -> Path:
    """Write an Environment definition folder that holds *wheel* as its only custom library."""
    root = stage / f'{environment}.Environment'
    libraries = root / 'Libraries' / 'CustomLibraries'
    libraries.mkdir(parents=True)
    shutil.copy2(wheel, libraries / wheel.name)
    return root


def _env_api(workspace_id: str, environment_id: str, suffix: str = '') -> str:
    return f'workspaces/{workspace_id}/environments/{environment_id}{suffix}'


def _runtime(compute: Any) -> str:
    return str(compute.get('runtimeVersion') or '') if isinstance(compute, dict) else ''


def wait_for_environment(
    fab: Fab,
    workspace_id: str,
    environment_id: str,
    wheel_name: str,
    *,
    timeout_s: float = DEFAULT_PUBLISH_TIMEOUT_S,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> None:
    """Block until the published Environment lists *wheel_name*, then check it runs Runtime 2.0.

    ``fab import`` already waits for the publish. This is the check that the publish did what was asked:
    it reads the published state rather than trusting the command's exit code.
    """
    deadline = clock() + timeout_s
    last = 'no response yet'
    while True:
        try:
            environment = fab.api(_env_api(workspace_id, environment_id))
            details = (environment.get('properties') or {}).get('publishDetails') or {}
            state = str(details.get('state') or 'unknown').lower()
            if state in PUBLISH_FAILED:
                raise FabError(f'Environment publish {state}; open the Environment in Fabric for the publish log')
            last = f'publish state {state}'
            if state == 'success':
                page = fab.api(_env_api(workspace_id, environment_id, '/libraries'), ga=True)
                names = {str(library.get('name') or '') for library in page.get('libraries') or []}
                if wheel_name in names:
                    break
                last = f'published libraries: {", ".join(sorted(names)) or "none"}'
        except FabError as exc:
            if 'Environment publish' in str(exc):
                raise
            last = str(exc)  # the published library list answers 404 until the first publish finishes
        if clock() >= deadline:
            raise FabError(
                f'the published Environment does not list {wheel_name} after {timeout_s / 60:.0f} minutes ({last})'
            )
        _log(f'waiting for the Environment publish ({last})')
        sleep(POLL_S)
    runtime = _runtime(fab.api(_env_api(workspace_id, environment_id, '/sparkcompute'), ga=True))
    if runtime != RUNTIME_VERSION:
        raise FabError(
            f'the published Environment runs Runtime {runtime or "unknown"}, not {RUNTIME_VERSION}; '
            'set the runtime in the Environment, publish, and report this: the script should have set it'
        )
    _log(f'Environment published with {wheel_name} on Runtime {runtime}')


def deploy_environment(
    fab: Fab,
    workspace: str,
    workspace_id: str,
    environment: str,
    wheel: Path,
    stage: Path,
    *,
    timeout_s: float = DEFAULT_PUBLISH_TIMEOUT_S,
) -> str:
    """Create or update the Environment so that it holds *wheel*, publish it and return its id."""
    path = f'{workspace}.Workspace/{environment}.Environment'
    if _exists(fab, path):
        environment_id = fab.item_id(path)
        staged = _runtime(fab.api(_env_api(workspace_id, environment_id, '/staging/sparkcompute'), ga=True))
        if staged != RUNTIME_VERSION:
            _log(f'Environment {environment} is staged on Runtime {staged or "unknown"}; setting {RUNTIME_VERSION}')
            fab.api(
                _env_api(workspace_id, environment_id, '/staging/sparkcompute'),
                method='patch',
                body={'runtimeVersion': RUNTIME_VERSION},
                ga=True,
            )
    definition = stage_environment(stage, environment, wheel)
    _log(f'importing Environment {environment} with {wheel.name}; the publish takes minutes')
    fab.change('import', path, '-i', str(definition), '-f', stream=True)
    if fab.dry_run:
        return PLACEHOLDER_ID
    environment_id = fab.item_id(path)
    wait_for_environment(fab, workspace_id, environment_id, wheel.name, timeout_s=timeout_s)
    return environment_id


# ── Notebooks ──────────────────────────────────────────────────────────────


def attach_notebook(
    notebook: dict[str, Any],
    *,
    workspace_id: str,
    lakehouse_id: str,
    lakehouse_name: str,
    environment_id: str,
) -> dict[str, Any]:
    """Return a copy of an ipynb document attached to the default lakehouse and the Environment.

    A Python notebook (``kernel_info.name`` is ``jupyter``) gets the lakehouse only: Fabric has no Environment
    support for that kernel.
    """
    attached = json.loads(json.dumps(notebook))
    metadata = attached.setdefault('metadata', {})
    metadata.setdefault('kernel_info', {'name': 'synapse_pyspark'})
    metadata.setdefault(
        'kernelspec', {'display_name': 'Synapse PySpark', 'language': 'Python', 'name': 'synapse_pyspark'}
    )
    dependencies = metadata.setdefault('dependencies', {})
    dependencies['lakehouse'] = {
        'default_lakehouse': lakehouse_id,
        'default_lakehouse_name': lakehouse_name,
        'default_lakehouse_workspace_id': workspace_id,
        'known_lakehouses': [{'id': lakehouse_id}],
    }
    if metadata['kernel_info'].get('name') == PYTHON_KERNEL:
        dependencies.pop('environment', None)
    else:
        dependencies['environment'] = {'environmentId': environment_id, 'workspaceId': workspace_id}
    return attached


def stage_notebook(stage: Path, source: Path, **attach: str) -> Path:
    """Write ``<name>.Notebook/notebook-content.ipynb`` for ``fab import`` and return the folder."""
    notebook = json.loads(source.read_text(encoding='utf-8'))
    folder = stage / f'{source.stem}.Notebook'
    folder.mkdir(parents=True)
    content = json.dumps(attach_notebook(notebook, **attach), indent=1, ensure_ascii=False) + '\n'
    (folder / 'notebook-content.ipynb').write_text(content, encoding='utf-8', newline='\n')
    return folder


def import_notebooks(fab: Fab, workspace: str, notebooks: Sequence[Path], stage: Path, **attach: str) -> list[str]:
    """Import every notebook, creating it or replacing its content; return the notebook names."""
    names: list[str] = []
    for source in notebooks:
        folder = stage_notebook(stage, source, **attach)
        _log(f'importing notebook {source.stem}')
        fab.change(
            'import', f'{workspace}.Workspace/{source.stem}.Notebook', '-i', str(folder), '--format', '.ipynb', '-f'
        )
        names.append(source.stem)
    return names


def run_tests(fab: Fab, workspace: str, version: str, *, label: str, timeout_s: float = DEFAULT_TEST_TIMEOUT_S) -> None:
    """Run the ``test-runner`` notebook and fail unless the job completes."""
    # test-runner starts with %pip, which a job run allows only with _inlineInstallationEnabled.
    params = f'environment:string={label},expected_version:string={version},_inlineInstallationEnabled:bool=true'
    _log(f'running {TEST_NOTEBOOK} (expects fabric_utils {version})')
    fab.change(
        'job',
        'run',
        f'{workspace}.Workspace/{TEST_NOTEBOOK}.Notebook',
        '-P',
        params,
        '--timeout',
        str(int(timeout_s)),
        stream=True,
    )


# ── Orchestration ──────────────────────────────────────────────────────────


def deploy_workspace(
    fab: Fab,
    *,
    workspace: str,
    capacity: str | None,
    lakehouse: str,
    environment: str,
    wheel: Path,
    tests_zip: Path | None,
    notebooks: Sequence[Path],
    run_test_notebook: bool = False,
    label: str = 'manual',
    publish_timeout_s: float = DEFAULT_PUBLISH_TIMEOUT_S,
    test_timeout_s: float = DEFAULT_TEST_TIMEOUT_S,
) -> dict[str, Any]:
    """Run every step and return a summary of what the workspace now holds."""
    workspace_id = ensure_workspace(fab, workspace, capacity)
    lakehouse_id = ensure_lakehouse(fab, workspace, lakehouse)
    result: dict[str, Any] = {
        'workspace': {'name': workspace, 'id': workspace_id},
        'lakehouse': {'name': lakehouse, 'id': lakehouse_id},
    }
    if tests_zip is not None:
        result['testsZip'] = upload_tests_zip(fab, workspace, lakehouse, tests_zip)
    result['wheelFile'] = upload_wheel(fab, workspace, lakehouse, wheel)
    with tempfile.TemporaryDirectory(prefix='fabric-utils-deploy-') as tmp:
        stage = Path(tmp)
        environment_id = deploy_environment(
            fab, workspace, workspace_id, environment, wheel, stage, timeout_s=publish_timeout_s
        )
        result['environment'] = {'name': environment, 'id': environment_id, 'wheel': wheel.name}
        result['notebooks'] = import_notebooks(
            fab,
            workspace,
            notebooks,
            stage,
            workspace_id=workspace_id,
            lakehouse_id=lakehouse_id,
            lakehouse_name=lakehouse,
            environment_id=environment_id,
        )
    if TEST_NOTEBOOK in result['notebooks'] and not fab.dry_run:
        test_notebook_id = fab.item_id(f'{workspace}.Workspace/{TEST_NOTEBOOK}.Notebook')
        # The values deploy.yml reads from a GitHub Environment (docs/delivery.md).
        result['githubEnvironmentVariables'] = {
            'FABRIC_WORKSPACE_ID': workspace_id,
            'FABRIC_ENVIRONMENT_ID': environment_id,
            'FABRIC_TESTS_LAKEHOUSE_PATH': (
                f'https://onelake.dfs.fabric.microsoft.com/{workspace_id}/{lakehouse_id}/{TESTS_FOLDER}'
            ),
            'FABRIC_TEST_NOTEBOOK_ID': test_notebook_id,
        }
    if run_test_notebook:
        if TEST_NOTEBOOK not in result['notebooks'] or tests_zip is None:
            raise FabError('--run-tests needs the notebooks and the tests ZIP; drop --skip-notebooks/--skip-tests-zip')
        run_tests(fab, workspace, wheel_version(wheel), label=label, timeout_s=test_timeout_s)
        result['tests'] = 'not run (dry run)' if fab.dry_run else 'passed'
    return result


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--workspace', required=True, help='workspace display name; created when it does not exist')
    parser.add_argument(
        '--capacity',
        help='capacity name for a new workspace (default: the CLI setting default_capacity)',
    )
    parser.add_argument('--lakehouse', default='fabric_utils', help='lakehouse name (default: fabric_utils)')
    parser.add_argument('--environment', default='fabric_utils', help='Environment name (default: fabric_utils)')
    parser.add_argument('--wheel', type=Path, help='wheel to install (default: the newest fabric_utils-*.whl in dist/)')
    parser.add_argument('--tests-zip', type=Path, default=DIST / TESTS_ZIP_NAME, help='tests archive (default: dist/)')
    parser.add_argument('--notebooks', type=Path, default=NOTEBOOKS, help='folder of .ipynb files to import')
    parser.add_argument('--skip-tests-zip', action='store_true', help='do not upload the tests archive')
    parser.add_argument('--skip-notebooks', action='store_true', help='do not import the notebooks')
    parser.add_argument('--run-tests', action='store_true', help=f'run the {TEST_NOTEBOOK} notebook at the end')
    parser.add_argument('--label', default='manual', help='environment label recorded in the test report')
    parser.add_argument('--publish-timeout-minutes', type=float, default=DEFAULT_PUBLISH_TIMEOUT_S / 60)
    parser.add_argument('--test-timeout-minutes', type=float, default=DEFAULT_TEST_TIMEOUT_S / 60)
    parser.add_argument('--dry-run', action='store_true', help='log the commands that would change Fabric; run none')
    parser.add_argument('--no-login', action='store_true', help='fail instead of starting `fab auth login`')
    parser.add_argument('--fab', help='path of the fab executable (default: beside this Python, then PATH)')
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entry point; returns the process exit code."""
    args = _build_parser().parse_args(argv)
    try:
        for option, value in (('--workspace', args.workspace), ('--environment', args.environment)):
            if not ITEM_NAME.fullmatch(value):
                raise FabError(f'{option} {value!r} must not contain a slash')
        if not LAKEHOUSE_NAME.fullmatch(args.lakehouse):
            raise FabError(f'--lakehouse {args.lakehouse!r} may hold letters, digits and underscores only')
        wheel = (args.wheel or find_wheel()).resolve()
        tests_zip = None if args.skip_tests_zip else args.tests_zip.resolve()
        notebooks = [] if args.skip_notebooks else sorted(args.notebooks.glob('*.ipynb'))
        if not args.skip_notebooks and not notebooks:
            raise FabError(f'no .ipynb files in {args.notebooks}')
        _check_inputs(wheel, tests_zip, notebooks)
        fab = Fab(find_fab(args.fab), dry_run=args.dry_run)
        account = ensure_login(fab, interactive=not args.no_login and sys.stdin.isatty())
        _log(f'signed in as {account}; deploying {wheel.name} to workspace {args.workspace}')
        result = deploy_workspace(
            fab,
            workspace=args.workspace,
            capacity=args.capacity,
            lakehouse=args.lakehouse,
            environment=args.environment,
            wheel=wheel,
            tests_zip=tests_zip,
            notebooks=notebooks,
            run_test_notebook=args.run_tests,
            label=args.label,
            publish_timeout_s=args.publish_timeout_minutes * 60,
            test_timeout_s=args.test_timeout_minutes * 60,
        )
    except (FabError, OSError) as exc:
        print(f'error: {exc}', file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2))
    return 0


if __name__ == '__main__':
    sys.exit(main())

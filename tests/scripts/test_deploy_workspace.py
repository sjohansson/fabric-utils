from __future__ import annotations

import json
import os
import time
import tomllib
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import deploy_workspace as dw
import pytest

ROOT = Path(__file__).resolve().parents[2]
WS = '11111111-1111-1111-1111-111111111111'
LH = '22222222-2222-2222-2222-222222222222'
ENV = '33333333-3333-3333-3333-333333333333'
NB = '44444444-4444-4444-4444-444444444444'
WHEEL = 'fabric_utils-0.2.0-py3-none-any.whl'
IDS = {
    'ws.Workspace': WS,
    'ws.Workspace/lh.Lakehouse': LH,
    'ws.Workspace/env.Environment': ENV,
    'ws.Workspace/test-runner.Notebook': NB,
}


def _envelope(*, data: Any = None, message: str | None = None) -> str:
    result: dict[str, Any] = {}
    if data is not None:
        result['data'] = data if isinstance(data, list) else [data]
    if message is not None:
        result['message'] = message
    return json.dumps({'status': 'Success', 'command': 'x', 'result': result})


class FakeFab:
    """Stands in for ``subprocess.run``: answers read commands from a model of the workspace."""

    def __init__(
        self,
        *,
        existing: set[str] | None = None,
        logged_in: bool = True,
        default_capacity: str = '',
        staged_runtime: str = '2.0',
        published_runtime: str = '2.0',
        publish_states: list[str] | None = None,
        fail: str = '',
    ) -> None:
        self.existing = set(existing or ())
        self.logged_in = logged_in
        self.default_capacity = default_capacity
        self.staged_runtime = staged_runtime
        self.published_runtime = published_runtime
        self.publish_states = list(publish_states or ['Success'])
        self.fail = fail
        self.published: list[str] = []
        self.calls: list[list[str]] = []
        self.staged: dict[str, dict[str, bytes]] = {}

    def commands(self, verb: str) -> list[list[str]]:
        return [call for call in self.calls if call[0] == verb]

    def _api(self, args: list[str]) -> str:
        method, endpoint = args[2], args[3]
        if endpoint.endswith('/staging/sparkcompute'):
            if method == 'patch':
                self.staged_runtime = json.loads(args[args.index('-i') + 1])['runtimeVersion']
            return _envelope(data={'status_code': 200, 'text': {'runtimeVersion': self.staged_runtime}})
        if endpoint.endswith('/sparkcompute'):
            return _envelope(data={'status_code': 200, 'text': {'runtimeVersion': self.published_runtime}})
        if endpoint.endswith('/libraries'):
            libraries = [{'name': name, 'libraryType': 'Custom'} for name in self.published]
            return _envelope(data={'status_code': 200, 'text': {'libraries': libraries}})
        state = self.publish_states.pop(0) if len(self.publish_states) > 1 else self.publish_states[0]
        text = {'id': ENV, 'properties': {'publishDetails': {'state': state}}}
        return _envelope(data={'status_code': 200, 'text': text})

    def _answer(self, args: list[str]) -> str:
        verb = args[0]
        if verb == 'auth':
            return _envelope(data={'logged_in': self.logged_in, 'account': 'dev@example.com'})
        if verb == 'exists':
            return _envelope(message='true' if args[1] in self.existing else 'false')
        if verb == 'get':
            return _envelope(data=IDS[args[1]])
        if verb == 'config':
            return _envelope(data=self.default_capacity) if self.default_capacity else ''
        if verb == 'ls':
            return _envelope(data=[{'name': 'cap1.Capacity'}, {'name': 'cap2.Capacity'}])
        if verb == 'api':
            return self._api(args)
        if verb == 'mkdir':
            self.existing.add(args[1])
        if verb == 'import':
            self.existing.add(args[1])
            folder = Path(args[args.index('-i') + 1])
            self.staged[args[1]] = {
                path.relative_to(folder).as_posix(): path.read_bytes() for path in folder.rglob('*') if path.is_file()
            }
            if args[1].endswith('.Environment'):
                self.published = [Path(name).name for name in self.staged[args[1]] if name.endswith('.whl')]
        return _envelope(message='done')

    def __call__(self, command: list[str], **kwargs: Any) -> SimpleNamespace:
        args = [arg for arg in command[1:] if arg not in ('--output_format', 'json')]
        self.calls.append(args)
        if args == ['auth', 'login']:
            self.logged_in = True
            return SimpleNamespace(returncode=0, stdout=None, stderr=None)
        assert kwargs['env']['PYTHONUTF8'] == '1'
        if self.fail and args[0] == self.fail:
            failure = {'status': 'Failure', 'result': {'error_code': 'Boom', 'message': 'it broke'}}
            return SimpleNamespace(returncode=1, stdout='progress line\n' + json.dumps(failure), stderr='')
        return SimpleNamespace(returncode=0, stdout=self._answer(args), stderr='')


@pytest.fixture
def inputs(tmp_path: Path) -> SimpleNamespace:
    dist = tmp_path / 'dist'
    dist.mkdir()
    wheel = dist / WHEEL
    wheel.write_bytes(b'wheel-bytes')
    tests_zip = dist / dw.TESTS_ZIP_NAME
    tests_zip.write_bytes(b'zip-bytes')
    notebooks = tmp_path / 'notebooks'
    notebooks.mkdir()
    for name in ('setup', 'test-runner'):
        document = {'cells': [], 'metadata': {'language_info': {'name': 'python'}}, 'nbformat': 4, 'nbformat_minor': 5}
        (notebooks / f'{name}.ipynb').write_text(json.dumps(document), encoding='utf-8')
    return SimpleNamespace(
        dist=dist, wheel=wheel, tests_zip=tests_zip, notebooks=sorted(notebooks.glob('*.ipynb')), folder=notebooks
    )


def _deploy(fake: FakeFab, inputs: SimpleNamespace, *, dry_run: bool = False, **overrides: Any) -> dict[str, Any]:
    options: dict[str, Any] = {
        'workspace': 'ws',
        'capacity': 'cap1',
        'lakehouse': 'lh',
        'environment': 'env',
        'wheel': inputs.wheel,
        'tests_zip': inputs.tests_zip,
        'notebooks': inputs.notebooks,
    }
    options.update(overrides)
    return dw.deploy_workspace(dw.Fab('fab', dry_run=dry_run, runner=fake), **options)


def test_fresh_workspace_creates_every_prerequisite_in_order(inputs):
    fake = FakeFab()

    result = _deploy(fake, inputs)

    changes = [call for call in fake.calls if call[0] in ('mkdir', 'cp', 'import')]
    assert [call[:2] for call in changes] == [
        ['mkdir', 'ws.Workspace'],
        ['mkdir', 'ws.Workspace/lh.Lakehouse'],
        ['mkdir', 'ws.Workspace/lh.Lakehouse/Files/python'],
        ['cp', str(inputs.tests_zip)],
        ['cp', str(inputs.wheel)],
        ['import', 'ws.Workspace/env.Environment'],
        ['import', 'ws.Workspace/setup.Notebook'],
        ['import', 'ws.Workspace/test-runner.Notebook'],
    ]
    assert changes[0][2:] == ['-P', 'capacityname=cap1']
    assert changes[1][2:] == ['-P', 'enableSchemas=true']
    assert changes[3][2:] == ['ws.Workspace/lh.Lakehouse/Files/python/fabric_utils_tests.zip', '-f']
    assert changes[4][2:] == [f'ws.Workspace/lh.Lakehouse/Files/python/{WHEEL}', '-f']
    assert result['wheelFile'] == f'ws.Workspace/lh.Lakehouse/Files/python/{WHEEL}'
    assert result['workspace'] == {'name': 'ws', 'id': WS}
    assert result['environment'] == {'name': 'env', 'id': ENV, 'wheel': WHEEL}
    assert result['notebooks'] == ['setup', 'test-runner']
    assert result['githubEnvironmentVariables'] == {
        'FABRIC_WORKSPACE_ID': WS,
        'FABRIC_ENVIRONMENT_ID': ENV,
        'FABRIC_TESTS_LAKEHOUSE_PATH': f'https://onelake.dfs.fabric.microsoft.com/{WS}/{LH}/Files/python',
        'FABRIC_TEST_NOTEBOOK_ID': NB,
    }


def test_environment_definition_holds_only_the_wheel(inputs):
    fake = FakeFab()

    _deploy(fake, inputs)

    assert fake.staged['ws.Workspace/env.Environment'] == {f'Libraries/CustomLibraries/{WHEEL}': b'wheel-bytes'}
    environment_import = fake.commands('import')[0]
    assert environment_import[-1] == '-f'
    assert Path(environment_import[3]).name == 'env.Environment'


def test_notebooks_are_imported_as_ipynb_attached_to_lakehouse_and_environment(inputs):
    fake = FakeFab()

    _deploy(fake, inputs)

    command = fake.commands('import')[1]
    assert command[4:] == ['--format', '.ipynb', '-f']
    staged = fake.staged['ws.Workspace/setup.Notebook']
    assert list(staged) == ['notebook-content.ipynb']
    metadata = json.loads(staged['notebook-content.ipynb'])['metadata']
    assert metadata['dependencies'] == {
        'lakehouse': {
            'default_lakehouse': LH,
            'default_lakehouse_name': 'lh',
            'default_lakehouse_workspace_id': WS,
            'known_lakehouses': [{'id': LH}],
        },
        'environment': {'environmentId': ENV, 'workspaceId': WS},
    }
    assert metadata['kernel_info'] == {'name': 'synapse_pyspark'}
    assert metadata['language_info'] == {'name': 'python'}


def test_attach_notebook_leaves_the_source_document_untouched():
    source = {'cells': [{'source': ['x = 1']}], 'metadata': {'kernelspec': {'name': 'custom'}}}

    attached = dw.attach_notebook(source, workspace_id=WS, lakehouse_id=LH, lakehouse_name='lh', environment_id=ENV)

    assert source == {'cells': [{'source': ['x = 1']}], 'metadata': {'kernelspec': {'name': 'custom'}}}
    assert attached['cells'] == source['cells']
    assert attached['metadata']['kernelspec'] == {'name': 'custom'}


def test_a_python_notebook_keeps_its_kernel_and_gets_no_environment():
    """Fabric has no Environment support for the Python kernel; the lakehouse is still attached."""
    kernel = {'name': 'jupyter', 'jupyter_kernel_name': 'python3.12'}
    source = {
        'cells': [],
        'metadata': {'kernel_info': kernel, 'dependencies': {'environment': {'environmentId': 'old'}}},
    }

    attached = dw.attach_notebook(source, workspace_id=WS, lakehouse_id=LH, lakehouse_name='lh', environment_id=ENV)

    assert attached['metadata']['kernel_info'] == kernel
    assert set(attached['metadata']['dependencies']) == {'lakehouse'}
    assert attached['metadata']['dependencies']['lakehouse']['default_lakehouse'] == LH


def test_the_wheel_is_uploaded_for_python_notebooks_without_the_tests_zip(inputs):
    fake = FakeFab()

    result = _deploy(fake, inputs, tests_zip=None)

    assert 'testsZip' not in result
    assert ['mkdir', 'ws.Workspace/lh.Lakehouse/Files/python'] in fake.commands('mkdir')
    assert fake.commands('cp') == [['cp', str(inputs.wheel), f'ws.Workspace/lh.Lakehouse/Files/python/{WHEEL}', '-f']]


def test_existing_workspace_is_reused_and_nothing_is_recreated(inputs):
    fake = FakeFab(
        existing={
            'ws.Workspace',
            'ws.Workspace/lh.Lakehouse',
            'ws.Workspace/lh.Lakehouse/Files/python',
            'ws.Workspace/env.Environment',
        }
    )

    _deploy(fake, inputs)

    assert fake.commands('mkdir') == []
    assert fake.commands('import')[0][1] == 'ws.Workspace/env.Environment'
    assert not [call for call in fake.commands('api') if call[1] == '-X' and call[2] == 'patch']


def test_existing_environment_on_another_runtime_is_set_to_runtime_2(inputs):
    fake = FakeFab(existing={'ws.Workspace', 'ws.Workspace/env.Environment'}, staged_runtime='1.3')

    _deploy(fake, inputs)

    patches = [call for call in fake.commands('api') if call[2] == 'patch']
    assert patches == [
        [
            'api',
            '-X',
            'patch',
            f'workspaces/{WS}/environments/{ENV}/staging/sparkcompute',
            '-P',
            'beta=False',
            '-i',
            '{"runtimeVersion":"2.0"}',
        ]
    ]
    first_import = next(index for index, call in enumerate(fake.calls) if call[0] == 'import')
    assert fake.calls.index(patches[0]) < first_import


def test_environment_api_calls_pass_beta_as_a_parameter_not_in_the_endpoint(inputs):
    fake = FakeFab()

    _deploy(fake, inputs)

    for call in fake.commands('api'):
        assert '?' not in call[3]
    library_call = next(call for call in fake.commands('api') if call[3].endswith('/libraries'))
    assert library_call[4:] == ['-P', 'beta=False']


def test_published_environment_on_the_wrong_runtime_fails(inputs):
    fake = FakeFab(published_runtime='1.3')

    with pytest.raises(dw.FabError, match=r'runs Runtime 1\.3, not 2\.0'):
        _deploy(fake, inputs)


def test_wait_for_environment_polls_until_the_wheel_is_published():
    fake = FakeFab(publish_states=['Running', 'Running', 'Success'])
    fake.published = [WHEEL]
    sleeps: list[float] = []

    dw.wait_for_environment(dw.Fab('fab', runner=fake), WS, ENV, WHEEL, sleep=sleeps.append)

    assert sleeps == [dw.POLL_S, dw.POLL_S]


def test_wait_for_environment_fails_when_the_publish_failed():
    fake = FakeFab(publish_states=['Failed'])

    with pytest.raises(dw.FabError, match='Environment publish failed'):
        dw.wait_for_environment(dw.Fab('fab', runner=fake), WS, ENV, WHEEL, sleep=lambda _s: None)


def test_wait_for_environment_times_out_when_the_wheel_never_appears():
    fake = FakeFab()
    fake.published = ['fabric_utils-0.1.0-py3-none-any.whl']
    ticks = iter(range(0, 10_000, 600))

    with pytest.raises(dw.FabError, match=r'does not list .* \(published libraries: fabric_utils-0\.1\.0'):
        dw.wait_for_environment(
            dw.Fab('fab', runner=fake),
            WS,
            ENV,
            WHEEL,
            timeout_s=1800,
            sleep=lambda _s: None,
            clock=lambda: float(next(ticks)),
        )


def test_new_workspace_without_a_capacity_fails_and_lists_capacities(inputs):
    fake = FakeFab()

    with pytest.raises(dw.FabError, match=r'pass --capacity <name>.*cap1\.Capacity, cap2\.Capacity'):
        _deploy(fake, inputs, capacity=None)

    assert fake.commands('mkdir') == []


def test_new_workspace_uses_the_cli_default_capacity(inputs):
    fake = FakeFab(default_capacity='cap2')

    _deploy(fake, inputs, capacity=None)

    assert fake.commands('mkdir')[0] == ['mkdir', 'ws.Workspace']


def test_dry_run_changes_nothing(inputs):
    fake = FakeFab()

    result = _deploy(fake, inputs, dry_run=True, run_test_notebook=True)

    assert {call[0] for call in fake.calls} <= {'exists', 'config', 'get', 'api', 'ls', 'auth'}
    assert not [call for call in fake.commands('api') if call[2] != 'get']
    assert result['notebooks'] == ['setup', 'test-runner']
    assert result['tests'] == 'not run (dry run)'
    assert 'githubEnvironmentVariables' not in result


def test_run_tests_starts_the_test_runner_with_the_wheel_version(inputs):
    fake = FakeFab()

    result = _deploy(fake, inputs, run_test_notebook=True, label='dev', test_timeout_s=900)

    assert fake.commands('job') == [
        [
            'job',
            'run',
            'ws.Workspace/test-runner.Notebook',
            '-P',
            'environment:string=dev,expected_version:string=0.2.0,_inlineInstallationEnabled:bool=true',
            '--timeout',
            '900',
        ]
    ]
    assert result['tests'] == 'passed'


def test_run_tests_needs_the_notebooks_and_the_tests_zip(inputs):
    with pytest.raises(dw.FabError, match='--run-tests needs'):
        _deploy(FakeFab(), inputs, run_test_notebook=True, tests_zip=None)


def test_a_failed_command_raises_with_the_cli_error(inputs):
    fake = FakeFab(fail='cp')

    with pytest.raises(dw.FabError, match=r'fab cp .* failed \[Boom\]: it broke'):
        _deploy(fake, inputs)

    assert fake.commands('import') == []


def test_ensure_login_starts_the_login_flow_only_when_interactive():
    fake = FakeFab(logged_in=False)

    with pytest.raises(dw.FabError, match='run `fab auth login` first'):
        dw.ensure_login(dw.Fab('fab', runner=fake), interactive=False)
    assert ['auth', 'login'] not in fake.calls

    assert dw.ensure_login(dw.Fab('fab', runner=fake), interactive=True) == 'dev@example.com'
    assert ['auth', 'login'] in fake.calls


def test_find_wheel_picks_the_newest_and_reports_a_missing_build(inputs, tmp_path):
    older = inputs.dist / 'fabric_utils-0.1.0-py3-none-any.whl'
    older.write_bytes(b'old')
    past = time.time() - 86_400
    os.utime(older, (past, past))

    assert dw.find_wheel(inputs.dist) == inputs.wheel
    with pytest.raises(dw.FabError, match=r'scripts/build\.ps1'):
        dw.find_wheel(tmp_path / 'notebooks')


@pytest.mark.parametrize(
    ('name', 'version'),
    [
        (WHEEL, '0.2.0'),
        ('fabric_utils-0.2.0.dev20261219101500-py3-none-any.whl', '0.2.0.dev20261219101500'),
        ('fabric_utils-0.0.1.dev1+gaf7b6bb5d.d20261218-py3-none-any.whl', '0.0.1.dev1+gaf7b6bb5d.d20261218'),
    ],
)
def test_wheel_version_reads_the_file_name(name, version):
    assert dw.wheel_version(Path(name)) == version


def test_find_fab_reports_how_to_install_the_cli(monkeypatch, tmp_path):
    monkeypatch.setattr(dw.sys, 'executable', str(tmp_path / 'python'))
    monkeypatch.setattr(dw.shutil, 'which', lambda _name: None)

    with pytest.raises(dw.FabError, match='uv sync --group deploy'):
        dw.find_fab()


def test_main_rejects_names_fab_cannot_address(inputs, capsys):
    base = ['--wheel', str(inputs.wheel), '--tests-zip', str(inputs.tests_zip), '--notebooks', str(inputs.folder)]

    assert dw.main(['--workspace', 'a/b', *base]) == 1
    assert dw.main(['--workspace', 'ws', '--lakehouse', 'fabric-utils', *base]) == 1

    errors = capsys.readouterr().err
    assert 'must not contain a slash' in errors
    assert 'letters, digits and underscores only' in errors


def test_main_prints_the_summary_as_json(inputs, monkeypatch, capsys):
    fake = FakeFab()
    monkeypatch.setattr(dw, 'find_fab', lambda _explicit=None: 'fab')
    monkeypatch.setattr(dw.subprocess, 'run', fake)

    code = dw.main(
        [
            '--workspace',
            'ws',
            '--capacity',
            'cap1',
            '--lakehouse',
            'lh',
            '--environment',
            'env',
            '--wheel',
            str(inputs.wheel),
            '--tests-zip',
            str(inputs.tests_zip),
            '--notebooks',
            str(inputs.folder),
            '--no-login',
        ]
    )

    assert code == 0
    assert json.loads(capsys.readouterr().out)['environment']['wheel'] == WHEEL


def test_every_reference_notebook_is_a_valid_import_source(tmp_path):
    sources = sorted((ROOT / 'reference-notebooks').glob('*.ipynb'))
    assert dw.TEST_NOTEBOOK in {path.stem for path in sources}
    python_notebooks: list[str] = []

    for source in sources:
        folder = dw.stage_notebook(
            tmp_path, source, workspace_id=WS, lakehouse_id=LH, lakehouse_name='lh', environment_id=ENV
        )
        staged = json.loads((folder / 'notebook-content.ipynb').read_text(encoding='utf-8'))
        original = json.loads(source.read_text(encoding='utf-8'))
        assert staged['cells'] == original['cells']
        dependencies = staged['metadata']['dependencies']
        assert dependencies['lakehouse']['default_lakehouse'] == LH
        if staged['metadata']['kernel_info']['name'] == dw.PYTHON_KERNEL:
            python_notebooks.append(source.stem)
            assert 'environment' not in dependencies
        else:
            assert dependencies['environment']['environmentId'] == ENV
    assert python_notebooks == ['walkthrough-python']


def test_deploy_group_pins_the_fabric_cli_and_stays_out_of_core_and_dev():
    pyproject = tomllib.loads((ROOT / 'pyproject.toml').read_text(encoding='utf-8'))
    project = pyproject['project']
    groups = pyproject['dependency-groups']
    extras = [item for extra in project['optional-dependencies'].values() for item in extra]
    others = [item for name, group in groups.items() if name != 'deploy' for item in group]

    assert [item for item in groups['deploy'] if item.startswith('ms-fabric-cli')]
    assert not [item for item in [*project['dependencies'], *extras, *others] if 'fabric-cli' in str(item)]

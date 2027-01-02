"""Contract tests for the delivery workflows, the test-runner notebook and pyproject."""

from __future__ import annotations

import json
import re
import sys
import tomllib
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


def _read(rel: str) -> str:
    return (ROOT / rel).read_text(encoding='utf-8')


def _last_notebook_cell() -> str:
    nb = json.loads(_read('reference-notebooks/test-runner.ipynb'))
    return ''.join(nb['cells'][-1]['source'])


def _run_last_cell(monkeypatch, *, success: bool):
    exits: list[str] = []

    class Contract:
        def __init__(self, ok: bool) -> None:
            self.ok_flag = ok

        @classmethod
        def ok(cls, **_kw):
            return cls(True)

        @classmethod
        def fail(cls, *_a, **_kw):
            return cls(False)

        def exit_base64(self):
            exits.append('exit')

        def to_json(self, **_kw):
            return '{}'

    module = types.ModuleType('fabric_utils.nb_contract')
    module.NotebookResultContract = Contract  # type: ignore[attr-defined]
    module.NotebookRowCounts = lambda **kw: kw  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, 'fabric_utils.nb_contract', module)
    report = types.SimpleNamespace(
        to_contract_dict=lambda: {
            'success': success,
            'counts': {},
            'error': None if success else '2 failed',
            'extras': {},
        }
    )
    exec(compile(_last_notebook_cell(), 'cell', 'exec'), {'report': report})
    return exits


def test_test_runner_notebook_raises_when_tests_fail(monkeypatch):
    with pytest.raises(RuntimeError, match='2 failed'):
        _run_last_cell(monkeypatch, success=False)


def test_test_runner_notebook_exits_cleanly_on_success(monkeypatch):
    assert _run_last_cell(monkeypatch, success=True) == ['exit']


def test_ci_is_reusable_and_release_requires_it():
    assert 'workflow_call' in _read('.github/workflows/ci.yml')
    release = _read('.github/workflows/release.yml')
    assert 'uses: ./.github/workflows/ci.yml' in release
    build = release.split('  build:', 1)[1].split('\n  release:', 1)[0]
    assert re.search(r'needs:\s*ci\b', build)


def test_release_build_does_not_use_pretend_version():
    release = _read('.github/workflows/release.yml')
    assert not re.search(r'^\s+SETUPTOOLS_SCM_PRETEND_VERSION:', release, re.MULTILINE)
    assert 'git describe --tags --exact-match' in release


def test_release_deploy_switch_and_permissions_are_scoped():
    release = _read('.github/workflows/release.yml')
    deploy_job = release.split('\n  deploy:', 1)[1]
    release_job = release.split('\n  release:', 1)[1].split('\n  deploy:', 1)[0]
    assert re.search(r'^permissions:\n  contents: read$', release, re.MULTILINE)
    assert "if: vars.DEPLOY_ON_RELEASE == 'true'" in deploy_job
    assert "if: 'false'" not in deploy_job
    assert re.search(r'^    permissions:\n      contents: write$', release_job, re.MULTILINE)


def test_release_please_tags_a_draft_with_the_app_token():
    workflow = _read('.github/workflows/release-please.yml')
    config = json.loads(_read('release-please-config.json'))
    # GITHUB_TOKEN would leave CI on the release PR waiting for approval and the tag would not start release.yml.
    assert 'token: ${{ steps.app-token.outputs.token }}' in workflow
    assert 'github.token' not in workflow
    assert 'secrets.GITHUB_TOKEN' not in workflow
    assert re.search(r'^permissions: \{\}$', workflow, re.MULTILINE)
    # release.yml matches vX.Y.Z tags. A draft has no tag unless it is forced, and release.yml publishes the draft.
    assert config['include-component-in-tag'] is False
    assert config['draft'] is True
    assert config['force-tag-creation'] is True
    assert 'gh release edit "$TAG" --draft=false' in _read('.github/workflows/release.yml')


def test_release_please_never_proposes_a_major_version():
    config = json.loads(_read('release-please-config.json'))
    manifest = json.loads(_read('.release-please-manifest.json'))
    # Below 1.0.0 the default strategy with bump-minor-pre-major turns a breaking change into a minor bump, so
    # 1.0.0 is never proposed. A fix stays a patch bump and a feat a minor bump.
    assert config['bump-minor-pre-major'] is True
    assert config.get('versioning', 'default') == 'default'
    assert not config.get('bump-patch-for-minor-pre-major')
    for settings in (config, *config['packages'].values()):
        assert 'release-as' not in settings
    for overrides in config['packages'].values():
        assert not {'versioning', 'bump-minor-pre-major', 'bump-patch-for-minor-pre-major'} & overrides.keys()
    assert set(manifest) == set(config['packages'])


def test_commit_types_match_between_release_please_and_the_pr_title_check():
    sections = json.loads(_read('release-please-config.json'))['changelog-sections']
    title_types = re.search(r'^\s+TYPES: (\S+)$', _read('.github/workflows/pr-title.yml'), re.MULTILINE)
    assert title_types
    assert title_types.group(1).split('|') == [item['type'] for item in sections]
    documented = re.findall(r'^- `(\w+):`', _read('.github/copilot-commit-message.instructions.md'), re.MULTILINE)
    assert set(documented) == {item['type'] for item in sections}
    # Titles are attacker-controlled: they reach the script through the environment, never by interpolation.
    assert _read('.github/workflows/pr-title.yml').count('github.event.pull_request.title') == 1


def test_ci_uses_the_locked_ruff_and_coverage_gate():
    ci = _read('.github/workflows/ci.yml')
    groups = tomllib.loads(_read('pyproject.toml'))['dependency-groups']
    lock = tomllib.loads(_read('uv.lock'))
    # The exact version is Renovate's to bump in uv.lock; the contract is that CI runs ruff from the lock.
    assert [item for item in groups['lint'] if item.startswith('ruff')]
    assert [package for package in lock['package'] if package['name'] == 'ruff']
    assert ci.count('uv run --locked --only-group lint ruff') == 2
    assert 'COVERAGE_GATE: "80"' in ci
    assert 'Renovate keeps them current' in ci


def test_workflows_install_from_the_lock_and_never_with_pip():
    ci = _read('.github/workflows/ci.yml')
    release = _read('.github/workflows/release.yml')
    # Three jobs install the project environment; each must fail when uv.lock is stale.
    assert ci.count('uv sync --locked') == 3
    assert not re.search(r'uv sync(?! --locked)', ci)
    for workflow in (ci, release, _read('.github/workflows/deploy.yml')):
        assert 'actions/setup-python' not in workflow
        assert not re.search(r'(?<!uv )\bpip install\b', workflow)
    assert 'uv build --wheel --out-dir dist' in release


def test_dev_tooling_lives_in_dependency_groups_not_extras():
    pyproject = tomllib.loads(_read('pyproject.toml'))
    assert set(pyproject['project']['optional-dependencies']) == {'spark', 'keyvault'}
    dev = pyproject['dependency-groups']['dev']
    assert {'include-group': 'lint'} in dev
    assert {'include-group': 'typecheck'} in dev
    assert {'include-group': 'test'} in dev
    assert 'fabric-utils[spark,keyvault]' in dev
    assert _read('.python-version').strip() == '3.13'


def test_renovate_never_updates_the_runtime_image_pins():
    constraints = tomllib.loads(_read('pyproject.toml'))['tool']['uv']['constraint-dependencies']
    pinned = {item.split('==')[0] for item in constraints}
    assert all('==' in item for item in constraints)
    rules = json.loads(_read('renovate.json'))['packageRules']
    disabled = [rule for rule in rules if rule.get('enabled') is False and 'matchPackageNames' in rule]
    assert [set(rule['matchPackageNames']) for rule in disabled] == [pinned]
    # A later rule would override the disabling one, so no other rule may name these packages.
    others = [name for rule in rules if rule not in disabled for name in rule.get('matchPackageNames', [])]
    assert not pinned & set(others)


def test_py_typed_is_in_package_data_and_committed():
    pyproject = tomllib.loads(_read('pyproject.toml'))
    assert (ROOT / 'src' / 'fabric_utils' / 'py.typed').is_file()
    assert 'py.typed' in pyproject['tool']['setuptools']['package-data']['fabric_utils']


def test_deploy_mints_fabric_tokens_from_github_oidc_not_az():
    deploy = _read('.github/workflows/deploy.yml')
    assert 'az account get-access-token' not in deploy
    assert '--refresh-token-with-az' not in deploy
    assert 'FABRIC_TOKEN' not in deploy
    assert re.search(r'^permissions:\n(?:  .*\n)*?  id-token: write', deploy, re.MULTILINE)
    assert deploy.count('deploy_environment.py --token-from-github-oidc') == 2
    assert deploy.count('AZURE_TENANT_ID: ${{ secrets.AZURE_TENANT_ID }}') == 2
    assert deploy.count('AZURE_CLIENT_ID: ${{ secrets.AZURE_CLIENT_ID }}') == 2
    # azure/login stays only because the OneLake upload action uses az for a storage token.
    assert 'azure/login@' in deploy
    assert 'uses: ./.github/actions/upload-to-onelake' in deploy


def test_deploy_environment_names_are_validated_and_not_interpolated_into_scripts():
    deploy = _read('.github/workflows/deploy.yml')
    assert 'gsub("^\\\\s+|\\\\s+$"; "")' in deploy
    assert "tr -d ' '" not in deploy
    assert 'jq -e \'all(.[]; test("^[A-Za-z0-9_-]+$"))\'' in deploy
    assert 'ENVIRONMENT_NAME: ${{ matrix.environment }}' in deploy
    run_blocks = re.findall(r'(?m)^        run: \|\n((?:          .*\n)*)', deploy)
    assert run_blocks
    assert all('${{ matrix.environment }}' not in block for block in run_blocks)


def test_setuptools_supports_spdx_license_strings():
    match = re.search(r'"setuptools>=(\d+)', _read('pyproject.toml'))
    assert match
    assert int(match.group(1)) >= 77

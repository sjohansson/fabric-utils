from __future__ import annotations

import changelog_section as cs
import pytest

SAMPLE = """# Changelog

<!-- Release workflow: see README -->

## [Unreleased]

### Added

- Something new

## [1.2.0] - 2026-11-01

### Changed

- Bumped things

## [1.1.0] - 2026-10-01

<!-- nothing here -->

## [1.0.0] - 2026-09-01

- Initial release
"""


def test_parse_sections_keeps_order_and_bodies():
    sections = cs.parse_sections(SAMPLE)
    assert list(sections) == ['Unreleased', '1.2.0', '1.1.0', '1.0.0']
    assert sections['1.0.0'] == '- Initial release'
    assert '- Bumped things' in sections['1.2.0']


@pytest.mark.parametrize('version', ['1.2.0', 'v1.2.0', ' V1.2.0 '])
def test_extract_section_accepts_v_prefix(version):
    body = cs.extract_section(SAMPLE, version)
    assert body is not None
    assert body.startswith('### Changed')


def test_extract_section_missing_returns_none():
    assert cs.extract_section(SAMPLE, '9.9.9') is None


def test_is_empty_section_ignores_comments_and_whitespace():
    assert cs.is_empty_section(None)
    assert cs.is_empty_section('')
    assert cs.is_empty_section('\n<!-- todo -->\n   \n')
    assert not cs.is_empty_section('- real content')


def test_cli_extract_writes_notes(tmp_path, capsys):
    changelog = tmp_path / 'CHANGELOG.md'
    changelog.write_text(SAMPLE, encoding='utf-8')
    out = tmp_path / 'notes.md'
    rc = cs.main(['--changelog', str(changelog), 'extract', 'v1.2.0', '--output', str(out)])
    assert rc == 0
    assert out.read_text(encoding='utf-8') == '### Changed\n\n- Bumped things\n'

    rc = cs.main(['--changelog', str(changelog), 'extract', '1.0.0'])
    assert rc == 0
    assert capsys.readouterr().out == '- Initial release\n'


def test_cli_extract_fails_when_missing_or_empty(tmp_path, capsys):
    changelog = tmp_path / 'CHANGELOG.md'
    changelog.write_text(SAMPLE, encoding='utf-8')
    assert cs.main(['--changelog', str(changelog), 'extract', '3.0.0']) == 1
    assert "no '## [3.0.0]' section" in capsys.readouterr().err
    assert cs.main(['--changelog', str(changelog), 'extract', '1.1.0']) == 1
    assert 'is empty' in capsys.readouterr().err


def test_cli_check_unreleased(tmp_path, capsys):
    changelog = tmp_path / 'CHANGELOG.md'
    changelog.write_text(SAMPLE, encoding='utf-8')
    assert cs.main(['--changelog', str(changelog), 'check-unreleased']) == 0

    changelog.write_text('# Changelog\n\n## [Unreleased]\n\n## [1.0.0]\n\n- x\n', encoding='utf-8')
    assert cs.main(['--changelog', str(changelog), 'check-unreleased']) == 1
    assert 'is empty' in capsys.readouterr().err
    assert cs.main(['--changelog', str(changelog), 'check-unreleased', '--allow-empty']) == 0
    assert 'warning' in capsys.readouterr().err

    changelog.write_text('# Changelog\n\n## [1.0.0]\n\n- x\n', encoding='utf-8')
    assert cs.main(['--changelog', str(changelog), 'check-unreleased']) == 1
    assert 'missing' in capsys.readouterr().err


def test_cli_missing_file(tmp_path):
    with pytest.raises(SystemExit):
        cs.main(['--changelog', str(tmp_path / 'nope.md'), 'check-unreleased'])


def test_repo_changelog_has_unreleased_section():
    """The real CHANGELOG.md must always carry an [Unreleased] heading."""
    from pathlib import Path

    text = (Path(__file__).resolve().parents[2] / 'CHANGELOG.md').read_text(encoding='utf-8')
    assert 'Unreleased' in cs.parse_sections(text)


def test_cli_extract_to_stdout_is_utf8_whatever_the_console_encoding(tmp_path):
    """Regression: on Windows (cp1252 stdout) a note with 'Ł' raised UnicodeEncodeError and stopped release.ps1."""
    import os
    import subprocess
    import sys
    from pathlib import Path

    changelog = tmp_path / 'CHANGELOG.md'
    changelog.write_text('# Changelog\n\n## [0.1.0] - 2026-12-17\n\n- maps `ß` and `Ł` to ASCII\n', encoding='utf-8')
    script = Path(cs.__file__)
    completed = subprocess.run(
        [sys.executable, '-I', str(script), '--changelog', str(changelog), 'extract', '0.1.0'],
        capture_output=True,
        env={**os.environ, 'PYTHONIOENCODING': 'cp1252'},
        check=False,
    )
    assert completed.returncode == 0, completed.stderr.decode('utf-8', 'replace')
    assert completed.stdout.decode('utf-8').replace('\r\n', '\n') == '- maps `ß` and `Ł` to ASCII\n'

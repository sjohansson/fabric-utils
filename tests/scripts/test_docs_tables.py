from __future__ import annotations

from pathlib import Path

import docs_tables as dt
import pytest

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize(
    ('relative_path', 'names'),
    [
        ('README.md', ['features', 'spark-settings']),
        ('specs/conventions.md', ['metadata']),
    ],
)
def test_generated_tables_are_current(relative_path: str, names: list[str]) -> None:
    """Fails when features, settings or MetadataConfig changed without `docs_tables.py --write`."""
    path = ROOT / relative_path
    assert dt.names_in(path) == names
    assert dt.main(['--check', str(path)]) == 0


def test_every_table_prints_a_markdown_table(capsys: pytest.CaptureFixture[str]) -> None:
    for name in dt.TABLE_NAMES:
        assert dt.main([name]) == 0
        lines = capsys.readouterr().out.strip().splitlines()
        assert lines[0].startswith('| ')
        assert set(lines[1]) <= set('| -')
        assert len(lines) > 3


def test_features_table_has_one_row_per_feature() -> None:
    from fabric_utils.autorun import DEFAULT_FEATURES, FEATURES

    table = dt.features_table()
    for key in FEATURES:
        row = next(line for line in table.splitlines() if line.startswith(f'| `{key}` |'))
        assert ('| default |' in row) == (key in DEFAULT_FEATURES)
    assert '`keyvault` extra' in table


def test_metadata_table_covers_every_field() -> None:
    import dataclasses

    from fabric_utils.metadata_conventions import MetadataConfig

    table = dt.metadata_table()
    for field in dataclasses.fields(MetadataConfig):
        assert f'| `{field.name}` |' in table


def test_check_fails_and_write_repairs_a_stale_block(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    doc = tmp_path / 'doc.md'
    doc.write_text(
        'intro\n<!-- generated:spark-settings:start -->\nstale\n<!-- generated:spark-settings:end -->\noutro\n',
        encoding='utf-8',
    )
    assert dt.main(['--check', str(doc)]) == 1
    assert 'out of date' in capsys.readouterr().err
    assert dt.main(['--write', str(doc)]) == 0
    assert dt.main(['--check', str(doc)]) == 0
    text = doc.read_text(encoding='utf-8')
    assert text.startswith('intro\n') and text.endswith('outro\n')
    assert 'stale' not in text


def test_missing_markers_are_reported(tmp_path: Path) -> None:
    doc = tmp_path / 'doc.md'
    doc.write_text('no markers here\n', encoding='utf-8')
    assert dt.main(['--check', str(doc)]) == 1
    with pytest.raises(SystemExit):
        dt.main(['metadata', '--check', str(doc)])

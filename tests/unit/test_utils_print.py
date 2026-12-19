"""Tests for fabric_utils.utils.print helpers."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

import fabric_utils.utils.print as print_helpers


@pytest.fixture(autouse=True)
def _color_on():
    """Pin colour on so escape-code expectations hold when ``NO_COLOR`` is set on the machine."""
    print_helpers.set_color_enabled(True)
    yield
    print_helpers.set_color_enabled(None)


class FakeDataType:
    def __init__(self, label: str) -> None:
        self._label = label

    def simpleString(self) -> str:  # pragma: no cover - trivial getter
        return self._label


class FakeField(SimpleNamespace):
    def __init__(self, name: str, data_type: str, nullable: bool) -> None:
        super().__init__(
            name=name,
            dataType=FakeDataType(data_type),
            nullable=nullable,
        )


class FakeDataFrame:
    def __init__(self) -> None:
        fields = [
            FakeField('col_a', 'string', False),
            FakeField('col_b', 'int', True),
        ]
        self.schema = SimpleNamespace(fields=fields)


def test_get_color_code_handles_known_and_empty_colors() -> None:
    assert print_helpers.get_color_code('red') == '\033[31m'
    assert print_helpers.get_color_code(None) == ''
    assert print_helpers.get_color_code('') == ''


def test_get_color_code_rejects_unknown_color() -> None:
    with pytest.raises(ValueError, match=r'Unknown colour.*bright white'):
        print_helpers.get_color_code('grn')


def test_print_formatted_with_color_and_bold(capsys) -> None:
    print_helpers.print_formatted('hello', color='green', bold=True)
    captured = capsys.readouterr().out
    assert '\033[32m' in captured
    assert '\033[1m' in captured
    assert captured.endswith('\033[0m\n')


def test_print_col_keeps_space_when_left_label_exceeds_width(capsys) -> None:
    print_helpers.print_col('LongLabel', 'value', bold_left=False, col_width=3)
    assert capsys.readouterr().out == 'LongLabel value\n'


def test_print_dict_renders_aligned_columns(capsys) -> None:
    print_helpers.print_dict('Heading', {'alpha': 1, 'beta': 2}, min_width=5, max_width=10)
    output = capsys.readouterr().out
    assert '=== Heading' in output
    assert 'alpha' in output and 'beta' in output
    assert '<empty>' not in output


def test_print_fancy_schema_outputs_expected_lines(capsys) -> None:
    df = FakeDataFrame()
    print_helpers.print_fancy_schema(df, schema_prefix='stg', include_data_type=True)
    output = capsys.readouterr().out.splitlines()
    formatted = [line for line in output if line.startswith('"')]
    assert formatted == [
        '"stg.col_a", # data type: string, nullable: False',
        '"stg.col_b", # data type: int, nullable: True',
    ]


def test_print_distinct_types_lists_sorted_types(capsys) -> None:
    df = FakeDataFrame()
    print_helpers.print_distinct_types(df)
    output = capsys.readouterr().out.strip().splitlines()
    assert output[0] == 'Distinct data types:'
    assert output[1:] == ['  - int', '  - string']


def test_no_color_env_disables_codes(monkeypatch, capsys) -> None:
    monkeypatch.setenv('NO_COLOR', '1')
    print_helpers.set_color_enabled(None)
    assert print_helpers.color_enabled() is False
    print_helpers.print_formatted('plain', color='red', bold=True)
    print_helpers.print_col('left', 'right', color_left='green', bold_right=True)
    print_helpers.print_dict('Heading', {'key': 'value'})
    output = capsys.readouterr().out
    assert '\x1b[' not in output
    assert 'plain\n' in output
    assert 'key' in output

    print_helpers.set_color_enabled(True)
    print_helpers.print_formatted('styled', color='red')
    assert '\x1b[31m' in capsys.readouterr().out


def test_empty_no_color_keeps_colour(monkeypatch) -> None:
    monkeypatch.setenv('NO_COLOR', '')
    print_helpers.set_color_enabled(None)
    assert print_helpers.color_enabled() is True


def test_color_off_still_rejects_unknown_colour() -> None:
    print_helpers.set_color_enabled(False)
    assert print_helpers.get_color_code('red') == ''
    with pytest.raises(ValueError, match='Unknown colour'):
        print_helpers.get_color_code('grn')

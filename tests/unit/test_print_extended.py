"""Extended tests for fabric_utils.utils.print — cover uncovered helpers."""

from __future__ import annotations

import pytest

from fabric_utils.utils.print import (
    heading_lines,
    local_time_str,
    print_bold_heading,
    print_col,
    print_dict,
    print_error,
    print_exception_heading,
    print_separator,
    print_success,
    print_warning,
    set_color_enabled,
)


@pytest.fixture(autouse=True)
def _color_on():
    """Pin colour on so escape-code expectations hold when ``NO_COLOR`` is set on the machine."""
    set_color_enabled(True)
    yield
    set_color_enabled(None)


def test_local_time_str_returns_string():
    result = local_time_str()
    assert isinstance(result, str)
    # Should look like a datetime string
    assert len(result) == 19  # 'YYYY-MM-DD HH:MM:SS'


def test_local_time_str_custom_tz():
    result = local_time_str(tz_name='UTC')
    assert isinstance(result, str)


def test_print_bold_heading(capsys):
    print_bold_heading('Test Heading')
    captured = capsys.readouterr()
    assert 'Test Heading' in captured.out
    assert '=' in captured.out


def test_print_exception_heading(capsys):
    print_exception_heading()
    captured = capsys.readouterr()
    assert 'EXCEPTION' in captured.out


def test_print_col(capsys):
    print_col('Key', 'Value')
    captured = capsys.readouterr()
    assert 'Key' in captured.out
    assert 'Value' in captured.out


def test_print_col_with_colors(capsys):
    print_col('Left', 'Right', color_left='red', color_right='green', bold_right=True)
    captured = capsys.readouterr()
    assert 'Left' in captured.out
    assert 'Right' in captured.out


def test_print_success(capsys):
    print_success('It worked')
    captured = capsys.readouterr()
    assert 'SUCCESS: It worked' in captured.out


def test_print_error(capsys):
    print_error('It broke')
    captured = capsys.readouterr()
    assert 'ERROR: It broke' in captured.out


def test_print_separator_custom(capsys):
    print_separator('-', width=40, newline_before=False, newline_after=False)
    captured = capsys.readouterr()
    assert '-' * 40 in captured.out


def test_print_separator_with_color(capsys):
    print_separator(color='blue', bold=True)
    captured = capsys.readouterr()
    assert '=' in captured.out


def test_empty_separator_does_not_divide_by_zero(capsys):
    from fabric_utils.utils.print import separator_text

    assert separator_text('') == separator_text('=')
    print_separator('')
    assert '=' in capsys.readouterr().out


def test_multichar_separator_cut_to_width():
    from fabric_utils.utils.print import separator_text

    assert separator_text('-=', width=5) == '-=-=-'


def test_long_heading_wraps_without_truncation(capsys):
    from fabric_utils.utils.print import heading_lines

    words = ' '.join(f'word{i}' for i in range(40))
    print_bold_heading(words)
    assert 'word39' in capsys.readouterr().out
    assert all(len(line) <= 60 for line in heading_lines(words, width=60))
    assert heading_lines('x' * 200, width=50) == ['x' * 50] * 4


def test_local_time_uses_config_display_timezone():
    from dataclasses import replace

    from fabric_utils.metadata_conventions import DEFAULT_CONFIG
    from fabric_utils.utils.print import local_time_str

    utc = local_time_str(fmt='%H', config=replace(DEFAULT_CONFIG, display_timezone='UTC'))
    kiri = local_time_str(fmt='%H', config=replace(DEFAULT_CONFIG, display_timezone='Pacific/Kiritimati'))
    assert (int(kiri) - int(utc)) % 24 in (14, 13)


def test_print_warning(capsys):
    print_warning('check this')
    out = capsys.readouterr().out
    assert 'WARNING: check this' in out
    assert '\x1b[33m' in out


# ── edge cases ────────────────────────────────────────────────────────────


def test_heading_lines_empty_string():
    assert heading_lines('') == ['']


def test_heading_lines_wraps_long_line_without_truncating():
    text = 'word ' * 30
    lines = heading_lines(text, width=20)
    assert all(len(line) <= 20 for line in lines)
    assert ' '.join(lines).split() == text.split()


def test_heading_lines_keeps_embedded_newlines_and_blank_lines():
    assert heading_lines('first\n\nthird', width=20) == ['first', '', 'third']


def test_print_separator_without_newlines(capsys):
    print_separator('-', width=5, newline_before=False, newline_after=False)
    assert capsys.readouterr().out == '-----\n'


def test_print_col_zero_width_keeps_one_space(capsys):
    print_col('a', 'b', bold_left=False, col_width=0)
    assert capsys.readouterr().out == 'a b\n'


def test_print_dict_keys_longer_than_max_width(capsys):
    long_key = 'k' * 20
    print_dict('Heading', {long_key: 1, 'short': 2}, min_width=1, max_width=10)
    lines = [line for line in capsys.readouterr().out.splitlines() if long_key in line or 'short' in line]
    assert lines[0].endswith(f'{long_key}\x1b[0m 1')
    assert lines[1].endswith('short\x1b[0m' + ' ' * 5 + ' 2')

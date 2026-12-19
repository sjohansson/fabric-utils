"""ANSI-aware print helpers shared across Fabric notebooks.

This is the only module in the library allowed to call ``print()``; every other
module returns structured data (or logs) and lets notebooks render it here.

ANSI styling (colour and bold) is on by default. It is off when the ``NO_COLOR``
environment variable is set to a non-empty value (https://no-color.org), and
:func:`set_color_enabled` overrides both, for example in pipeline runs whose
output lands in driver logs.
"""

from __future__ import annotations

import os
import textwrap
from datetime import datetime
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Final
from zoneinfo import ZoneInfo

from fabric_utils.metadata_conventions import active_config

if TYPE_CHECKING:  # pragma: no cover - import guard for local tooling
    from collections.abc import Mapping

    from pyspark.sql import DataFrame

    from fabric_utils.metadata_conventions import MetadataConfig

__all__ = [
    'RULE_WIDTH',
    'color_enabled',
    'get_color_code',
    'heading_lines',
    'local_time_str',
    'print_bold',
    'print_bold_heading',
    'print_col',
    'print_dict',
    'print_distinct_types',
    'print_error',
    'print_exception_heading',
    'print_fancy_schema',
    'print_formatted',
    'print_separator',
    'print_success',
    'print_warning',
    'separator_text',
    'set_color_enabled',
]

#: Width of the horizontal rules in notebook output and text reports.
RULE_WIDTH: Final[int] = 80

_RESET_CODE: Final[str] = '\033[0m'
_BOLD_CODE: Final[str] = '\033[1m'
_HEADING_WIDTH: Final[int] = 72
_COLOR_CODES: Final[Mapping[str, str]] = MappingProxyType(
    {
        'black': '\033[30m',
        'red': '\033[31m',
        'green': '\033[32m',
        'yellow': '\033[33m',
        'blue': '\033[34m',
        'magenta': '\033[35m',
        'cyan': '\033[36m',
        'white': '\033[37m',
        'bright black': '\033[90m',
        'bright red': '\033[91m',
        'bright green': '\033[92m',
        'bright yellow': '\033[93m',
        'bright blue': '\033[94m',
        'bright magenta': '\033[95m',
        'bright cyan': '\033[96m',
        'bright white': '\033[97m',
    }
)


_color_enabled: bool | None = None


def set_color_enabled(enabled: bool | None) -> None:
    """Switch ANSI colour and bold styling on (``True``) or off (``False``) for every print helper.

    ``None`` restores the default: on unless the ``NO_COLOR`` environment variable is set.
    """
    global _color_enabled
    _color_enabled = enabled


def color_enabled() -> bool:
    """Return whether the print helpers emit ANSI escape codes (see :func:`set_color_enabled`)."""
    if _color_enabled is not None:
        return _color_enabled
    return not os.environ.get('NO_COLOR')


def _style(code: str) -> str:
    """Return ``code`` when styling is on, else an empty string."""
    return code if color_enabled() else ''


def get_color_code(color: str | None) -> str:
    """Return the ANSI escape sequence for ``color``, or ``''`` when ``color`` is empty or colour is off.

    Unknown names raise ``ValueError`` even when colour is off, so typos surface everywhere.
    """
    if not color:
        return ''
    normalized = color.lower()
    try:
        code = _COLOR_CODES[normalized]
    except KeyError as exc:
        raise ValueError(f'Unknown colour {color!r}; use one of {sorted(_COLOR_CODES)}') from exc
    return _style(code)


def local_time_str(
    *,
    tz_name: str | None = None,
    fmt: str = '%Y-%m-%d %H:%M:%S',
    config: MetadataConfig | None = None,
) -> str:
    """Return the current time formatted per ``fmt`` in the display time zone.

    Parameters
    ----------
    tz_name : str | None
        IANA zone name. Defaults to ``config.display_timezone``.
    fmt : str
        ``strftime`` format.
    config : MetadataConfig | None
        Conventions supplying the default zone (the active config when omitted).
    """
    cfg = config if config is not None else active_config()
    zone = tz_name or cfg.display_timezone
    return datetime.now(tz=ZoneInfo(zone)).strftime(fmt)


def print_formatted(message: str, color: str | None = None, bold: bool = False) -> None:
    """Print ``message`` with optional color and bold styling."""
    bold_code = _style(_BOLD_CODE) if bold else ''
    color_code = get_color_code(color)
    reset_code = _RESET_CODE if (color_code or bold_code) else ''
    print(f'{color_code}{bold_code}{message}{reset_code}')


def print_bold(output: str) -> None:
    """Print ``output`` in bold using ANSI escape sequences."""
    print_formatted(output, bold=True)


def heading_lines(output: str, *, width: int = _HEADING_WIDTH) -> list[str]:
    """Wrap ``output`` into heading lines of at most ``width`` characters (never truncates)."""
    width = max(width, 1)
    wrapped: list[str] = []
    for paragraph in output.splitlines() or ['']:
        wrapped.extend(textwrap.wrap(paragraph, width=width, break_long_words=True) or [''])
    return wrapped


def print_bold_heading(output: str, color: str | None = None, bold: bool = True) -> None:
    """Render a bold heading bounded by separators; long headings wrap instead of being cut."""
    print_formatted('\n' + '=' * RULE_WIDTH, color=color, bold=bold)
    for line in heading_lines(output):
        print_formatted(f'=== {line.ljust(_HEADING_WIDTH)} ===', color=color, bold=bold)
    print_formatted('=' * RULE_WIDTH + '\n', color=color, bold=bold)


def print_exception_heading() -> None:
    """Highlight an exception boundary in bold red text."""
    print_bold_heading(
        '!!!! EXCEPTION !! EXCEPTION !! EXCEPTION !! EXCEPTION !! EXCEPTION !!!!',
        color='red',
        bold=True,
    )


def print_fancy_schema(
    df: DataFrame,
    *,
    schema_prefix: str | None = None,
    include_data_type: bool = False,
) -> None:
    """Print the schema as a list of column names, optionally with type metadata."""
    prefix = f'{schema_prefix}.' if schema_prefix else ''
    lines = []
    for field in df.schema.fields:
        suffix = ''
        if include_data_type:
            suffix = f' # data type: {field.dataType.simpleString()}, nullable: {field.nullable}'
        lines.append(f'"{prefix}{field.name}",{suffix}')
    print()
    for line in lines:
        print(line)
    print()


def print_dict(
    heading: str,
    values: Mapping[str, Any],
    *,
    min_width: int = 28,
    max_width: int = 80,
) -> None:
    """Print a dictionary in aligned columns below a heading."""
    print_bold_heading(heading)
    if not values:
        print_formatted('<empty>')
        print_separator()
        return

    width = max(len(key) for key in values)
    width = min(max(width, min_width), max_width)
    for key, value in values.items():
        padding = ' ' * max(width - len(key), 0)
        print(f'{_style(_BOLD_CODE)}{key}{_style(_RESET_CODE)}{padding} {value}')
    print_separator()


def separator_text(separator_character: str = '=', *, width: int = RULE_WIDTH) -> str:
    """Return a horizontal rule of exactly ``width`` characters built from ``separator_character``.

    An empty separator falls back to ``'='``; multi-character separators are
    repeated and cut to ``width``.
    """
    unit = separator_character or '='
    width = max(width, 1)
    return (unit * (width // len(unit) + 1))[:width]


def print_separator(
    separator_character: str = '=',
    *,
    width: int = RULE_WIDTH,
    newline_before: bool = True,
    newline_after: bool = True,
    color: str | None = None,
    bold: bool = False,
) -> None:
    """Print a repeated ``separator_character`` to form a horizontal rule."""
    prefix = '\n' if newline_before else ''
    suffix = '\n' if newline_after else ''
    print_formatted(f'{prefix}{separator_text(separator_character, width=width)}{suffix}', color=color, bold=bold)


def print_col(
    left_col: str,
    right_col: str,
    *,
    bold_left: bool = True,
    bold_right: bool = False,
    color_left: str | None = None,
    color_right: str | None = None,
    col_width: int = 30,
) -> None:
    """Print two columns with optional styling on each side."""
    col_width = max(col_width, 0)
    left_padding = ' ' * max(col_width - len(left_col), 1)
    bold = _style(_BOLD_CODE)
    reset = _style(_RESET_CODE)
    left = f'{get_color_code(color_left)}{bold if bold_left else ""}{left_col}'
    left += reset if (bold_left or color_left) else ''
    right = f'{get_color_code(color_right)}{bold if bold_right else ""}{right_col}'
    right += reset if (bold_right or color_right) else ''
    print(f'{left}{left_padding}{right}')


def print_success(message: str) -> None:
    """Print a green, bold success message."""
    print_formatted(f'SUCCESS: {message}', color='green', bold=True)


def print_warning(message: str) -> None:
    """Print a yellow, bold warning message."""
    print_formatted(f'WARNING: {message}', color='yellow', bold=True)


def print_error(message: str) -> None:
    """Print a red, bold error message."""
    print_formatted(f'ERROR: {message}', color='red', bold=True)


def print_distinct_types(df: DataFrame) -> None:
    """Print the distinct Spark data types present in ``df``."""
    types = sorted({field.dataType.simpleString() for field in df.schema.fields})
    print('Distinct data types:')
    for dtype in types:
        print(f'  - {dtype}')

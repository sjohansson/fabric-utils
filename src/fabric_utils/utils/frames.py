"""DataFrame helpers for counting safely, sanitizing column names and schema checks.

PySpark is imported inside functions so this module can be imported without a
Spark session.
"""

from __future__ import annotations

import re
from collections import Counter
from typing import TYPE_CHECKING, Final

from fabric_utils.metadata_conventions import active_config
from fabric_utils.utils.print import (
    print_bold_heading,
    print_col,
    print_formatted,
    print_separator,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

    from pyspark.sql import DataFrame

    from fabric_utils.metadata_conventions import MetadataConfig

__all__ = [
    'create_safe_column_name',
    'create_safe_column_names',
    'get_duplicate_columns',
    'print_duplicate_columns',
    'proper_order_columns',
    'safe_count',
    'schema_check',
]

# Replacement configuration -------------------------------------------------

_REPLACEMENT_CHARACTER: Final[str] = '_'
_CHARACTERS_TO_REPLACE: Final[tuple[str, ...]] = (
    ' ',
    ',',
    ';',
    ':',
    '{',
    '}',
    '(',
    ')',
    '=',
    "'",
    '"',
    '`',
    '!',
    '@',
    '#',
    '$',
    '%',
    '^',
    '&',
    '*',
    '+',
    '/',
    '\\',
    '[',
    ']',
    '<',
    '>',
    '?',
    '|',
    '~',
    '\n',
    '\t',
    '\r',
    '.',
    '-',
)
_UNSAFE_CHARACTERS_RX: Final[re.Pattern[str]] = re.compile(f'[{re.escape("".join(_CHARACTERS_TO_REPLACE))}]')


def _unsafe_characters(column_name: str) -> list[str]:
    """Return the distinct characters in ``column_name`` that :func:`create_safe_column_name` replaces."""
    return list(dict.fromkeys(_UNSAFE_CHARACTERS_RX.findall(column_name)))


# ── Counting and column hygiene ───────────────────────────────────────────


def safe_count(df: DataFrame) -> int:
    """Count rows while avoiding wide projections."""
    from pyspark.sql import functions as F

    return int(df.select(F.count(F.lit(1))).collect()[0][0])


def create_safe_column_name(column_name: str, *, trim: bool = True) -> str:
    """Return a Delta-safe column name by replacing unsupported characters.

    Rules, applied in this order:

    1. With ``trim=True`` leading and trailing whitespace is removed.
    2. A leading ``__`` prefix is kept as it is (it marks technical columns) and the rest is sanitized.
    3. Each unsafe character becomes ``_``: whitespace and line breaks, ``.`` and ``-``, quotes and the
       punctuation ``,;:{}()=!@#$%^&*+/[]<>?|~`` and the backslash. The list is wider than Delta's own
       forbidden set (space, comma, semicolon, braces, parentheses, newline, tab, equals) on purpose, so the
       names are also safe in Spark SQL and the SQL analytics endpoint without quoting.
    4. With ``trim=True`` runs of ``_`` collapse to one and ``_`` at the start and end is stripped.
    5. A name that starts with a digit gets ``col`` in front (not after a kept ``__`` prefix).
    6. A name with nothing left raises ``ValueError``.

    Parameters
    ----------
    column_name : str
        The original column name to sanitize.
    trim : bool, optional
        If True, trim whitespace from start/end and consolidate consecutive underscores (default: True).

    Returns
    -------
    str
        A Delta-safe column name.

    Examples
    --------
    >>> create_safe_column_name(' Order Date (UTC) ')
    'Order_Date_UTC'
    >>> create_safe_column_name('2024-sales')
    'col2024_sales'
    >>> create_safe_column_name('__row_id')
    '__row_id'
    >>> create_safe_column_name('__2024_total')
    '__2024_total'
    >>> create_safe_column_name('a..b', trim=False)
    'a__b'
    """
    safe_name = column_name.strip() if trim else column_name
    prefix = '__' if safe_name.startswith('__') else ''
    safe_name = safe_name[len(prefix) :]
    safe_name = _UNSAFE_CHARACTERS_RX.sub(_REPLACEMENT_CHARACTER, safe_name)

    if trim:
        safe_name = re.sub(r'_+', '_', safe_name).strip('_')

    if not safe_name:
        raise ValueError(f'Column name {column_name!r} contains no characters that are valid in a Delta column name')

    if not prefix and safe_name[0].isdigit():
        safe_name = f'col{safe_name}'

    return prefix + safe_name


def create_safe_column_names(df: DataFrame, *, trim: bool = True) -> DataFrame:
    """Return a new DataFrame with all columns sanitized for Delta tables.

    Each name follows the rules of :func:`create_safe_column_name`. After renaming, names are compared
    case-insensitively, because Delta treats ``Id`` and ``ID`` as the same column; a collision raises
    ``ValueError`` listing the original names.

    Parameters
    ----------
    df : DataFrame
        The DataFrame to sanitize column names for.
    trim : bool, optional
        If True, trim whitespace and consolidate consecutive underscores (default: True).

    Returns
    -------
    DataFrame
        DataFrame with sanitized column names.

    Raises
    ------
    ValueError
        If duplicate column names are detected after sanitization.

    Examples
    --------
    >>> df = spark.createDataFrame([(1, 2)], ['Order Id', '2024-total'])  # doctest: +SKIP
    >>> create_safe_column_names(df).columns  # doctest: +SKIP
    ['Order_Id', 'col2024_total']
    """
    safe_names = [create_safe_column_name(col, trim=trim) for col in df.columns]

    name_counts = Counter(name.lower() for name in safe_names)
    duplicates = [name for name, count in name_counts.items() if count > 1]
    if duplicates:
        collision_details = []
        for dup_name in duplicates:
            original_cols = [
                original for original, safe in zip(df.columns, safe_names, strict=True) if safe.lower() == dup_name
            ]
            collision_details.append(f"  '{dup_name}' <- {original_cols}")
        raise ValueError('Duplicate column names detected after sanitization:\n' + '\n'.join(collision_details))

    return df.toDF(*safe_names)


def get_duplicate_columns(df: DataFrame) -> list[str]:
    """Return a list of column names that appear more than once."""
    column_counts = Counter(name.lower() for name in df.columns)
    return [name for name in df.columns if column_counts[name.lower()] > 1]


def print_duplicate_columns(df: DataFrame) -> None:
    """Print a summary of duplicate column names in ``df``."""
    duplicates = get_duplicate_columns(df)
    print_bold_heading('Duplicate column names check')
    if duplicates:
        print_formatted('Duplicate column names found', color='red', bold=True)
        for name in duplicates:
            print_formatted(f'  - {name}')
    else:
        print_col('All good', 'no duplicates found', col_width=20, color_left='green', bold_left=True)


# ── Schema check ──────────────────────────────────────────────────────────


def schema_check(
    df: DataFrame,
    df_name: str = '',
    check_frame_contents: bool = True,
    full_row_count: bool = False,
) -> None:
    """Print a quick health report for a DataFrame in a notebook.

    The report has these lines (colours: green is fine, yellow needs a look, red is an error, blue was skipped):

    * ``number of columns`` is the column count.
    * One line per schema issue found by :func:`~fabric_utils.utils.schema_validate.validate_schema`
      (``rule: column`` and the message), or ``schema validation: LGTM, no issues found``. The rules cover
      types (floats, void, decimal scale, types the SQL analytics endpoint cannot read), temporal naming,
      case-insensitive duplicates and column names (characters that are not valid in Delta, names longer
      than 128 characters).
    * ``frame contents`` says whether at least one row exists (it reads one row with ``take(1)``), or
      ``skipping row check`` when ``check_frame_contents=False``.
    * ``full row count`` shows the exact count when ``full_row_count=True`` (this runs a full job), else
      ``skipping full row count``.

    Parameters
    ----------
    df : DataFrame
        The frame to check.
    df_name : str
        Name shown in the heading.
    check_frame_contents : bool
        Check that the frame has at least one row.
    full_row_count : bool
        Count every row (costly on large frames).

    Examples
    --------
    >>> schema_check(df, 'sales')  # doctest: +SKIP
    """
    from fabric_utils.utils.schema_validate import Severity, validate_schema

    heading = f"Schema check frame: '{df_name}'" if df_name else 'Schema check'
    print_bold_heading(heading)

    col_width = 30
    report = validate_schema(df.schema, df_name)
    print_col('number of columns:', f'{len(df.columns)}', col_width=col_width)
    if report.issues:
        colors = {Severity.ERROR: 'red', Severity.WARNING: 'yellow', Severity.INFO: 'blue'}
        for issue in report.issues:
            color = colors[issue.severity]
            print_col(
                f'{issue.rule}: {issue.column}',
                f'{issue.data_type}: {issue.message}',
                col_width=col_width,
                color_left=color,
                color_right=color,
                bold_left=True,
            )
    else:
        print_col(
            'schema validation:',
            'LGTM, no issues found',
            col_width=col_width,
            color_left='green',
            color_right='green',
            bold_left=True,
        )

    row_count: int | None = None
    has_rows: bool | None = None
    if full_row_count:
        row_count = safe_count(df)
        has_rows = row_count > 0
    elif check_frame_contents:
        has_rows = bool(df.take(1))

    if check_frame_contents:
        if has_rows:
            print_col(
                'frame contents:',
                'LGTM, at least 1 row present',
                col_width=col_width,
                color_left='green',
                color_right='green',
            )
        else:
            print_col('frame contents:', 'empty', col_width=col_width, color_left='yellow', color_right='yellow')
    else:
        print_col('frame contents:', 'skipping row check', col_width=col_width, color_left='blue', color_right='blue')

    if row_count is not None:
        label = 'NOTE' if row_count == 0 else 'LGTM'
        color = 'yellow' if row_count == 0 else 'green'
        print_col(
            'full row count:', f'{label}, rc {row_count:,}', col_width=col_width, color_left=color, color_right=color
        )
    else:
        print_col(
            'full row count:', 'skipping full row count', col_width=col_width, color_left='blue', color_right='blue'
        )

    print_separator()


def proper_order_columns(
    df: DataFrame,
    primary_keys: Sequence[str] | None = None,
    primary_key_components: Sequence[str] | None = None,
    metadata_column_order: Sequence[str] | None = None,
    *,
    strict: bool = True,
    config: MetadataConfig | None = None,
) -> DataFrame:
    """Reorder DataFrame columns.

    Logical grouping/order of columns:

    1. Primary key column (BK)
    2. Primary key components (grain definition) (if relevant)
    3. Metadata columns (``metadata_column_order``, by default the PSA columns of ``config``)
    4. Remaining business/attribute columns

    Requested names are matched case-insensitively, as Spark resolves columns, and the frame's own
    spelling is kept. A name listed more than once is placed at its first position.

    Parameters
    ----------
    df : DataFrame
        The DataFrame to reorder columns for.
    primary_keys : Sequence[str], optional
        Primary key column names.
    primary_key_components : Sequence[str], optional
        Primary key component column names.
    metadata_column_order : Sequence[str], optional
        Metadata column names in their preferred order. ``None`` uses
        ``config.psa_column_order()``; names from that default list that are not in the
        frame are ignored. Pass ``[]`` to place no metadata columns.
    strict : bool, default True
        Raise when a name in ``primary_keys``, ``primary_key_components`` or an explicit
        ``metadata_column_order`` is not in the frame. ``strict=False`` skips such names,
        for callers that pass superset lists.
    config : MetadataConfig, optional
        Naming configuration for the default metadata order. Defaults to ``active_config()``.

    Returns
    -------
    DataFrame
        DataFrame with columns reordered according to the specification.

    Raises
    ------
    ValueError
        If the frame has duplicate column names (compared case-insensitively), or, with
        ``strict=True``, if a requested column is not in the frame.
    """
    duplicates = get_duplicate_columns(df)
    if duplicates:
        raise ValueError(f'DataFrame has duplicate column names: {duplicates}; rename them before reordering')

    by_fold = {name.casefold(): name for name in df.columns}
    unknown: list[str] = []

    def _resolve(names: Sequence[str] | None, *, ignore_unknown: bool) -> list[str]:
        resolved: list[str] = []
        for name in names or ():
            column = by_fold.get(name.casefold())
            if column is not None:
                resolved.append(column)
            elif not ignore_unknown:
                unknown.append(name)
        return resolved

    keys = _resolve(primary_keys, ignore_unknown=not strict)
    components = _resolve(primary_key_components, ignore_unknown=not strict)
    if metadata_column_order is None:
        cfg = config if config is not None else active_config()
        metadata = _resolve(cfg.psa_column_order(), ignore_unknown=True)
    else:
        metadata = _resolve(metadata_column_order, ignore_unknown=not strict)
    if unknown:
        raise ValueError(f'Columns not in DataFrame: {unknown}')

    ordered = list(dict.fromkeys((*keys, *components, *metadata, *df.columns)))

    from pyspark.sql import functions as F

    return df.select(*[F.col('`' + name.replace('`', '``') + '`') for name in ordered])

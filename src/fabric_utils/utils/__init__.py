"""Notebook utility helpers (dates, strings, validation, print, frames, schema, Delta).

Injected by ``fabric_utils.autorun.inject`` as the ``utils`` namespace.
Importing this package is Spark-free: every symbol is resolved lazily on
first access (PEP 562), so lightweight helpers such as ``slugify`` or
``parse_iso_utc`` never trigger a PySpark import.

Key Vault helpers remain available from ``fabric_utils.utils.keyvault`` and
are injected by ``autorun`` when selected.
"""

from __future__ import annotations

from importlib import import_module
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # pragma: no cover - import-time only hints
    from .dates import iso_utc, now_utc, parse_iso_utc, to_utc_ts_expr
    from .delta import (
        TableExistenceCheck,
        create_psa_current_mlv,
        refresh_delta_table_stats,
        refresh_mlv,
        table_exists_and_has_rows,
    )
    from .frames import (
        create_safe_column_name,
        create_safe_column_names,
        get_duplicate_columns,
        print_duplicate_columns,
        proper_order_columns,
        safe_count,
        schema_check,
    )
    from .print import (
        color_enabled,
        get_color_code,
        heading_lines,
        local_time_str,
        print_bold,
        print_bold_heading,
        print_col,
        print_dict,
        print_distinct_types,
        print_error,
        print_exception_heading,
        print_fancy_schema,
        print_formatted,
        print_separator,
        print_success,
        print_warning,
        separator_text,
        set_color_enabled,
    )
    from .schema_compare import (
        ChangeType,
        ColumnDiff,
        CompareResult,
        DriftStatus,
        TableComparison,
        compare_schemas,
        compare_table_sets,
    )
    from .schema_validate import ColumnIssue, Severity, ValidationReport, validate_schema
    from .strings import coalesce_str, slugify
    from .validation import coerce_int, coerce_utc_timestamp

__all__ = [
    'ChangeType',
    'ColumnDiff',
    'ColumnIssue',
    'CompareResult',
    'DriftStatus',
    'Severity',
    'TableComparison',
    'TableExistenceCheck',
    'ValidationReport',
    'coalesce_str',
    'coerce_int',
    'coerce_utc_timestamp',
    'color_enabled',
    'compare_schemas',
    'compare_table_sets',
    'create_psa_current_mlv',
    'create_safe_column_name',
    'create_safe_column_names',
    'get_color_code',
    'get_duplicate_columns',
    'heading_lines',
    'iso_utc',
    'local_time_str',
    'now_utc',
    'parse_iso_utc',
    'print_bold',
    'print_bold_heading',
    'print_col',
    'print_dict',
    'print_distinct_types',
    'print_duplicate_columns',
    'print_error',
    'print_exception_heading',
    'print_fancy_schema',
    'print_formatted',
    'print_separator',
    'print_success',
    'print_warning',
    'proper_order_columns',
    'refresh_delta_table_stats',
    'refresh_mlv',
    'safe_count',
    'schema_check',
    'separator_text',
    'set_color_enabled',
    'slugify',
    'table_exists_and_has_rows',
    'to_utc_ts_expr',
    'validate_schema',
]

# name → module (relative to this package)
_LAZY_ATTRS: dict[str, str] = {
    'iso_utc': 'dates',
    'now_utc': 'dates',
    'parse_iso_utc': 'dates',
    'to_utc_ts_expr': 'dates',
    'TableExistenceCheck': 'delta',
    'create_psa_current_mlv': 'delta',
    'refresh_delta_table_stats': 'delta',
    'refresh_mlv': 'delta',
    'table_exists_and_has_rows': 'delta',
    'create_safe_column_name': 'frames',
    'create_safe_column_names': 'frames',
    'get_duplicate_columns': 'frames',
    'print_duplicate_columns': 'frames',
    'proper_order_columns': 'frames',
    'safe_count': 'frames',
    'schema_check': 'frames',
    'color_enabled': 'print',
    'get_color_code': 'print',
    'heading_lines': 'print',
    'local_time_str': 'print',
    'print_bold': 'print',
    'print_bold_heading': 'print',
    'print_col': 'print',
    'print_dict': 'print',
    'print_distinct_types': 'print',
    'print_error': 'print',
    'print_exception_heading': 'print',
    'print_fancy_schema': 'print',
    'print_formatted': 'print',
    'print_separator': 'print',
    'print_success': 'print',
    'print_warning': 'print',
    'separator_text': 'print',
    'set_color_enabled': 'print',
    'ChangeType': 'schema_compare',
    'ColumnDiff': 'schema_compare',
    'CompareResult': 'schema_compare',
    'DriftStatus': 'schema_compare',
    'TableComparison': 'schema_compare',
    'compare_schemas': 'schema_compare',
    'compare_table_sets': 'schema_compare',
    'ColumnIssue': 'schema_validate',
    'Severity': 'schema_validate',
    'ValidationReport': 'schema_validate',
    'validate_schema': 'schema_validate',
    'coalesce_str': 'strings',
    'slugify': 'strings',
    'coerce_int': 'validation',
    'coerce_utc_timestamp': 'validation',
}


def __getattr__(name: str) -> Any:
    """Lazily import utility helpers as they are accessed."""
    module_name = _LAZY_ATTRS.get(name)
    if not module_name:
        raise AttributeError(f"module '{__name__}' has no attribute '{name}'")

    module = import_module(f'.{module_name}', __name__)
    value = getattr(module, name)
    globals()[name] = value  # cache for future lookups
    return value


def __dir__() -> list[str]:
    """Expose lazy names to ``dir()`` / tab completion."""
    return sorted(set(globals()) | set(__all__))

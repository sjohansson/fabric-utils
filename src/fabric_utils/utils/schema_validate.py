"""Configurable schema validation rules for Delta Lake tables.

Validates column data types against common quality rules. PySpark must be
installed for the type classes, but no Spark session or Fabric runtime is
required.

Complements the existing :func:`~fabric_utils.utils.frames.schema_check`
which prints to stdout.  This module returns structured results with severity
levels for programmatic use; render them with :meth:`ValidationReport.render`
or :meth:`ValidationReport.to_markdown`.
"""

from __future__ import annotations

import re
from collections import Counter
from dataclasses import dataclass, field
from enum import Enum
from typing import TYPE_CHECKING, Any

from fabric_utils.utils.print import RULE_WIDTH

if TYPE_CHECKING:
    from pyspark.sql.types import DataType, StructType

__all__ = [
    'ColumnIssue',
    'Severity',
    'ValidationReport',
    'validate_schema',
]


class Severity(Enum):
    """Severity level for a schema validation issue."""

    ERROR = 'ERROR'
    WARNING = 'WARN'
    INFO = 'INFO'


@dataclass(frozen=True)
class ColumnIssue:
    """A single validation issue found on a column."""

    table: str
    column: str
    rule: str
    severity: Severity
    message: str
    data_type: str


@dataclass
class ValidationReport:
    """Aggregate result from validating one or more table schemas."""

    issues: list[ColumnIssue] = field(default_factory=list)
    tables_scanned: int = 0
    columns_scanned: int = 0

    @property
    def error_count(self) -> int:
        """Number of ERROR-severity issues."""
        return sum(1 for i in self.issues if i.severity == Severity.ERROR)

    @property
    def warning_count(self) -> int:
        """Number of WARNING-severity issues."""
        return sum(1 for i in self.issues if i.severity == Severity.WARNING)

    @property
    def is_clean(self) -> bool:
        """Return ``True`` if no errors or warnings were found."""
        return self.error_count == 0 and self.warning_count == 0

    def _grouped(self) -> dict[str, list[ColumnIssue]]:
        grouped: dict[str, list[ColumnIssue]] = {}
        for issue in self.issues:
            grouped.setdefault(issue.table, []).append(issue)
        return grouped

    def render(self, *, only_issues: bool = False) -> str:
        """Return a plain-text validation report.

        Parameters
        ----------
        only_issues : bool
            If ``True``, omit the "all passed" line when no issues are found.
        """
        rule = '=' * RULE_WIDTH
        lines = [
            rule,
            '  SCHEMA VALIDATION REPORT',
            rule,
            f'  Tables scanned:   {self.tables_scanned}',
            f'  Columns scanned:  {self.columns_scanned}',
            f'  Errors:           {self.error_count}',
            f'  Warnings:         {self.warning_count}',
            rule,
            '',
        ]
        if not self.issues:
            if not only_issues:
                lines.append('  All columns passed validation.')
            return '\n'.join(lines)

        grouped = self._grouped()
        for table_name in sorted(grouped):
            lines.append(f'  {table_name}')
            for issue in grouped[table_name]:
                lines.append(f'    [{issue.severity.value:5s}] {issue.column} ({issue.data_type}): {issue.message}')
            lines.append('')
        return '\n'.join(lines).rstrip()

    def to_markdown(self) -> str:
        """Return the report as GitHub-flavoured Markdown (summary table + one issue table per schema)."""
        lines = [
            '### Schema validation report',
            '',
            '| Metric | Count |',
            '| --- | ---: |',
            f'| Tables scanned | {self.tables_scanned} |',
            f'| Columns scanned | {self.columns_scanned} |',
            f'| Errors | {self.error_count} |',
            f'| Warnings | {self.warning_count} |',
            '',
        ]
        if not self.issues:
            lines.append('All columns passed validation.')
            return '\n'.join(lines) + '\n'
        grouped = self._grouped()
        for table_name in sorted(grouped):
            lines.extend(
                [
                    f'**{table_name or "(unnamed)"}**',
                    '',
                    '| Severity | Column | Type | Rule | Message |',
                    '| --- | --- | --- | --- | --- |',
                ]
            )
            lines.extend(
                f'| {i.severity.value} | `{i.column}` | `{i.data_type}` | {i.rule} | {i.message} |'
                for i in grouped[table_name]
            )
            lines.append('')
        return '\n'.join(lines).rstrip() + '\n'

    def print_report(self, *, only_issues: bool = False) -> None:
        """Print :meth:`render` through ``fabric_utils.utils.print`` (notebook convenience)."""
        from fabric_utils.utils.print import print_formatted

        print_formatted(self.render(only_issues=only_issues))

    def to_list(self) -> list[dict[str, Any]]:
        """Serialise all issues to a list of plain dictionaries."""
        return [
            {
                'table': i.table,
                'column': i.column,
                'rule': i.rule,
                'severity': i.severity.value,
                'message': i.message,
                'data_type': i.data_type,
            }
            for i in self.issues
        ]


# ── Column name patterns ─────────────────────────────────────────────────

_TIMESTAMP_SUFFIXES = re.compile(r'(?:_|^)(?:timestamp|datetime|time|ts)$', re.IGNORECASE)
_TIMESTAMP_CAMEL_SUFFIX = re.compile(r'[a-z0-9](Timestamp|DateTime|Datetime|Time)$')
_DATE_SUFFIX = re.compile(r'(?:_|^)date$', re.IGNORECASE)
_DATE_CAMEL_SUFFIX = re.compile(r'[a-z0-9]Date$')


def _col_suggests_timestamp(name: str, naming_exceptions: frozenset[str]) -> bool:
    if name.lower() in naming_exceptions:
        return False
    return bool(_TIMESTAMP_SUFFIXES.search(name) or _TIMESTAMP_CAMEL_SUFFIX.search(name))


def _col_suggests_date(name: str) -> bool:
    return bool(_DATE_SUFFIX.search(name) or _DATE_CAMEL_SUFFIX.search(name))


# SQL analytics endpoint identifier limit.
_MAX_COLUMN_NAME_LENGTH = 128

# ── Core validation ──────────────────────────────────────────────────────


def _validate_name(table: str, col_name: str, name: str, type_str: str, issues: list[ColumnIssue]) -> None:
    from fabric_utils.utils.frames import _unsafe_characters

    unsafe = _unsafe_characters(name)
    if unsafe:
        issues.append(
            ColumnIssue(
                table,
                col_name,
                'unsafe_column_name',
                Severity.ERROR,
                f'Column name contains characters that are not valid in a Delta table ({", ".join(map(repr, unsafe))});'
                ' see utils.create_safe_column_names',
                type_str,
            )
        )
    if len(name) > _MAX_COLUMN_NAME_LENGTH:
        issues.append(
            ColumnIssue(
                table,
                col_name,
                'column_name_length',
                Severity.WARNING,
                f'Column name has {len(name)} characters; the SQL analytics endpoint allows {_MAX_COLUMN_NAME_LENGTH}',
                type_str,
            )
        )


def _validate_column(
    table: str,
    col_name: str,
    naming_name: str,
    col_type: DataType,
    *,
    max_decimal_scale: int,
    warn_sql_endpoint: bool,
    float_severity: Severity,
    naming_exceptions: frozenset[str],
    check_names: bool,
    issues: list[ColumnIssue],
) -> None:
    from pyspark.sql import types as T

    type_str = col_type.simpleString()

    # Rules: column name is Delta-safe and fits the SQL analytics endpoint
    if check_names and naming_name:
        _validate_name(table, col_name, naming_name, type_str, issues)

    # Rule: no null/void types
    if isinstance(col_type, T.NullType):
        issues.append(
            ColumnIssue(
                table, col_name, 'no_null_type', Severity.ERROR, 'NullType/void columns are not allowed', type_str
            )
        )

    # Rule: no floats or doubles
    if isinstance(col_type, (T.FloatType, T.DoubleType)):
        issues.append(
            ColumnIssue(
                table,
                col_name,
                'no_float',
                float_severity,
                f"Floating-point type '{type_str}': use DecimalType for exact values.",
                type_str,
            )
        )

    # Rule: decimal sanity
    if isinstance(col_type, T.DecimalType):
        p, s = col_type.precision, col_type.scale
        if s > p:
            issues.append(
                ColumnIssue(
                    table,
                    col_name,
                    'decimal_scale_gt_precision',
                    Severity.ERROR,
                    f'Scale ({s}) exceeds precision ({p})',
                    type_str,
                )
            )
        elif s > max_decimal_scale:
            ratio = s / p if p > 0 else 1.0
            severity = Severity.ERROR if ratio > 0.8 else Severity.WARNING
            issues.append(
                ColumnIssue(
                    table,
                    col_name,
                    'decimal_high_scale',
                    severity,
                    f'High scale: DECIMAL({p},{s}) — scale {s} exceeds threshold {max_decimal_scale}',
                    type_str,
                )
            )

    # Rule: temporal naming conventions
    timestamp_types = (T.TimestampType, T.TimestampNTZType)
    time_type = getattr(T, 'TimeType', None)
    if time_type is not None:
        timestamp_types += (time_type,)
    if _col_suggests_timestamp(naming_name, naming_exceptions) and not isinstance(col_type, timestamp_types):
        issues.append(
            ColumnIssue(
                table,
                col_name,
                'timestamp_naming',
                Severity.WARNING,
                f"Column name suggests a timestamp but type is '{type_str}'",
                type_str,
            )
        )

    if _col_suggests_date(naming_name) and not isinstance(col_type, T.DateType):
        if isinstance(col_type, (T.TimestampType, T.TimestampNTZType)):
            issues.append(
                ColumnIssue(
                    table,
                    col_name,
                    'date_naming',
                    Severity.INFO,
                    f"Column name suggests a date but type is '{type_str}'"
                    ' — consider DateType if time component is unused',
                    type_str,
                )
            )
        else:
            issues.append(
                ColumnIssue(
                    table,
                    col_name,
                    'date_naming',
                    Severity.WARNING,
                    f"Column name suggests a date but type is '{type_str}'",
                    type_str,
                )
            )

    # Rule: SQL Analytics Endpoint compatibility
    sql_endpoint_types = (T.StructType, T.MapType, T.ArrayType, T.TimestampNTZType)
    variant_type = getattr(T, 'VariantType', None)
    if variant_type is not None:
        sql_endpoint_types += (variant_type,)
    if warn_sql_endpoint and isinstance(col_type, sql_endpoint_types):
        issues.append(
            ColumnIssue(
                table,
                col_name,
                'sql_endpoint_unsupported',
                Severity.WARNING,
                f"Type '{type_str}' is not readable by the SQL analytics endpoint or Direct Lake",
                type_str,
            )
        )


def validate_schema(
    schema: StructType,
    table_name: str = '',
    *,
    max_decimal_scale: int = 10,
    warn_sql_endpoint: bool = True,
    float_severity: Severity = Severity.WARNING,
    naming_exceptions: frozenset[str] = frozenset(
        {'run_time', 'lead_time', 'response_time', 'elapsed_time', 'processing_time', 'wait_time'}
    ),
    check_names: bool = True,
    report: ValidationReport | None = None,
) -> ValidationReport:
    """Catch schema problems early (floats, unsupported types, risky names) before writing a table.

    Name rules apply to the field name, so nested fields are checked too; array
    elements and map values have no name of their own and get type rules only.

    Parameters
    ----------
    schema : StructType
        The PySpark schema to validate.
    table_name : str
        Table name for issue attribution.
    max_decimal_scale : int
        Flag decimals with scale above this threshold.
    warn_sql_endpoint : bool
        If ``True``, warn on types unsupported by SQL Analytics Endpoint.
    float_severity : Severity
        Severity for floating-point columns. Defaults to ``Severity.WARNING``.
    naming_exceptions : frozenset[str]
        Lower-case column names exempt from timestamp suffix checks.
    check_names : bool
        If ``True`` (default), report names with characters that
        :func:`~fabric_utils.utils.frames.create_safe_column_name` would replace
        (``unsafe_column_name``, error) and names longer than 128 characters
        (``column_name_length``, warning).
    report : ValidationReport, optional
        Append to an existing report instead of creating a new one.

    Returns
    -------
    ValidationReport
        All issues found across the schema's columns.

    Examples
    --------
    >>> from pyspark.sql import types as T
    >>> schema = T.StructType([T.StructField('price', T.FloatType())])
    >>> [(i.column, i.rule) for i in validate_schema(schema, 'sales').issues]
    [('price', 'no_float')]
    """
    if report is None:
        report = ValidationReport()

    report.tables_scanned += 1
    from pyspark.sql.types import ArrayType, MapType, StructType

    def _validate_fields(fields: Any, parent: str) -> None:
        name_counts = Counter(field.name.lower() for field in fields)
        for nested_field in fields:
            nested_name = f'{parent}.{nested_field.name}' if parent else nested_field.name
            if name_counts[nested_field.name.lower()] > 1:
                report.issues.append(
                    ColumnIssue(
                        table_name,
                        nested_name,
                        'duplicate_column',
                        Severity.ERROR,
                        'Column name collides with another column without regard to case',
                        nested_field.dataType.simpleString(),
                    )
                )
            _validate_node(nested_name, nested_field.name, nested_field.dataType)

    def _validate_node(column: str, naming_name: str, data_type: DataType) -> None:
        report.columns_scanned += 1
        _validate_column(
            table_name,
            column,
            naming_name,
            data_type,
            max_decimal_scale=max_decimal_scale,
            warn_sql_endpoint=warn_sql_endpoint,
            float_severity=float_severity,
            naming_exceptions=naming_exceptions,
            check_names=check_names,
            issues=report.issues,
        )
        if isinstance(data_type, StructType):
            _validate_fields(data_type.fields, column)
        elif isinstance(data_type, ArrayType):
            _validate_node(f'{column}[]', '', data_type.elementType)
        elif isinstance(data_type, MapType):
            _validate_node(f'{column}{{}}', '', data_type.valueType)

    _validate_fields(schema.fields, '')

    return report

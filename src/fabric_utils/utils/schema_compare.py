"""Column-level schema comparison for Delta Lake tables.

Compares two PySpark ``StructType`` schemas and produces a structured diff
report.  Works with pure schema objects — no Spark session or Fabric runtime
required, making it fully unit-testable.

Reports are returned as strings (:meth:`CompareResult.render`,
:meth:`CompareResult.to_markdown`) so notebooks decide how to display them.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum, StrEnum
from typing import TYPE_CHECKING, Any

from fabric_utils.utils.print import RULE_WIDTH

if TYPE_CHECKING:
    from pyspark.sql.types import StructType

__all__ = [
    'ChangeType',
    'ColumnDiff',
    'CompareResult',
    'DriftStatus',
    'TableComparison',
    'compare_schemas',
    'compare_table_sets',
]


class DriftStatus(Enum):
    """Outcome of comparing a single table across two environments."""

    MATCH = 'Match'
    SCHEMA_DRIFT = 'Schema Drift'
    MISSING_IN_TARGET = 'Missing in Target'
    MISSING_IN_SOURCE = 'Missing in Source'


class ChangeType(StrEnum):
    """Kind of column-level difference reported by :func:`compare_schemas`.

    Members compare equal to their string values (``ChangeType.ADDED == 'added'``).
    """

    ADDED = 'added'
    REMOVED = 'removed'
    TYPE_CHANGED = 'type_changed'
    NULLABLE_CHANGED = 'nullable_changed'


@dataclass(frozen=True)
class ColumnDiff:
    """A single column-level difference between source and target schemas."""

    column_name: str
    change_type: ChangeType
    source_detail: str | None = None
    target_detail: str | None = None

    def __str__(self) -> str:
        """Return a human-readable summary of the diff."""
        if self.change_type == ChangeType.ADDED:
            return f'  + {self.column_name} ({self.source_detail}) — in source, missing in target'
        if self.change_type == ChangeType.REMOVED:
            return f'  - {self.column_name} ({self.target_detail}) — in target, missing in source'
        if self.change_type == ChangeType.TYPE_CHANGED:
            return f'  ~ {self.column_name}: type {self.target_detail} -> {self.source_detail}'
        if self.change_type == ChangeType.NULLABLE_CHANGED:
            return f'  ~ {self.column_name}: nullable {self.target_detail} -> {self.source_detail}'
        return f'  ? {self.column_name}: {self.change_type}'


@dataclass
class TableComparison:
    """Comparison result for a single table pair."""

    table_name: str
    status: DriftStatus
    source_schema: StructType | None = None
    target_schema: StructType | None = None
    column_diffs: list[ColumnDiff] = field(default_factory=list)

    @property
    def has_drift(self) -> bool:
        """Return ``True`` if any non-match status is present."""
        return self.status in (
            DriftStatus.SCHEMA_DRIFT,
            DriftStatus.MISSING_IN_TARGET,
            DriftStatus.MISSING_IN_SOURCE,
        )


@dataclass
class CompareResult:
    """Aggregate comparison result for one or more table pairs."""

    source_label: str
    target_label: str
    comparisons: list[TableComparison] = field(default_factory=list)

    @property
    def match_count(self) -> int:
        """Number of tables that fully match."""
        return sum(1 for c in self.comparisons if c.status == DriftStatus.MATCH)

    @property
    def drift_count(self) -> int:
        """Number of tables with schema drift."""
        return sum(1 for c in self.comparisons if c.status == DriftStatus.SCHEMA_DRIFT)

    @property
    def missing_in_target_count(self) -> int:
        """Number of tables present in source but absent in target."""
        return sum(1 for c in self.comparisons if c.status == DriftStatus.MISSING_IN_TARGET)

    @property
    def missing_in_source_count(self) -> int:
        """Number of tables present in target but absent in source."""
        return sum(1 for c in self.comparisons if c.status == DriftStatus.MISSING_IN_SOURCE)

    @property
    def has_drift(self) -> bool:
        """Return ``True`` when any table differs or is missing on either side."""
        return any(c.has_drift for c in self.comparisons)

    def _visible(self, only_diff: bool) -> list[TableComparison]:
        return [c for c in self.comparisons if c.status != DriftStatus.MATCH] if only_diff else list(self.comparisons)

    def render(self, *, only_diff: bool = False) -> str:
        """Return a plain-text comparison report.

        Parameters
        ----------
        only_diff : bool
            If ``True``, suppress tables that fully match.
        """
        rule = '=' * RULE_WIDTH
        lines = [
            rule,
            f'  SCHEMA COMPARISON: {self.source_label} -> {self.target_label}',
            rule,
            f'  Total tables:          {len(self.comparisons)}',
            f'  Matching:              {self.match_count}',
            f'  Schema drift:          {self.drift_count}',
            f'  Missing in target:     {self.missing_in_target_count}',
            f'  Missing in source:     {self.missing_in_source_count}',
            rule,
            '',
        ]

        visible = self._visible(only_diff)
        if only_diff and not visible:
            lines.append('  All tables match.')
            return '\n'.join(lines)

        name_w = max(max((len(c.table_name) for c in visible), default=30) + 2, 30)
        lines.extend(f'  {c.table_name:<{name_w}} {c.status.value}' for c in visible)

        drifted = [c for c in self.comparisons if c.status == DriftStatus.SCHEMA_DRIFT]
        if drifted:
            lines.extend(['', '-' * RULE_WIDTH, '  SCHEMA DRIFT DETAILS', '-' * RULE_WIDTH])
            for c in drifted:
                lines.append(f'\n  {c.table_name}')
                lines.extend(f'    {d}' for d in c.column_diffs)
        return '\n'.join(lines)

    def to_markdown(self, *, only_diff: bool = False) -> str:
        """Return the report as GitHub-flavoured Markdown (summary table + per-table drift lists)."""
        lines = [
            f'### Schema comparison: `{self.source_label}` -> `{self.target_label}`',
            '',
            '| Metric | Count |',
            '| --- | ---: |',
            f'| Total tables | {len(self.comparisons)} |',
            f'| Matching | {self.match_count} |',
            f'| Schema drift | {self.drift_count} |',
            f'| Missing in target | {self.missing_in_target_count} |',
            f'| Missing in source | {self.missing_in_source_count} |',
            '',
        ]
        visible = self._visible(only_diff)
        if visible:
            lines.extend(['| Table | Status |', '| --- | --- |'])
            lines.extend(f'| `{c.table_name}` | {c.status.value} |' for c in visible)
            lines.append('')
        elif only_diff:
            lines.append('All tables match.')
            lines.append('')
        for c in self.comparisons:
            if c.status == DriftStatus.SCHEMA_DRIFT and c.column_diffs:
                lines.append(f'**{c.table_name}**')
                lines.extend(f'- {str(d).strip()}' for d in c.column_diffs)
                lines.append('')
        return '\n'.join(lines).rstrip() + '\n'

    def print_report(self, *, only_diff: bool = False) -> None:
        """Print :meth:`render` through ``fabric_utils.utils.print`` (notebook convenience)."""
        from fabric_utils.utils.print import print_formatted

        print_formatted(self.render(only_diff=only_diff))

    def to_dict(self) -> dict[str, Any]:
        """Serialise the report to a plain dictionary."""
        return {
            'source': self.source_label,
            'target': self.target_label,
            'summary': {
                'total': len(self.comparisons),
                'match': self.match_count,
                'schema_drift': self.drift_count,
                'missing_in_target': self.missing_in_target_count,
                'missing_in_source': self.missing_in_source_count,
            },
            'tables': [
                {
                    'table_name': c.table_name,
                    'status': c.status.name,
                    'column_diffs': [
                        {
                            'column': d.column_name,
                            'change': str(d.change_type),
                            'source': d.source_detail,
                            'target': d.target_detail,
                        }
                        for d in c.column_diffs
                    ],
                }
                for c in self.comparisons
            ],
        }


def compare_schemas(
    source_schema: StructType,
    target_schema: StructType,
    *,
    case_sensitive: bool = False,
    check_nullability: bool = False,
) -> list[ColumnDiff]:
    """Find out how two schemas differ, column by column, for example before a merge or a deployment.

    Parameters
    ----------
    source_schema : StructType
        The "expected" or "authoritative" schema.
    target_schema : StructType
        The schema being compared against the source.
    case_sensitive : bool
        Whether column names must match case-sensitively. Defaults to ``False``
        to match Spark's default resolver behavior.
    check_nullability : bool
        Also report columns whose ``nullable`` flag differs
        (:attr:`ChangeType.NULLABLE_CHANGED`). Defaults to ``False``.

    Returns
    -------
    list[ColumnDiff]
        One entry per difference found.  Empty list if schemas match.

    Examples
    --------
    >>> from pyspark.sql import types as T
    >>> source = T.StructType([T.StructField('id', T.IntegerType()), T.StructField('name', T.StringType())])
    >>> target = T.StructType([T.StructField('id', T.LongType())])
    >>> [(d.column_name, str(d.change_type)) for d in compare_schemas(source, target)]
    [('id', 'type_changed'), ('name', 'added')]
    """
    diffs: list[ColumnDiff] = []

    def _key(name: str) -> str:
        return name if case_sensitive else name.lower()

    def _index(schema: StructType, label: str) -> dict[str, Any]:
        fields: dict[str, Any] = {}
        for struct_field in schema.fields:
            key = _key(struct_field.name)
            if key in fields:
                raise ValueError(
                    f'{label} column names {fields[key].name!r} and {struct_field.name!r} collapse to {key!r}'
                )
            fields[key] = struct_field
        return fields

    source_fields = _index(source_schema, 'Source')
    target_fields = _index(target_schema, 'Target')

    for key in sorted(set(source_fields) | set(target_fields)):
        in_src = key in source_fields
        in_tgt = key in target_fields

        if in_src and not in_tgt:
            source_field = source_fields[key]
            diffs.append(ColumnDiff(source_field.name, ChangeType.ADDED, source_field.dataType.simpleString()))
        elif in_tgt and not in_src:
            target_field = target_fields[key]
            diffs.append(
                ColumnDiff(target_field.name, ChangeType.REMOVED, target_detail=target_field.dataType.simpleString())
            )
        else:
            sf, tf = source_fields[key], target_fields[key]
            source_type = sf.dataType.simpleString()
            target_type = tf.dataType.simpleString()
            if source_type != target_type:
                diffs.append(ColumnDiff(sf.name, ChangeType.TYPE_CHANGED, source_type, target_type))
            if check_nullability and sf.nullable != tf.nullable:
                diffs.append(ColumnDiff(sf.name, ChangeType.NULLABLE_CHANGED, str(sf.nullable), str(tf.nullable)))

    return diffs


def compare_table_sets(
    source_tables: dict[str, StructType],
    target_tables: dict[str, StructType],
    *,
    source_label: str = 'source',
    target_label: str = 'target',
    ignore_schema_prefix: bool = True,
    case_sensitive: bool = False,
    check_nullability: bool = False,
) -> CompareResult:
    """Compare the tables of two environments (for example dev and test) to spot missing tables and schema drift.

    Parameters
    ----------
    source_tables : dict[str, StructType]
        Mapping of table name to schema for the source environment.
    target_tables : dict[str, StructType]
        Mapping of table name to schema for the target environment.
    source_label : str
        Human-readable label for the source (used in reports).
    target_label : str
        Human-readable label for the target (used in reports).
    ignore_schema_prefix : bool
        If ``True``, ``"dbo.customers"`` and ``"customers"`` are treated as
        the same table (matched by bare name after the last dot).
    case_sensitive : bool
        Passed to :func:`compare_schemas`: match column names case-sensitively.
    check_nullability : bool
        Passed to :func:`compare_schemas`: report nullability differences as drift.

    Returns
    -------
    CompareResult
        Aggregate comparison with per-table details.

    Examples
    --------
    >>> from pyspark.sql import types as T
    >>> schema = T.StructType([T.StructField('id', T.IntegerType())])
    >>> result = compare_table_sets({'dbo.sales': schema, 'dbo.extra': schema}, {'sales': schema})
    >>> result.match_count, [c.table_name for c in result.comparisons if c.status.name == 'MISSING_IN_TARGET']
    (1, ['dbo.extra'])
    """

    def _bare(name: str) -> str:
        return name.rsplit('.', 1)[-1].lower()

    def _key(name: str) -> str:
        if ignore_schema_prefix:
            return _bare(name)
        return name.lower()

    def _index(tables: dict[str, StructType], label: str) -> dict[str, str]:
        by_key: dict[str, str] = {}
        for name in tables:
            key = _key(name)
            if key in by_key:
                raise ValueError(f'{label} table names {by_key[key]!r} and {name!r} collapse to {key!r}')
            by_key[key] = name
        return by_key

    src_by_key = _index(source_tables, 'Source')
    tgt_by_key = _index(target_tables, 'Target')
    all_keys = sorted(set(src_by_key) | set(tgt_by_key))

    comparisons: list[TableComparison] = []
    for key in all_keys:
        src_name = src_by_key.get(key)
        tgt_name = tgt_by_key.get(key)
        display = src_name or tgt_name or key

        if src_name and not tgt_name:
            comparisons.append(
                TableComparison(
                    table_name=display,
                    status=DriftStatus.MISSING_IN_TARGET,
                    source_schema=source_tables[src_name],
                )
            )
        elif tgt_name and not src_name:
            comparisons.append(
                TableComparison(
                    table_name=tgt_name,
                    status=DriftStatus.MISSING_IN_SOURCE,
                    target_schema=target_tables[tgt_name],
                )
            )
        else:
            assert src_name is not None and tgt_name is not None
            diffs = compare_schemas(
                source_tables[src_name],
                target_tables[tgt_name],
                case_sensitive=case_sensitive,
                check_nullability=check_nullability,
            )
            comparisons.append(
                TableComparison(
                    table_name=display,
                    status=DriftStatus.SCHEMA_DRIFT if diffs else DriftStatus.MATCH,
                    source_schema=source_tables[src_name],
                    target_schema=target_tables[tgt_name],
                    column_diffs=diffs,
                )
            )

    return CompareResult(
        source_label=source_label,
        target_label=target_label,
        comparisons=comparisons,
    )

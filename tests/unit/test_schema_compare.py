from __future__ import annotations

import pytest
from pyspark.sql.types import (
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from fabric_utils.utils.schema_compare import (
    ChangeType,
    ColumnDiff,
    DriftStatus,
    TableComparison,
    compare_schemas,
    compare_table_sets,
)

# ── Helpers ────────────────────────────────────────────────────────────────


def _schema(*fields: StructField) -> StructType:
    return StructType(list(fields))


BASE_SCHEMA = _schema(
    StructField('id', IntegerType(), nullable=False),
    StructField('name', StringType()),
    StructField('amount', DecimalType(18, 2)),
)


# ── compare_schemas ──────────────────────────────────────────────────────


class TestCompareSchemas:
    def test_identical_schemas_return_empty(self):
        assert compare_schemas(BASE_SCHEMA, BASE_SCHEMA) == []

    def test_added_column(self):
        target = _schema(
            StructField('id', IntegerType(), nullable=False),
            StructField('name', StringType()),
        )
        diffs = compare_schemas(BASE_SCHEMA, target)
        added = [d for d in diffs if d.change_type == 'added']
        assert len(added) == 1
        assert added[0].column_name == 'amount'

    def test_removed_column(self):
        source = _schema(
            StructField('id', IntegerType(), nullable=False),
        )
        target = _schema(
            StructField('id', IntegerType(), nullable=False),
            StructField('extra', StringType()),
        )
        diffs = compare_schemas(source, target)
        removed = [d for d in diffs if d.change_type == 'removed']
        assert len(removed) == 1
        assert removed[0].column_name == 'extra'

    def test_type_changed(self):
        target = _schema(
            StructField('id', IntegerType(), nullable=False),
            StructField('name', StringType()),
            StructField('amount', LongType()),
        )
        diffs = compare_schemas(BASE_SCHEMA, target)
        changed = [d for d in diffs if d.change_type == 'type_changed']
        assert len(changed) == 1
        assert changed[0].column_name == 'amount'
        assert changed[0].source_detail == 'decimal(18,2)'
        assert changed[0].target_detail == 'bigint'

    def test_column_names_are_case_insensitive_by_default(self):
        source = _schema(StructField('Amount', DecimalType(18, 2)))
        target = _schema(StructField('amount', DecimalType(18, 2)))
        assert compare_schemas(source, target) == []

    def test_column_names_can_be_case_sensitive(self):
        source = _schema(StructField('Amount', DecimalType(18, 2)))
        target = _schema(StructField('amount', DecimalType(18, 2)))
        diffs = compare_schemas(source, target, case_sensitive=True)
        assert [(diff.change_type, diff.column_name) for diff in diffs] == [
            ('added', 'Amount'),
            ('removed', 'amount'),
        ]

    def test_nullability_only_difference_is_ignored(self):
        source = _schema(StructField('id', IntegerType(), nullable=False))
        target = _schema(StructField('id', IntegerType(), nullable=True))
        assert compare_schemas(source, target) == []

    def test_nullable_only_difference_is_ignored(self):
        target = _schema(
            StructField('id', IntegerType(), nullable=True),  # was False
            StructField('name', StringType()),
            StructField('amount', DecimalType(18, 2)),
        )
        diffs = compare_schemas(BASE_SCHEMA, target)
        null_diffs = [d for d in diffs if d.change_type == 'nullable_changed']
        assert null_diffs == []

    def test_multiple_diffs(self):
        target = _schema(
            StructField('id', LongType(), nullable=True),
            StructField('name', StringType()),
            StructField('amount', DecimalType(18, 2)),
            StructField('extra', TimestampType()),
        )
        diffs = compare_schemas(BASE_SCHEMA, target)
        # type change on id, removed extra; nullability-only changes are ignored.
        assert len(diffs) == 2

    def test_nullability_difference_reported_when_enabled(self):
        source = _schema(StructField('id', IntegerType(), nullable=False))
        target = _schema(StructField('id', IntegerType(), nullable=True))
        diffs = compare_schemas(source, target, check_nullability=True)
        assert diffs == [ColumnDiff('id', ChangeType.NULLABLE_CHANGED, 'False', 'True')]
        assert 'nullable True -> False' in str(diffs[0])

    def test_type_and_nullability_differences_both_reported(self):
        source = _schema(StructField('id', IntegerType(), nullable=False))
        target = _schema(StructField('id', LongType(), nullable=True))
        diffs = compare_schemas(source, target, check_nullability=True)
        assert [d.change_type for d in diffs] == [ChangeType.TYPE_CHANGED, ChangeType.NULLABLE_CHANGED]

    def test_change_type_compares_equal_to_strings(self):
        diffs = compare_schemas(_schema(StructField('x', IntegerType())), _schema())
        assert diffs[0].change_type == 'added'
        assert diffs[0].change_type is ChangeType.ADDED


# ── compare_table_sets ───────────────────────────────────────────────────


class TestCompareTableSets:
    def test_matching_tables(self):
        tables = {'orders': BASE_SCHEMA}
        result = compare_table_sets(tables, tables)
        assert result.match_count == 1
        assert result.drift_count == 0

    def test_missing_in_target(self):
        source = {'orders': BASE_SCHEMA, 'customers': BASE_SCHEMA}
        target = {'orders': BASE_SCHEMA}
        result = compare_table_sets(source, target)
        assert result.missing_in_target_count == 1

    def test_missing_in_source(self):
        source = {'orders': BASE_SCHEMA}
        target = {'orders': BASE_SCHEMA, 'returns': BASE_SCHEMA}
        result = compare_table_sets(source, target)
        assert result.missing_in_source_count == 1

    def test_schema_prefix_matching(self):
        source = {'dbo.orders': BASE_SCHEMA}
        target = {'orders': BASE_SCHEMA}
        result = compare_table_sets(source, target, ignore_schema_prefix=True)
        assert result.match_count == 1
        assert result.missing_in_target_count == 0

    def test_schema_prefix_not_ignored(self):
        source = {'dbo.orders': BASE_SCHEMA}
        target = {'orders': BASE_SCHEMA}
        result = compare_table_sets(source, target, ignore_schema_prefix=False)
        assert result.missing_in_target_count == 1
        assert result.missing_in_source_count == 1

    def test_drift_detected(self):
        source = {'t': BASE_SCHEMA}
        target = {
            't': _schema(
                StructField('id', LongType(), nullable=False),
                StructField('name', StringType()),
                StructField('amount', DecimalType(18, 2)),
            )
        }
        result = compare_table_sets(source, target)
        assert result.drift_count == 1

    def test_nullability_drift_when_enabled(self):
        nullable_id = _schema(
            StructField('id', IntegerType(), nullable=True),
            StructField('name', StringType()),
            StructField('amount', DecimalType(18, 2)),
        )
        source, target = {'t': BASE_SCHEMA}, {'t': nullable_id}
        assert compare_table_sets(source, target).comparisons[0].status == DriftStatus.MATCH
        result = compare_table_sets(source, target, check_nullability=True)
        assert result.comparisons[0].status == DriftStatus.SCHEMA_DRIFT
        assert result.to_dict()['tables'][0]['column_diffs'][0]['change'] == 'nullable_changed'

    def test_case_sensitive_is_forwarded(self):
        renamed = _schema(
            StructField('ID', IntegerType(), nullable=False),
            StructField('name', StringType()),
            StructField('amount', DecimalType(18, 2)),
        )
        source, target = {'t': BASE_SCHEMA}, {'t': renamed}
        assert compare_table_sets(source, target).comparisons[0].status == DriftStatus.MATCH
        assert compare_table_sets(source, target, case_sensitive=True).comparisons[0].status == DriftStatus.SCHEMA_DRIFT


# ── Dataclass / display ──────────────────────────────────────────────────


class TestDataclasses:
    def test_to_dict_round_trip(self):
        source = {'orders': BASE_SCHEMA}
        target = {'orders': BASE_SCHEMA, 'extra': BASE_SCHEMA}
        result = compare_table_sets(source, target)
        d = result.to_dict()
        assert d['summary']['total'] == 2
        assert d['summary']['missing_in_source'] == 1

    def test_column_diff_str(self):
        cd = ColumnDiff('col', 'added', 'IntegerType')
        assert 'col' in str(cd)
        assert '+' in str(cd)

    def test_table_comparison_has_drift(self):
        tc_match = TableComparison('t', DriftStatus.MATCH)
        assert not tc_match.has_drift
        tc_drift = TableComparison('t', DriftStatus.SCHEMA_DRIFT)
        assert tc_drift.has_drift

    def test_print_report_runs(self, capsys):
        source = {'orders': BASE_SCHEMA}
        result = compare_table_sets(source, source)
        result.print_report()
        captured = capsys.readouterr()
        assert 'SCHEMA COMPARISON' in captured.out


class TestCompareTableSetsSchemaCollisions:
    def test_same_bare_name_in_different_schemas_raises(self):
        source = {'sales.customers': BASE_SCHEMA, 'finance.customers': BASE_SCHEMA}
        with pytest.raises(ValueError, match='collapse to'):
            compare_table_sets(source, source)

    def test_case_colliding_table_names_raise_without_schema_prefix_matching(self):
        source = {'Sales.Orders': BASE_SCHEMA, 'sales.orders': BASE_SCHEMA}
        with pytest.raises(ValueError, match='collapse to'):
            compare_table_sets(source, source, ignore_schema_prefix=False)

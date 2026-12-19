from __future__ import annotations

import pytest
from pyspark.sql.types import (
    ArrayType,
    DateType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    MapType,
    NullType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from fabric_utils.utils.schema_validate import (
    Severity,
    validate_schema,
)

# ── Helpers ────────────────────────────────────────────────────────────────


def _schema(*fields: StructField) -> StructType:
    return StructType(list(fields))


CLEAN_SCHEMA = _schema(
    StructField('id', IntegerType()),
    StructField('name', StringType()),
    StructField('amount', DecimalType(18, 2)),
    StructField('created_timestamp', TimestampType()),
    StructField('effective_date', DateType()),
)


# ── Clean schema ─────────────────────────────────────────────────────────


class TestCleanSchema:
    def test_clean_schema_returns_no_issues(self):
        report = validate_schema(CLEAN_SCHEMA, 'clean_table')
        assert report.is_clean
        assert report.error_count == 0
        assert report.warning_count == 0

    def test_counts_columns_and_tables(self):
        report = validate_schema(CLEAN_SCHEMA, 'clean_table')
        assert report.tables_scanned == 1
        assert report.columns_scanned == 5


def test_case_insensitive_duplicate_columns_are_errors():
    schema = _schema(StructField('ID', IntegerType()), StructField('id', IntegerType()))
    report = validate_schema(schema, 'duplicate_table')
    duplicates = [issue for issue in report.issues if issue.rule == 'duplicate_column']
    assert len(duplicates) == 2
    assert all(issue.severity == Severity.ERROR for issue in duplicates)


# ── Float / double rule ──────────────────────────────────────────────────


class TestNoFloat:
    def test_float_type_warns_by_default(self):
        schema = _schema(StructField('val', FloatType()))
        report = validate_schema(schema, 't')
        issues = [i for i in report.issues if i.rule == 'no_float']
        assert len(issues) == 1
        assert issues[0].severity == Severity.WARNING
        assert issues[0].message == "Floating-point type 'float': use DecimalType for exact values."

    def test_float_severity_can_be_configured(self):
        report = validate_schema(_schema(StructField('val', FloatType())), 't', float_severity=Severity.ERROR)
        issue = next(issue for issue in report.issues if issue.rule == 'no_float')
        assert issue.severity == Severity.ERROR

    def test_double_type_raises_error(self):
        schema = _schema(StructField('val', DoubleType()))
        report = validate_schema(schema, 't')
        errors = [i for i in report.issues if i.rule == 'no_float']
        assert len(errors) == 1


# ── Null type rule ───────────────────────────────────────────────────────


class TestNoNull:
    def test_null_type_raises_error(self):
        schema = _schema(StructField('void_col', NullType()))
        report = validate_schema(schema, 't')
        errors = [i for i in report.issues if i.rule == 'no_null_type']
        assert len(errors) == 1
        assert errors[0].severity == Severity.ERROR


# ── Decimal rules ────────────────────────────────────────────────────────


class TestDecimalRules:
    def test_scale_gt_precision_error(self):
        schema = _schema(StructField('bad_dec', DecimalType(5, 10)))
        report = validate_schema(schema, 't')
        errors = [i for i in report.issues if i.rule == 'decimal_scale_gt_precision']
        assert len(errors) == 1
        assert errors[0].severity == Severity.ERROR

    def test_high_scale_warning(self):
        schema = _schema(StructField('wide', DecimalType(38, 18)))
        report = validate_schema(schema, 't', max_decimal_scale=10)
        issues = [i for i in report.issues if i.rule == 'decimal_high_scale']
        assert len(issues) == 1

    def test_normal_decimal_passes(self):
        schema = _schema(StructField('amount', DecimalType(18, 2)))
        report = validate_schema(schema, 't')
        decimal_issues = [i for i in report.issues if 'decimal' in i.rule]
        assert len(decimal_issues) == 0


# ── Temporal naming rules ────────────────────────────────────────────────


class TestTemporalNaming:
    def test_timestamp_name_with_non_timestamp_type(self):
        schema = _schema(StructField('created_timestamp', StringType()))
        report = validate_schema(schema, 't')
        issues = [i for i in report.issues if i.rule == 'timestamp_naming']
        assert len(issues) == 1
        assert issues[0].severity == Severity.WARNING

    @pytest.mark.parametrize('name', ['last_seen_ts', '__effective_start_ts', '__inserted_ts'])
    def test_ts_suffix_with_non_timestamp_type_warns(self, name):
        schema = _schema(StructField(name, StringType()))
        report = validate_schema(schema, 't')
        issues = [issue for issue in report.issues if issue.rule == 'timestamp_naming']
        assert len(issues) == 1
        assert issues[0].column == name
        assert issues[0].severity == Severity.WARNING

    def test_date_name_with_non_date_type(self):
        schema = _schema(StructField('order_date', StringType()))
        report = validate_schema(schema, 't')
        issues = [i for i in report.issues if i.rule == 'date_naming']
        assert len(issues) == 1
        assert issues[0].severity == Severity.WARNING

    def test_date_name_with_timestamp_type_is_info(self):
        schema = _schema(StructField('order_date', TimestampType()))
        report = validate_schema(schema, 't')
        issues = [i for i in report.issues if i.rule == 'date_naming']
        assert len(issues) == 1
        assert issues[0].severity == Severity.INFO

    def test_correct_temporal_types_pass(self):
        schema = _schema(
            StructField('created_timestamp', TimestampType()),
            StructField('order_date', DateType()),
        )
        report = validate_schema(schema, 't')
        temporal = [i for i in report.issues if i.rule in ('timestamp_naming', 'date_naming')]
        assert len(temporal) == 0

    @pytest.mark.parametrize(
        ('name', 'rule'),
        [('CreatedTime', 'timestamp_naming'), ('ModifiedTimestamp', 'timestamp_naming'), ('LoadDate', 'date_naming')],
    )
    def test_camel_case_temporal_names_are_checked(self, name, rule):
        report = validate_schema(_schema(StructField(name, StringType())), 't')
        assert any(issue.column == name and issue.rule == rule for issue in report.issues)

    def test_timestamp_naming_exceptions_can_be_overridden(self):
        schema = _schema(StructField('run_time', StringType()))
        assert not any(issue.rule == 'timestamp_naming' for issue in validate_schema(schema).issues)
        report = validate_schema(schema, naming_exceptions=frozenset())
        assert any(issue.rule == 'timestamp_naming' for issue in report.issues)

    def test_time_type_is_exempt_from_timestamp_name_rule(self):
        from pyspark.sql import types as T

        time_type = getattr(T, 'TimeType', None)
        if time_type is None:
            pytest.skip('TimeType is unavailable in this PySpark version')
        report = validate_schema(_schema(StructField('CreatedTime', time_type())), 't')
        assert not any(issue.rule == 'timestamp_naming' for issue in report.issues)


def test_nested_struct_array_and_map_value_rules_recurse_with_paths():
    nested = StructType(
        [
            StructField('CreatedTime', StringType()),
            StructField('items', ArrayType(StructType([StructField('price', DoubleType())]))),
            StructField('attributes', MapType(StringType(), StructType([StructField('LoadDate', StringType())]))),
        ]
    )
    report = validate_schema(_schema(StructField('parent', nested)), 't')
    found = {(issue.column, issue.rule) for issue in report.issues}
    assert ('parent.CreatedTime', 'timestamp_naming') in found
    assert ('parent.items[].price', 'no_float') in found
    assert ('parent.attributes{}.LoadDate', 'date_naming') in found
    assert report.columns_scanned == 8


def test_array_and_map_columns_report_naming_once():
    """Regression: array elements and map values repeated the parent's naming issue."""
    schema = _schema(
        StructField('event_time', ArrayType(StringType())),
        StructField('load_date', MapType(StringType(), StringType())),
    )
    report = validate_schema(schema, 't', warn_sql_endpoint=False)
    assert [(issue.column, issue.rule) for issue in report.issues] == [
        ('event_time', 'timestamp_naming'),
        ('load_date', 'date_naming'),
    ]


def test_nested_temporal_naming_uses_field_name_and_preserves_issue_path():
    temporal_fields = [
        StructField('ts', StringType()),
        StructField('date', StringType()),
        StructField('run_time', StringType()),
    ]
    schema = _schema(
        StructField(
            'parent',
            StructType(
                [
                    *temporal_fields,
                    StructField('items', ArrayType(StructType(temporal_fields))),
                    StructField('attributes', MapType(StringType(), StructType(temporal_fields))),
                ]
            ),
        )
    )

    report = validate_schema(schema, 't')
    temporal_issues = [issue for issue in report.issues if issue.rule in ('timestamp_naming', 'date_naming')]

    assert {(issue.column, issue.rule) for issue in temporal_issues} == {
        ('parent.ts', 'timestamp_naming'),
        ('parent.date', 'date_naming'),
        ('parent.items[].ts', 'timestamp_naming'),
        ('parent.items[].date', 'date_naming'),
        ('parent.attributes{}.ts', 'timestamp_naming'),
        ('parent.attributes{}.date', 'date_naming'),
    }


# ── SQL Analytics Endpoint rule ──────────────────────────────────────────


class TestSqlEndpoint:
    def test_struct_warns(self):
        inner = StructType([StructField('x', IntegerType())])
        schema = _schema(StructField('nested', inner))
        report = validate_schema(schema, 't')
        issues = [i for i in report.issues if i.rule == 'sql_endpoint_unsupported']
        assert len(issues) == 1
        assert issues[0].severity == Severity.WARNING

    def test_map_warns(self):
        schema = _schema(StructField('tags', MapType(StringType(), StringType())))
        report = validate_schema(schema, 't')
        issues = [i for i in report.issues if i.rule == 'sql_endpoint_unsupported']
        assert len(issues) == 1

    def test_array_warns(self):
        schema = _schema(StructField('items', ArrayType(IntegerType())))
        report = validate_schema(schema, 't')
        issues = [i for i in report.issues if i.rule == 'sql_endpoint_unsupported']
        assert len(issues) == 1

    def test_disable_sql_endpoint_check(self):
        schema = _schema(StructField('tags', MapType(StringType(), StringType())))
        report = validate_schema(schema, 't', warn_sql_endpoint=False)
        issues = [i for i in report.issues if i.rule == 'sql_endpoint_unsupported']
        assert len(issues) == 0

    def test_timestamp_ntz_warns(self):
        from pyspark.sql.types import TimestampNTZType

        report = validate_schema(_schema(StructField('ts', TimestampNTZType())), 't')
        issue = next(issue for issue in report.issues if issue.rule == 'sql_endpoint_unsupported')
        assert 'SQL analytics endpoint or Direct Lake' in issue.message

    def test_variant_warns_when_type_is_available(self):
        from pyspark.sql import types as T

        variant_type = getattr(T, 'VariantType', None)
        if variant_type is None:
            pytest.skip('VariantType is unavailable in this PySpark version')
        report = validate_schema(_schema(StructField('payload', variant_type())), 't')
        assert any(issue.rule == 'sql_endpoint_unsupported' for issue in report.issues)


# ── Report features ──────────────────────────────────────────────────────


class TestReportFeatures:
    def test_append_to_existing_report(self):
        schema1 = _schema(StructField('val', FloatType()))
        schema2 = _schema(StructField('other', DoubleType()))
        report = validate_schema(schema1, 't1')
        validate_schema(schema2, 't2', report=report)
        assert report.tables_scanned == 2
        assert report.error_count == 0
        assert report.warning_count == 2

    def test_to_list_serialises(self):
        schema = _schema(StructField('val', FloatType()))
        report = validate_schema(schema, 't')
        items = report.to_list()
        assert len(items) >= 1
        assert items[0]['severity'] == 'WARN'

    def test_print_report_runs(self, capsys):
        schema = _schema(StructField('val', FloatType()))
        report = validate_schema(schema, 't')
        report.print_report()
        captured = capsys.readouterr()
        assert 'SCHEMA VALIDATION REPORT' in captured.out


# ── Column name rules ────────────────────────────────────────────────────


class TestColumnNameRules:
    def test_unsafe_character_is_error(self):
        report = validate_schema(_schema(StructField('Order Date', DateType())), 't')
        issues = [i for i in report.issues if i.rule == 'unsafe_column_name']
        assert len(issues) == 1
        assert issues[0].severity == Severity.ERROR
        assert issues[0].column == 'Order Date'
        assert "' '" in issues[0].message

    def test_nested_unsafe_name_reports_path(self):
        nested = StructType([StructField('unit-price', DecimalType(18, 2))])
        report = validate_schema(_schema(StructField('line', nested)), 't', warn_sql_endpoint=False)
        assert [(i.column, i.rule) for i in report.issues] == [('line.unit-price', 'unsafe_column_name')]

    def test_names_safe_for_delta_pass(self):
        schema = _schema(
            StructField('__row_checksum', StringType()),
            StructField('a__b', StringType()),
            StructField('2024_total', IntegerType()),
        )
        assert validate_schema(schema, 't').is_clean

    def test_long_name_is_warning(self):
        report = validate_schema(_schema(StructField('x' * 129, IntegerType())), 't')
        assert [(i.rule, i.severity) for i in report.issues] == [('column_name_length', Severity.WARNING)]
        assert validate_schema(_schema(StructField('x' * 128, IntegerType())), 't').is_clean

    def test_check_names_false_disables_rules(self):
        schema = _schema(StructField('Order Date', DateType()), StructField('x' * 129, IntegerType()))
        assert validate_schema(schema, 't', check_names=False).is_clean

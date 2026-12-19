"""Tests for the shared metadata naming conventions module."""

from __future__ import annotations

import pytest

import fabric_utils.metadata_conventions as mc
from fabric_utils.metadata_conventions import DEFAULT_CONFIG, MetadataConfig


def test_all_exports_are_accessible() -> None:
    """Every symbol in __all__ should exist on the module for autorun injection."""
    missing = [name for name in mc.__all__ if not hasattr(mc, name)]
    assert not missing, f'Missing exports: {missing}'


def test_active_config_can_be_changed_and_restored() -> None:
    custom = DEFAULT_CONFIG.replace(row_checksum='__custom_checksum')
    previous = mc.set_active_config(custom)
    try:
        assert previous is DEFAULT_CONFIG
        assert mc.active_config() is custom
    finally:
        mc.set_active_config(previous)


def test_hashing_uses_active_config_when_config_is_omitted() -> None:
    from fabric_utils.patterns.hashing import hashable_columns

    custom = DEFAULT_CONFIG.replace(row_checksum='__my_hash')
    mc.set_active_config(custom)
    assert hashable_columns(['__my_hash', 'a']) == ['a']


def test_set_active_config_rejects_other_types() -> None:
    with pytest.raises(TypeError, match='MetadataConfig'):
        mc.set_active_config(object())  # type: ignore[arg-type]


def test_timeline_literals() -> None:
    """Timeline sentinel strings should be available without Spark."""
    assert mc.START_OF_TIME == '1900-01-01 00:00:00.000'
    assert mc.END_OF_TIME == '9999-12-31 00:00:00.000'
    assert mc.TIMELINE_LITERALS['start'] == mc.START_OF_TIME
    assert mc.TIMELINE_LITERALS['end'] == mc.END_OF_TIME
    assert DEFAULT_CONFIG.start_of_time == mc.START_OF_TIME


def test_timeline_expressions_need_a_session() -> None:
    """Timeline expressions require an active SparkSession."""
    import pytest
    from pyspark.sql import SparkSession

    if SparkSession.getActiveSession() is not None:
        pytest.skip('a Spark session is active in this process')
    with pytest.raises(RuntimeError, match='active SparkSession'):
        mc.timeline_expressions()


def test_module_import_is_spark_free() -> None:
    """Importing the module in a fresh interpreter must not import pyspark."""
    import os
    import subprocess
    import sys
    from pathlib import Path

    repo_root = Path(__file__).resolve().parents[2]

    code = (
        'import sys; sys.modules["pyspark"] = None; '
        'import fabric_utils.metadata_conventions as m; '
        'assert m.DEFAULT_CONFIG.start_of_time == m.START_OF_TIME; print("ok")'
    )
    out = subprocess.run(
        [sys.executable, '-c', code],
        capture_output=True,
        text=True,
        check=True,
        cwd=repo_root,
        env={**os.environ, 'PYTHONPATH': str(repo_root / 'src')},
    )
    assert out.stdout.strip() == 'ok'


@pytest.mark.spark
def test_timeline_expressions_with_session(spark_session) -> None:
    """With a session, timeline expressions default to the active config."""
    custom = DEFAULT_CONFIG.replace(start_of_time='2001-01-01 00:00:00', end_of_time='9998-12-31 00:00:00')
    previous = mc.set_active_config(custom)
    try:
        exprs = mc.timeline_expressions()
        row = spark_session.range(1).select(exprs['start'].alias('s'), exprs['end'].alias('e')).collect()[0]
        assert row['s'].year == 2001 and row['e'].year == 9998
        assert set(exprs) == {'start', 'end'}
    finally:
        mc.set_active_config(previous)


# ── MetadataConfig tests ─────────────────────────────────────────────────


class TestMetadataConfigDefaults:
    """Default MetadataConfig should use __ column convention throughout."""

    def test_default_config_is_module_singleton(self) -> None:
        assert DEFAULT_CONFIG is mc.DEFAULT_CONFIG
        assert isinstance(DEFAULT_CONFIG, MetadataConfig)

    def test_layer_prefixes_include_medallion(self) -> None:
        lp = DEFAULT_CONFIG.layer_prefixes()
        assert lp['landing'] == 'lnd'
        assert lp['staging'] == 'stg'
        assert lp['psa'] == 'psa'
        assert lp['bronze'] == 'brz'
        assert lp['silver'] == 'slv'
        assert lp['gold'] == 'gld'

    def test_hashing_config(self) -> None:
        hc = DEFAULT_CONFIG.hashing_config()
        assert hc['null_replacement'] == 'NVL'
        assert hc['hash_separator'] == '|'
        assert hc['hash_bits'] == 256

    def test_unused_identifier_suffixes_are_removed(self) -> None:
        # Regression: bk_suffix and sk_suffix had no consumer and were removed with identifier_tokens().
        assert not hasattr(DEFAULT_CONFIG, 'bk_suffix')
        assert not hasattr(DEFAULT_CONFIG, 'sk_suffix')
        assert not hasattr(DEFAULT_CONFIG, 'identifier_tokens')
        with pytest.raises(TypeError):
            DEFAULT_CONFIG.replace(bk_suffix='BK')

    def test_psa_columns_use_dunder_convention(self) -> None:
        pc = DEFAULT_CONFIG.psa_columns()
        assert pc['effective_from'] == '__effective_start_ts'
        assert pc['effective_to'] == '__effective_end_ts'
        assert pc['audit_id'] == '__audit_id'
        assert pc['change_type'] == '__change_type'
        assert pc['record_source'] == '__record_source'
        assert pc['checksum'] == '__row_checksum'
        assert 'inscription_timestamp' not in pc

    def test_psa_column_order(self) -> None:
        order = DEFAULT_CONFIG.psa_column_order()
        assert order[0] == '__effective_start_ts'
        assert len(order) == 6
        for col in order:
            assert col.startswith('__'), f'PSA column {col!r} should start with __'

    def test_integration_columns_use_dunder_convention(self) -> None:
        ic = DEFAULT_CONFIG.integration_columns()
        assert ic['source_system_code'] == '__source_system_code'
        assert ic['source_system_name'] == '__source_system_name'
        assert ic['source_system_instance'] == '__source_system_instance'
        assert ic['event_timestamp'] == '__event_ts'
        assert ic['effective_from'] == '__effective_start_ts'
        assert ic['effective_to'] == '__effective_end_ts'
        assert ic['effective_from_type'] == '__effective_from_type'
        assert ic['sequence_number'] == '__sequence_number'
        assert ic['change_type'] == '__change_type'
        assert ic['audit_id'] == '__audit_id'
        assert ic['audit_timestamp'] == '__audit_ts'
        assert ic['checksum'] == '__row_checksum'

    def test_business_process_columns_use_dunder_convention(self) -> None:
        bp = DEFAULT_CONFIG.business_process_columns()
        assert bp['is_active'] == '__is_active'
        assert bp['is_adjusted'] == '__is_adjusted'
        assert bp['adjustment_reference'] == '__adjustment_reference'

    def test_default_temporal_order(self) -> None:
        order = DEFAULT_CONFIG.default_temporal_order()
        assert order == ('__effective_start_ts', '__sequence_number', '__audit_id')

    def test_non_hash_columns_includes_all_system_columns(self) -> None:
        nhc = DEFAULT_CONFIG.non_hash_columns()
        assert DEFAULT_CONFIG.psa_effective_from in nhc
        assert DEFAULT_CONFIG.int_checksum in nhc
        assert DEFAULT_CONFIG.bp_is_active in nhc
        assert DEFAULT_CONFIG.row_inserted_ts in nhc

    def test_non_hash_columns_deduplicates_shared_names(self) -> None:
        """Columns like __change_type shared by PSA/int/brz should appear once."""
        nhc = DEFAULT_CONFIG.non_hash_columns()
        assert nhc.count('__change_type') == 1
        assert nhc.count('__audit_id') == 1
        assert nhc.count('__row_checksum') == 1
        assert nhc.count('__effective_start_ts') == 1
        assert nhc.count('__effective_end_ts') == 1

    def test_row_audit_columns_all_double_underscore(self) -> None:
        bac = DEFAULT_CONFIG.row_audit_columns()
        for key, value in bac.items():
            assert value.startswith('__'), f'{key} column {value!r} should start with __'

    def test_row_reserved_columns_tuple(self) -> None:
        reserved = DEFAULT_CONFIG.row_reserved_columns()
        assert isinstance(reserved, tuple)
        assert len(reserved) == len(DEFAULT_CONFIG.row_audit_columns())

    def test_all_default_column_names_use_dunder(self) -> None:
        """Every column name default must use the __ convention."""
        all_cols = {
            **DEFAULT_CONFIG.psa_columns(),
            **DEFAULT_CONFIG.integration_columns(),
            **DEFAULT_CONFIG.business_process_columns(),
            **DEFAULT_CONFIG.row_audit_columns(),
        }
        for key, value in all_cols.items():
            assert value.startswith('__'), f'{key} = {value!r} must start with __'


class TestMetadataConfigCustomisation:
    """Implementations should be able to customise naming conventions."""

    def test_frozen_immutability(self) -> None:
        with pytest.raises(AttributeError):
            DEFAULT_CONFIG.landing_prefix = 'raw'  # type: ignore[misc]

    def test_replace_returns_new_instance(self) -> None:
        custom = DEFAULT_CONFIG.replace(bronze_prefix='raw', hash_bits=512)
        assert custom.bronze_prefix == 'raw'
        assert custom.hash_bits == 512
        assert custom is not DEFAULT_CONFIG
        # originals unchanged
        assert DEFAULT_CONFIG.bronze_prefix == 'brz'
        assert DEFAULT_CONFIG.hash_bits == 256

    def test_custom_psa_column_names(self) -> None:
        custom = MetadataConfig(psa_audit_id='AUDIT_TRAIL_ID', psa_checksum='ROW_HASH')
        pc = custom.psa_columns()
        assert pc['audit_id'] == 'AUDIT_TRAIL_ID'
        assert pc['checksum'] == 'ROW_HASH'
        # other PSA columns keep defaults
        assert pc['effective_from'] == '__effective_start_ts'

    def test_custom_config_propagates_to_column_order(self) -> None:
        custom = MetadataConfig(psa_effective_from='MY_EFFECTIVE_START')
        order = custom.psa_column_order()
        assert order[0] == 'MY_EFFECTIVE_START'

    def test_custom_row_audit_column_names(self) -> None:
        custom = MetadataConfig(
            row_business_key='BRZ_BusinessKey',
            row_checksum='BRZ_RowChecksum',
        )
        bac = custom.row_audit_columns()
        assert bac['business_key'] == 'BRZ_BusinessKey'
        assert bac['checksum'] == 'BRZ_RowChecksum'

    def test_custom_layer_prefixes(self) -> None:
        custom = MetadataConfig(
            landing_prefix='raw',
            bronze_prefix='bronze',
            silver_prefix='silver',
            gold_prefix='gold',
        )
        lp = custom.layer_prefixes()
        assert lp['landing'] == 'raw'
        assert lp['bronze'] == 'bronze'
        assert lp['silver'] == 'silver'
        assert lp['gold'] == 'gold'


class TestMetadataConfigExportedInAll:
    """MetadataConfig and DEFAULT_CONFIG must be in __all__ for autorun injection."""

    def test_metadata_config_in_all(self) -> None:
        assert 'MetadataConfig' in mc.__all__

    def test_default_config_in_all(self) -> None:
        assert 'DEFAULT_CONFIG' in mc.__all__


class TestMetadataConfigValidation:
    @pytest.mark.parametrize('hash_bits', [224, 256, 384, 512])
    def test_supported_hash_bits_are_accepted(self, hash_bits: int) -> None:
        assert MetadataConfig(hash_bits=hash_bits).hash_bits == hash_bits

    def test_invalid_hash_bits_rejected(self) -> None:
        with pytest.raises(ValueError, match='hash_bits'):
            MetadataConfig(hash_bits=100)

    @pytest.mark.parametrize('hash_bits', [224.0, True])
    def test_hash_bits_must_be_an_integer(self, hash_bits: object) -> None:
        with pytest.raises(TypeError, match='hash_bits'):
            MetadataConfig(hash_bits=hash_bits)  # type: ignore[arg-type]

    def test_invalid_hash_algorithm_rejected(self) -> None:
        with pytest.raises(ValueError, match='hash_algorithm'):
            MetadataConfig(hash_algorithm='md5')

    def test_non_string_field_rejected(self) -> None:
        with pytest.raises(TypeError, match='landing_prefix'):
            MetadataConfig(landing_prefix=123)  # type: ignore[arg-type]

    def test_empty_string_field_rejected(self) -> None:
        with pytest.raises(ValueError, match='landing_prefix'):
            MetadataConfig(landing_prefix='')

    def test_invalid_display_timezone_rejected(self) -> None:
        with pytest.raises(ValueError, match='display_timezone'):
            MetadataConfig(display_timezone='Mars/Olympus')

    def test_invalid_start_timestamp_rejected(self) -> None:
        with pytest.raises(ValueError, match='start_of_time'):
            MetadataConfig(start_of_time='not-a-timestamp')

    def test_invalid_end_timestamp_rejected(self) -> None:
        with pytest.raises(ValueError, match='end_of_time'):
            MetadataConfig(end_of_time='not-a-timestamp')

    def test_start_must_precede_end(self) -> None:
        with pytest.raises(ValueError, match='start_of_time'):
            MetadataConfig(start_of_time='2024-01-02', end_of_time='2024-01-01')

    def test_current_flags_must_differ(self) -> None:
        with pytest.raises(ValueError, match='current_flag_true'):
            MetadataConfig(current_flag_true='Y', current_flag_false='Y')

    def test_change_type_vocabulary_must_be_distinct(self) -> None:
        with pytest.raises(ValueError, match='change_type_insert'):
            MetadataConfig(change_type_insert='X', change_type_update='X')

    def test_vocabulary_and_new_columns(self) -> None:
        assert DEFAULT_CONFIG.change_type_vocabulary() == {
            'insert': 'I',
            'update': 'U',
            'delete': 'D',
            'unchanged': 'N',
        }
        nhc = DEFAULT_CONFIG.non_hash_columns()
        for col in (DEFAULT_CONFIG.int_sequence_number,):
            assert col in nhc


class TestTableNames:
    def test_build_joins_the_layer_prefix_and_parts(self) -> None:
        assert mc.build_table_name('silver', 'sales', 'orders') == 'slv_sales_orders'
        assert mc.build_table_name('GOLD', 'dim_customer') == 'gld_dim_customer'
        assert mc.build_table_name('psa', 'orders') == 'psa_orders'

    def test_build_uses_the_config(self) -> None:
        cfg = DEFAULT_CONFIG.replace(silver_prefix='silver', object_name_concatenator='__')
        assert mc.build_table_name('silver', 'orders', config=cfg) == 'silver__orders'

    def test_build_uses_the_active_config(self) -> None:
        previous = mc.set_active_config(DEFAULT_CONFIG.replace(bronze_prefix='raw'))
        try:
            assert mc.build_table_name('bronze', 'orders') == 'raw_orders'
        finally:
            mc.set_active_config(previous)

    @pytest.mark.parametrize(
        ('layer', 'parts', 'message'),
        [
            ('platinum', ('x',), 'Unknown layer'),
            ('silver', (), 'at least one'),
            ('silver', ('',), 'non-empty'),
            ('silver', ('a', ' '), 'non-empty'),
            ('silver', ("o'brien",), 'does not allow'),
            ('silver', ('a#b',), 'does not allow'),
            ('silver', ('a`b',), 'does not allow'),
        ],
    )
    def test_build_rejects_bad_input(self, layer: str, parts: tuple[str, ...], message: str) -> None:
        with pytest.raises(ValueError, match=message):
            mc.build_table_name(layer, *parts)

    def test_parse_returns_the_layer_and_the_rest(self) -> None:
        assert mc.parse_table_name('slv_sales_orders') == ('silver', 'sales_orders')
        assert mc.parse_table_name('GLD_Dim') == ('gold', 'Dim')

    def test_parse_round_trips_build(self) -> None:
        for layer in DEFAULT_CONFIG.layer_prefixes():
            name = mc.build_table_name(layer, 'crm', 'order_lines')
            assert mc.parse_table_name(name) == (layer, 'crm_order_lines')

    def test_parse_prefers_the_longest_prefix(self) -> None:
        cfg = DEFAULT_CONFIG.replace(staging_prefix='s', silver_prefix='s_x')
        assert mc.parse_table_name('s_x_orders', config=cfg) == ('silver', 'orders')
        assert mc.parse_table_name('s_orders', config=cfg) == ('staging', 'orders')

    def test_parse_slices_the_original_name_when_casefold_changes_the_length(self) -> None:
        """Regression: the folded prefix length sliced the original name, so ``'ß_orders'`` parsed as ``'rders'``."""
        cfg = DEFAULT_CONFIG.replace(silver_prefix='ß')
        assert mc.parse_table_name(mc.build_table_name('silver', 'orders', config=cfg), config=cfg) == (
            'silver',
            'orders',
        )
        assert mc.parse_table_name('ß_x', config=cfg) == ('silver', 'x')
        with pytest.raises(ValueError, match='layer prefix'):
            mc.parse_table_name('ß_', config=cfg)

    @pytest.mark.parametrize('name', ['orders', 'slv', 'slv_', 'slvorders', 'xslv_orders'])
    def test_parse_rejects_names_without_a_prefix(self, name: str) -> None:
        with pytest.raises(ValueError, match='layer prefix'):
            mc.parse_table_name(name)

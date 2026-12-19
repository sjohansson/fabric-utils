"""Tests for fabric_utils.autorun — feature-registry inject() and init() plumbing."""

from __future__ import annotations

import logging
from unittest.mock import MagicMock, patch

import pytest

from fabric_utils import autorun


def _inject(**kwargs):
    ns: dict = {}
    manifest = autorun.inject(ns, **kwargs)
    return ns, manifest


class TestFeatureSelection:
    def test_default_features_are_registered(self):
        assert all(name in autorun.FEATURES for name in autorun.DEFAULT_FEATURES)

    def test_inject_nothing(self):
        ns, manifest = _inject(features=())
        assert manifest.features == ()
        assert set(ns) == {'FABRIC_UTILS_VERSION', 'INJECTED'}
        assert ns['INJECTED'] is manifest
        assert isinstance(ns['FABRIC_UTILS_VERSION'], str)

    def test_metadata_only(self):
        ns, manifest = _inject(features={'metadata'})
        assert 'START_OF_TIME' in ns
        assert ns['DEFAULT_CONFIG'].psa_prefix == 'psa'
        assert manifest.names['DEFAULT_CONFIG'] == 'metadata'
        assert 'DEFAULT_CONFIG' in manifest
        assert 'utils' not in ns

    def test_include_and_exclude(self):
        ns, manifest = _inject(include={'print_helpers'}, exclude={'common', 'utils', 'contract', 'metadata'})
        assert manifest.features == ('print_helpers',)
        assert hasattr(ns['print_helpers'], 'print_success')

    def test_unknown_feature_raises(self):
        with pytest.raises(ValueError, match='Unknown inject feature'):
            _inject(features={'nope'})

    def test_single_feature_name_and_unknown_suggestion(self):
        ns, manifest = _inject(include='patterns', exclude={'common', 'metadata', 'print_helpers', 'utils', 'contract'})
        assert manifest.features == ('patterns',)
        assert 'patterns' in ns
        with pytest.raises(ValueError, match="did you mean 'patterns'"):
            _inject(include={'patern'})

    def test_features_ordered_by_registry(self):
        _, manifest = _inject(features={'metadata', 'common', 'print_helpers'})
        assert manifest.features == ('common', 'metadata', 'print_helpers')


class TestUtils:
    def test_utils_namespace(self):
        ns, _ = _inject(features={'utils'})
        assert hasattr(ns['utils'], 'slugify')


class TestContract:
    def test_contract_symbols_and_timer(self):
        ns, manifest = _inject(features={'contract'}, start_timer=True)
        for name in ('NotebookResultContract', 'NotebookRowCounts', 'COUNTS', 'RUN_TIMER', 'NB_CONTRACT_VERSION'):
            assert name in ns, name
        assert manifest.names['RUN_TIMER'] == 'contract'

    def test_timer_without_contract_symbols(self):
        ns, _ = _inject(features=(), start_timer=True)
        assert 'RUN_TIMER' not in ns
        assert 'NotebookResultContract' not in ns

    def test_existing_name_is_reported_as_overwritten(self):
        ns = {'json': object()}
        manifest = autorun.inject(ns, features={'common'})
        assert manifest.overwritten['json'] == 'common'

    def test_keyvault_injects_friendly_api(self):
        ns, manifest = _inject(features={'keyvault'})
        expected = {'get_secret', 'try_get_secret', 'SecretStr', 'vault_url'}
        assert expected <= set(manifest.names)
        assert expected <= ns.keys()


class TestUnknownArguments:
    def test_unknown_kwarg_is_type_error(self):
        with pytest.raises(TypeError):
            _inject(features=(), not_a_real_option=True)


class TestMetadataConfig:
    def test_custom_config_bound(self):
        from fabric_utils.metadata_conventions import DEFAULT_CONFIG

        custom = DEFAULT_CONFIG.replace(bronze_prefix='raw')
        ns, manifest = _inject(features=(), metadata_config=custom)
        from fabric_utils.metadata_conventions import active_config

        assert ns['METADATA_CONFIG'] is custom
        assert active_config() is custom
        assert manifest.names['METADATA_CONFIG'] == 'metadata'


class TestVerbose:
    def test_verbose_echoes_through_logging_to_stdout(self, capsys):
        _inject(features={'metadata', 'print_helpers'}, verbose=True)
        out = capsys.readouterr().out
        assert 'metadata - adding: DEFAULT_CONFIG' in out
        assert 'print_helpers - adding: print_helpers' in out
        assert 'version - adding: FABRIC_UTILS_VERSION' in out
        # handler is removed afterwards
        assert not [h for h in logging.getLogger('fabric_utils').handlers if isinstance(h, logging.StreamHandler)]

    def test_quiet_by_default(self, capsys):
        _inject(features={'metadata'})
        assert capsys.readouterr().out == ''


class TestResolveSparkAndInit:
    def test_resolve_spark_with_passed_session(self):
        mock_spark = MagicMock()
        assert autorun._resolve_spark(mock_spark) is mock_spark

    def test_resolve_spark_no_session_raises(self):
        with (
            patch('pyspark.sql.SparkSession.getActiveSession', return_value=None),
            pytest.raises(RuntimeError, match='No active SparkSession'),
        ):
            autorun._resolve_spark(None)

    def test_init_applies_settings_and_is_idempotent(self):
        autorun.reset()
        spark = MagicMock()
        try:
            applied = autorun.init(spark=spark)
            assert applied['spark.sql.session.timeZone'] is True
            assert autorun.active_spark() is spark
            assert autorun.init(spark=spark) == {}
            assert autorun.init() == {}
            assert autorun.active_spark() is spark
        finally:
            autorun.reset()
        assert autorun.active_spark() is None

    def test_init_rejects_retired_overrides(self):
        autorun.reset()
        try:
            with pytest.raises(ValueError, match='Retired'):
                autorun.init(spark=MagicMock(), spark_overrides={'spark.sql.parquet.vorder.enabled': 'true'})
            assert autorun.active_spark() is None
        finally:
            autorun.reset()

    def test_repeat_init_applies_vorder_override(self):
        autorun.reset()
        spark = MagicMock()
        try:
            autorun.init(spark=spark)
            spark.conf.set.reset_mock()
            assert autorun.init(spark=spark, vorder=True) == {'spark.sql.parquet.vorder.default': True}
            spark.conf.set.assert_called_once_with('spark.sql.parquet.vorder.default', 'true')
        finally:
            autorun.reset()

    def test_repeat_init_verbose_reports_override_and_effective_settings(self, capsys):
        autorun.reset()
        spark = MagicMock()
        try:
            autorun.init(spark=spark)
            autorun.init(spark=spark, vorder=True, verbose=True)
            output = capsys.readouterr().out
            assert 'Applied 1/1 settings' in output
            assert 'spark.sql.parquet.vorder.default =' in output
        finally:
            autorun.reset()


class TestImportFallbacks:
    def test_default_inject_without_pyspark_degrades(self, tmp_path):
        import subprocess
        import sys
        import textwrap

        code = textwrap.dedent(
            """
            import sys, logging
            class Block:
                def find_spec(self, name, path=None, target=None):
                    if name.split('.')[0] in ('pyspark', 'delta'):
                        raise ModuleNotFoundError(name)
            sys.meta_path.insert(0, Block())
            try:
                import pandas
            except ImportError as exc:
                # Fabric's Spark runtime patches pandas to import PySpark (fsspec_wrapper), so an interpreter
                # without PySpark cannot be simulated there.
                print(f'SKIP: pandas does not import without PySpark here ({exc})')
                sys.exit(0)
            records = []
            class H(logging.Handler):
                def emit(self, r): records.append(r)
            logging.getLogger('fabric_utils').addHandler(H())
            from fabric_utils.autorun import inject
            ns = {}
            m = inject(ns)
            assert 'pd' in ns and 'json' in ns and 'Result' in ns, sorted(ns)
            assert 'F' not in ns and 'DeltaTable' not in ns
            assert 'common.spark' in m.skipped
            warns = [r for r in records if r.levelno == logging.WARNING]
            assert len(warns) == 1, [r.getMessage() for r in warns]
            from fabric_utils import common_imports as ci
            ns2 = {}
            exec('from fabric_utils.common_imports import *', ns2)
            assert 'pd' in ns2
            print('OK')
            """
        )
        proc = subprocess.run(
            [sys.executable, '-c', code], capture_output=True, text=True, cwd=tmp_path, env=_subprocess_env()
        )
        assert proc.returncode == 0, proc.stderr
        if proc.stdout.startswith('SKIP:'):
            pytest.skip(proc.stdout.strip())
        assert 'OK' in proc.stdout


class TestInitSessionSwitch:
    def test_init_reapplies_for_a_different_session(self):
        autorun.reset()
        first, second = MagicMock(), MagicMock()
        try:
            autorun.init(spark=first)
            assert autorun.init(spark=first) == {}
            assert autorun.init(spark=second)  # non-empty: re-applied
            assert autorun.active_spark() is second
            assert autorun.init() == {}
        finally:
            autorun.reset()


class TestVerboseLogging:
    def test_verbose_never_raises_logger_level(self):
        pkg = logging.getLogger('fabric_utils')
        previous = pkg.level
        pkg.setLevel(logging.DEBUG)
        try:
            seen = []

            class Spy(logging.Handler):
                def emit(self, record):
                    seen.append(pkg.level)

            spy = Spy()
            pkg.addHandler(spy)
            try:
                _inject(features={'metadata'}, verbose=True)
            finally:
                pkg.removeHandler(spy)
            assert set(seen) == {logging.DEBUG}
        finally:
            pkg.setLevel(previous)


def _subprocess_env():
    import os
    from pathlib import Path

    env = dict(os.environ)
    src = str(Path(autorun.__file__).resolve().parents[1])
    env['PYTHONPATH'] = src + os.pathsep + env.get('PYTHONPATH', '')
    return env

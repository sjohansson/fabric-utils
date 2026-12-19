"""Tests for fabric_utils.spark_settings (no Spark session required)."""

from __future__ import annotations

import logging

import pytest

from fabric_utils import spark_settings
from fabric_utils.spark_settings import RETIRED_KEYS, SETTINGS, apply, report


class _FakeConf:
    def __init__(self, reject: set[str] | None = None) -> None:
        self.data: dict[str, str] = {}
        self.reject = reject or set()

    def set(self, k: str, v: str) -> None:
        if k in self.reject:
            raise RuntimeError(f'{k} is read-only')
        self.data[k] = v

    def get(self, k: str, default=None):
        return self.data.get(k, default)


class _FakeSpark:
    def __init__(self, reject: set[str] | None = None) -> None:
        self.conf = _FakeConf(reject)


def test_apply_sets_expected_keys():
    s = _FakeSpark()
    applied = apply(s, verbose=False)
    for key in (
        'spark.sql.session.timeZone',
        'spark.sql.storeAssignmentPolicy',
        'spark.sql.sources.partitionOverwriteMode',
    ):
        assert applied[key] is True
    assert s.conf.data['spark.sql.session.timeZone'] == 'UTC'


def test_settings_are_sourced_and_omit_runtime_defaults():
    keys = {s.key for s in SETTINGS}
    assert {'spark.sql.parquet.vorder.enable', 'spark.sql.parquet.vorder.enabled'} == RETIRED_KEYS
    assert all(setting.source.startswith('https://') for setting in SETTINGS)
    assert not keys & {
        'spark.microsoft.delta.optimizeWrite.enabled',
        'spark.microsoft.delta.merge.lowShuffle.enabled',
        'spark.sql.decimalOperations.allowPrecisionLoss',
    }
    # ANSI mode is left to the platform; the library must not pin it.
    assert 'spark.sql.ansi.enabled' not in keys
    assert 'spark.sql.parquet.vorder.default' not in keys


def test_vorder_opt_in():
    s = _FakeSpark()
    apply(s, vorder=True)
    assert s.conf.data['spark.sql.parquet.vorder.default'] == 'true'
    s2 = _FakeSpark()
    apply(s2)
    assert 'spark.sql.parquet.vorder.default' not in s2.conf.data


def test_overrides_applied_after_defaults():
    s = _FakeSpark()
    apply(s, overrides={'spark.sql.shuffle.partitions': 8, 'spark.sql.session.timeZone': 'Europe/Stockholm'})
    assert s.conf.data['spark.sql.shuffle.partitions'] == '8'
    assert s.conf.data['spark.sql.session.timeZone'] == 'Europe/Stockholm'


def test_retired_override_rejected():
    with pytest.raises(ValueError, match='Retired'):
        apply(_FakeSpark(), overrides={'spark.sql.parquet.vorder.enabled': 'true'})


def test_failures_are_reported_not_swallowed(caplog):
    s = _FakeSpark(reject={'spark.sql.storeAssignmentPolicy'})
    with caplog.at_level(logging.WARNING, logger=spark_settings.__name__):
        applied = apply(s)
    assert applied['spark.sql.storeAssignmentPolicy'] is False
    assert any('storeAssignmentPolicy' in rec.message for rec in caplog.records)


def test_report_returns_effective_values():
    s = _FakeSpark()
    s.conf.data['spark.sql.ansi.enabled'] = 'false'
    values = report(s)
    assert values['spark.sql.ansi.enabled'] == 'false'
    assert values['spark.native.enabled'] is None


def test_report_keys_cover_the_settings_the_maintenance_guide_relies_on():
    """Regression: the report left out auto compaction and three Runtime 2.0 Delta defaults."""
    for key in (
        'spark.databricks.delta.autoCompact.enabled',
        'spark.microsoft.delta.optimize.fast.enabled',
        'spark.microsoft.delta.optimize.fileLevelTarget.enabled',
        'spark.microsoft.delta.targetFileSize.adaptive.enabled',
    ):
        assert key in spark_settings.REPORT_KEYS
    assert set(report(_FakeSpark())) == set(spark_settings.REPORT_KEYS)
    # Reported defaults stay out of SETTINGS: the library never re-applies what the runtime tunes.
    applied = {setting.key for setting in spark_settings.SETTINGS}
    assert not {key for key in spark_settings.REPORT_KEYS if key.startswith('spark.microsoft.')} & applied

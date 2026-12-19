"""Spark-dependent tests for fabric_utils.autorun.init() against a real session."""

from __future__ import annotations

import pytest

from fabric_utils import autorun

pytestmark = pytest.mark.spark


@pytest.fixture(autouse=True)
def _reset_init_state():
    autorun.reset()
    yield
    autorun.reset()


def test_init_applies_settings(spark_session):
    applied = autorun.init(spark=spark_session)
    assert autorun.active_spark() is spark_session
    assert applied['spark.sql.session.timeZone'] is True
    assert spark_session.conf.get('spark.sql.session.timeZone') == 'UTC'
    assert spark_session.conf.get('spark.sql.storeAssignmentPolicy') == 'STRICT'


def test_init_idempotent(spark_session):
    first = autorun.init(spark=spark_session)
    second = autorun.init(spark=spark_session)
    assert first and second == {}


def test_init_verbose_reports_effective_switches(spark_session, capsys):
    autorun.init(spark=spark_session, verbose=True)
    out = capsys.readouterr().out
    assert 'Applied' in out
    assert 'spark.sql.ansi.enabled' in out

"""Spark-free tests for fabric_utils.utils._spark.require_spark_session."""

from __future__ import annotations

from unittest.mock import patch

import pytest

from fabric_utils.utils._spark import require_spark_session


def test_given_session_is_returned_unchanged():
    session = object()
    assert require_spark_session(session) is session  # type: ignore[arg-type]


def test_missing_active_session_raises():
    pyspark_sql = pytest.importorskip('pyspark.sql')
    with (
        patch.object(pyspark_sql.SparkSession, 'getActiveSession', return_value=None),
        pytest.raises(RuntimeError, match=r'No active SparkSession detected\. Call fabric_utils\.autorun\.init'),
    ):
        require_spark_session()


def test_active_session_is_used_when_none_given():
    pyspark_sql = pytest.importorskip('pyspark.sql')
    active = object()
    with patch.object(pyspark_sql.SparkSession, 'getActiveSession', return_value=active):
        assert require_spark_session() is active

"""Resolve the Spark session for helpers that take an optional ``spark`` argument.

Spark-free at import: PySpark is imported only when no session is passed in.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

__all__ = ['require_spark_session']

_NO_SESSION_MESSAGE = 'No active SparkSession detected. Call fabric_utils.autorun.init(spark=spark) first.'


def require_spark_session(spark: SparkSession | None = None) -> SparkSession:
    """Return ``spark``, or the active session when ``spark`` is ``None``.

    Parameters
    ----------
    spark : SparkSession, optional
        Session passed by the caller; returned unchanged when given.

    Returns
    -------
    SparkSession
        The session to use.

    Raises
    ------
    RuntimeError
        If ``spark`` is ``None`` and there is no active session.
    """
    if spark is not None:
        return spark
    from pyspark.sql import SparkSession

    session = SparkSession.getActiveSession()
    if session is None:
        raise RuntimeError(_NO_SESSION_MESSAGE)
    return session

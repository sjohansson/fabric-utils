"""Central Spark session defaults for Fabric Runtime 2.0 (Spark 4.1, Delta 4.2).

Keep this module the single source of truth for session-level Spark
configuration. Only settings that change behaviour relative to the Runtime 2.0
baseline, or pin a safety-critical default an Environment could override, are
listed. Runtime defaults (AQE, skew join handling, dynamic partition pruning,
fast optimize, file-level compaction targets, adaptive target file size) are
intentionally omitted so the library follows the platform as it evolves.
Fabric keeps ``spark.sql.ansi.enabled=false`` on Runtime 2.0 even though
upstream Spark 4 defaults to ANSI mode. The library does not pin it either way:
pattern code uses ``try_*`` functions so it behaves identically in both modes.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

if TYPE_CHECKING:
    from collections.abc import Mapping

    from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)

RUNTIME_VERSION: Final[str] = '2.0'


@dataclass(frozen=True, slots=True)
class SparkSetting:
    """A session configuration value, its reason, and a documentation source."""

    key: str
    value: str
    reason: str
    source: str


SETTINGS: Final[tuple[SparkSetting, ...]] = (
    # ── Correctness ───────────────────────────────────────────────────────
    SparkSetting(
        'spark.sql.session.timeZone',
        'UTC',
        'All stored timestamps are UTC.',
        'https://spark.apache.org/docs/latest/configuration.html',
    ),
    SparkSetting(
        'spark.sql.storeAssignmentPolicy',
        'STRICT',
        'Fail on narrowing casts and silent truncation during INSERT/MERGE.',
        'https://spark.apache.org/docs/latest/configuration.html',
    ),
    SparkSetting(
        'spark.sql.legacy.timeParserPolicy',
        'CORRECTED',
        'Use the proleptic Gregorian parser without raising on legacy patterns.',
        'https://spark.apache.org/docs/latest/configuration.html',
    ),
    SparkSetting(
        'spark.sql.parquet.datetimeRebaseModeInRead',
        'CORRECTED',
        'No Julian rebase on read.',
        'https://spark.apache.org/docs/latest/configuration.html',
    ),
    SparkSetting(
        'spark.sql.parquet.datetimeRebaseModeInWrite',
        'CORRECTED',
        'No Julian rebase on write.',
        'https://spark.apache.org/docs/latest/configuration.html',
    ),
    SparkSetting(
        'spark.sql.parquet.int96RebaseModeInRead',
        'CORRECTED',
        'No Julian rebase on INT96 read.',
        'https://spark.apache.org/docs/latest/configuration.html',
    ),
    SparkSetting(
        'spark.sql.parquet.int96RebaseModeInWrite',
        'CORRECTED',
        'No Julian rebase on INT96 write.',
        'https://spark.apache.org/docs/latest/configuration.html',
    ),
    SparkSetting(
        'spark.sql.parquet.outputTimestampType',
        'TIMESTAMP_MICROS',
        'Microsecond timestamps are readable by every Fabric engine.',
        'https://spark.apache.org/docs/latest/configuration.html',
    ),
    SparkSetting(
        'spark.sql.sources.partitionOverwriteMode',
        'dynamic',
        "`mode('overwrite')` on a partitioned table replaces only partitions present in the DataFrame; others are kept.",
        'https://spark.apache.org/docs/latest/configuration.html',
    ),
    # ── Delta write layout ────────────────────────────────────────────────
    SparkSetting(
        'spark.databricks.delta.autoCompact.enabled',
        'true',
        'Compact small files after writes (compatible with liquid clustering on Runtime 2.0).',
        'https://docs.delta.io/latest/delta-configuration.html',
    ),
    SparkSetting(
        'spark.databricks.delta.schema.autoMerge.enabled',
        'false',
        'Pins the default so an Environment-level override cannot turn on silent schema evolution.',
        'https://docs.delta.io/latest/delta-configuration.html',
    ),
)

# Runtime 2.0 uses spark.sql.parquet.vorder.default instead:
# https://learn.microsoft.com/fabric/data-engineering/delta-optimization-and-v-order
RETIRED_KEYS: Final[frozenset[str]] = frozenset(
    {
        'spark.sql.parquet.vorder.enable',
        'spark.sql.parquet.vorder.enabled',
    }
)

# Settings worth reporting because their effective value changes behavior. The three
# spark.microsoft.delta.* keys are Runtime 2.0 defaults that docs/maintenance.md relies on: they are
# reported, never set (see SETTINGS above).
REPORT_KEYS: Final[tuple[str, ...]] = (
    'spark.sql.ansi.enabled',
    'spark.sql.parquet.vorder.default',
    'spark.native.enabled',
    'spark.databricks.delta.optimizeWrite.enabled',
    'spark.databricks.delta.autoCompact.enabled',
    'spark.databricks.delta.properties.defaults.enableDeletionVectors',
    'spark.microsoft.delta.optimize.fast.enabled',
    'spark.microsoft.delta.optimize.fileLevelTarget.enabled',
    'spark.microsoft.delta.targetFileSize.adaptive.enabled',
    'spark.sql.shuffle.partitions',
    'spark.fabric.resourceProfile',
)


def apply(
    spark: SparkSession,
    *,
    verbose: bool = False,
    overrides: Mapping[str, Any] | None = None,
    vorder: bool | None = None,
) -> dict[str, bool]:
    """Configure a Spark session with this library's settings on top of the Fabric Runtime 2.0 defaults.

    Safe to call multiple times. Returns a ``{key: applied}`` map; keys that
    the session rejected are logged at WARNING level with the failure reason
    rather than silently ignored.

    Parameters
    ----------
    spark : SparkSession
        Session to configure.
    verbose : bool
        Log a one-line summary at INFO level.
    overrides : Mapping[str, Any] | None
        Extra ``key: value`` pairs applied after the central settings. Retired
        keys are rejected with ``ValueError``.
    vorder : bool | None
        When not ``None``, set ``spark.sql.parquet.vorder.default`` for the
        session. Leave ``None`` to follow the workspace default (off for new
        workspaces). Enable it for read-heavy Direct Lake tables.

    Examples
    --------
    >>> applied = apply(spark)  # doctest: +SKIP
    >>> all(applied.values())  # every setting was accepted  # doctest: +SKIP
    True
    >>> apply(spark, overrides={'spark.sql.shuffle.partitions': '64'})  # doctest: +SKIP
    {...}
    """
    validate_overrides(overrides)
    applied = _apply_pending(spark, [(setting.key, setting.value) for setting in SETTINGS])
    applied.update(apply_overrides(spark, overrides=overrides, vorder=vorder))
    if verbose:
        ok = sum(1 for v in applied.values() if v)
        logger.info('[spark_settings] Applied %d/%d settings (Runtime %s)', ok, len(applied), RUNTIME_VERSION)
    return applied


def validate_overrides(overrides: Mapping[str, Any] | None) -> None:
    """Reject retired Spark keys before a session is resolved or modified."""
    if overrides:
        retired = RETIRED_KEYS.intersection(overrides)
        if retired:
            raise ValueError(f'Retired Spark settings cannot be applied: {sorted(retired)}')


def apply_overrides(
    spark: SparkSession,
    *,
    overrides: Mapping[str, Any] | None = None,
    vorder: bool | None = None,
) -> dict[str, bool]:
    """Apply only the supplied overrides and optional V-Order setting."""
    validate_overrides(overrides)
    pending: list[tuple[str, str]] = []
    if vorder is not None:
        pending.append(('spark.sql.parquet.vorder.default', 'true' if vorder else 'false'))
    if overrides:
        pending.extend((key, str(value)) for key, value in overrides.items())
    return _apply_pending(spark, pending)


def _apply_pending(spark: SparkSession, pending: list[tuple[str, str]]) -> dict[str, bool]:
    applied: dict[str, bool] = {}
    failures: dict[str, str] = {}
    for key, value in pending:
        try:
            spark.conf.set(key, value)
            applied[key] = True
        except Exception as exc:
            applied[key] = False
            failures[key] = f'{type(exc).__name__}: {exc}'
    for key, reason in failures.items():
        logger.warning('Spark setting %s was not applied: %s', key, reason)
    return applied


def report(spark: SparkSession, keys: tuple[str, ...] = REPORT_KEYS) -> dict[str, str | None]:
    """Return the effective value of behaviour-relevant settings for logging."""
    values: dict[str, str | None] = {}
    for key in keys:
        try:
            values[key] = spark.conf.get(key, None)  # type: ignore[arg-type]
        except Exception:
            values[key] = None
    return values


__all__ = [
    'REPORT_KEYS',
    'RETIRED_KEYS',
    'RUNTIME_VERSION',
    'SETTINGS',
    'SparkSetting',
    'apply',
    'apply_overrides',
    'report',
    'validate_overrides',
]

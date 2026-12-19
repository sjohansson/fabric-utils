"""Central bootstrap for Fabric notebooks.

Notebooks call :func:`init` once per Spark session and :func:`inject` once per
notebook::

    from fabric_utils.autorun import init, inject
    init(spark=spark)
    manifest = inject(globals(), include={'patterns'})

:func:`inject` is driven by a registry of named *features*. The default set
keeps notebooks minimal (common imports, metadata conventions, print helpers,
utils, notebook contract); optional features add ETL patterns, lakehouse,
direct-interface and Key Vault helpers.

Notes
-----
- This module has no side effects on import and does not import PySpark
  until :func:`init` resolves a session.
- :func:`inject` exposes ``FABRIC_UTILS_VERSION`` plus ``NB_CONTRACT_VERSION``.
- Verbose output goes through :mod:`logging` (logger ``fabric_utils``); when
  ``verbose=True`` a temporary stdout handler is attached for the call.
"""

from __future__ import annotations

import contextlib
import difflib
import importlib
import logging
import sys
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Generator, Iterable, Mapping

    from pyspark.sql import SparkSession

    from .metadata_conventions import MetadataConfig

logger = logging.getLogger(__name__)

# Guard so init() runs only once per Spark session
_INIT_DONE: bool = False
_SPARK: SparkSession | None = None  # cached once resolved


# ── Session bootstrap ─────────────────────────────────────────────────────


def _resolve_spark(passed: SparkSession | None) -> SparkSession:
    """Prefer an explicitly passed SparkSession; otherwise detect the active session."""
    if passed is not None:
        return passed
    try:
        from pyspark.sql import SparkSession
    except ModuleNotFoundError as exc:  # pragma: no cover - environment-specific
        raise RuntimeError(
            'PySpark is not available in this kernel; pass spark= explicitly or use a Spark notebook.'
        ) from exc
    active = SparkSession.getActiveSession()
    if active is not None:
        return active
    raise RuntimeError(
        'No active SparkSession found. In a Fabric notebook call init(spark=spark); in a Fabric Python '
        'notebook (no Spark) skip init() and inject only Spark-free features.'
    )


def init(
    *,
    verbose: bool = False,
    spark: SparkSession | None = None,
    spark_overrides: Mapping[str, Any] | None = None,
    vorder: bool | None = None,
) -> dict[str, bool]:
    """Set up a notebook session once: apply the central Spark settings so every notebook behaves the same.

    Applies the central Spark defaults (:func:`fabric_utils.spark_settings.apply`).
    Safe to call many times; it executes only once per session: a call with a *different* ``spark`` than the
    one previously initialised (restarted session, re-attach) re-applies everything. Repeat calls apply only
    ``spark_overrides`` and ``vorder``.

    Parameters
    ----------
    verbose : bool
        Log a summary of applied settings and effective runtime switches.
    spark : SparkSession | None
        Session to configure; defaults to the active session.
    spark_overrides : Mapping[str, Any] | None
        Extra session settings applied after the central defaults.
    vorder : bool | None
        Force V-Order on/off for the session; ``None`` keeps the workspace default.

    Returns
    -------
    dict[str, bool]
        ``{setting_key: applied}`` for this call (empty when this session is already initialised and no overrides
        were requested).

    Examples
    --------
    >>> from fabric_utils.autorun import init
    >>> applied = init(spark=spark)  # first call applies the settings  # doctest: +SKIP
    >>> init(spark=spark)  # later calls do nothing  # doctest: +SKIP
    {}
    """
    global _INIT_DONE, _SPARK

    sd = importlib.import_module('.spark_settings', __package__)
    sd.validate_overrides(spark_overrides)
    if _INIT_DONE and (spark is None or spark is _SPARK):
        if spark_overrides is not None or vorder is not None:
            with _verbose_output(verbose):
                applied = sd.apply_overrides(_SPARK, overrides=spark_overrides, vorder=vorder)
                if verbose:
                    ok = sum(1 for value in applied.values() if value)
                    logger.info(
                        '[spark_settings] Applied %d/%d settings (Runtime %s)',
                        ok,
                        len(applied),
                        sd.RUNTIME_VERSION,
                    )
                    for key, value in sd.report(_SPARK).items():
                        logger.info('[spark_settings] %s = %s', key, value)
            return applied
        return {}
    if _INIT_DONE:
        logger.info('init() received a different SparkSession; re-applying the central settings')

    target_spark = _resolve_spark(spark)

    with _verbose_output(verbose):
        try:
            applied = sd.apply(target_spark, verbose=verbose, overrides=spark_overrides, vorder=vorder)
        except Exception as e:
            raise RuntimeError('Failed to apply central Spark setting defaults') from e

        if verbose:
            for key, value in sd.report(target_spark).items():
                logger.info('[spark_settings] %s = %s', key, value)

    _SPARK = target_spark
    _INIT_DONE = True
    return applied


def reset() -> None:
    """Forget the initialised session so :func:`init` runs again (new session / tests)."""
    global _INIT_DONE, _SPARK
    _INIT_DONE = False
    _SPARK = None


def active_spark() -> SparkSession | None:
    """Return the session captured by :func:`init`, if any."""
    return _SPARK


# ── Feature registry ──────────────────────────────────────────────────────


@dataclass(frozen=True, slots=True)
class Feature:
    """Describes one injectable feature.

    Parameters
    ----------
    name : str
        Feature key used in ``include`` / ``exclude``.
    module : str
        Module path relative to ``fabric_utils``.
    names : tuple[str, ...] | None
        Symbols to inject. ``None`` injects the module's ``__all__``.
    alias : str | None
        If set, the module object itself is also bound under this name.
    version_name : str | None
        Notebook name under which the module's configured version attribute is exposed.
    description : str
        Short user-facing summary shown when a feature key is unknown.
    """

    name: str
    module: str
    names: tuple[str, ...] | None = None
    alias: str | None = None
    version_name: str | None = None
    version_attr: str = '__version__'
    description: str = ''


FEATURES: dict[str, Feature] = {
    'common': Feature('common', '.common_imports', description='Common Python, pandas, Spark, and Delta imports'),
    'metadata': Feature('metadata', '.metadata_conventions', description='Metadata naming and vocabulary'),
    'print_helpers': Feature(
        'print_helpers', '.utils.print', names=(), alias='print_helpers', description='Formatted notebook output'
    ),
    'utils': Feature('utils', '.utils', names=(), alias='utils', description='General data engineering utilities'),
    'contract': Feature(
        'contract',
        '.nb_contract',
        names=('NotebookResultContract', 'NotebookRowCounts', 'NotebookRunInfo', 'RunTimer', 'now_utc', 'COUNTS'),
        version_name='NB_CONTRACT_VERSION',
        version_attr='CONTRACT_SCHEMA_VERSION',
        description='Notebook run counts and pipeline result contract',
    ),
    'direct_interface': Feature(
        'direct_interface',
        '.direct_interface',
        names=('DirectOrchestrator', 'DirectDatabaseClient', 'run_direct_call', 'run_direct_query'),
        alias='direct_interface',
        description='DIRECT orchestration database helpers',
    ),
    'patterns': Feature(
        'patterns',
        '.patterns',
        names=(),
        alias='patterns',
        description='Hashing, DataFrame transforms, Delta writes and merges, watermark stores and change data feed',
    ),
    'lakehouse': Feature(
        'lakehouse',
        '.lakehouse',
        names=(),
        alias='lakehouse',
        description='Lakehouse catalog, table provisioning and Delta maintenance',
    ),
    'keyvault': Feature('keyvault', '.utils.keyvault', description='Key Vault secret retrieval'),
}

DEFAULT_FEATURES: tuple[str, ...] = ('common', 'metadata', 'print_helpers', 'utils', 'contract')


@dataclass(slots=True)
class InjectManifest:
    """What :func:`inject` placed into the notebook namespace."""

    features: tuple[str, ...]
    names: dict[str, str] = field(default_factory=dict)
    overwritten: dict[str, str] = field(default_factory=dict)
    skipped: dict[str, str] = field(default_factory=dict)
    version: str = ''

    def __contains__(self, name: object) -> bool:
        return name in self.names

    def names_for(self, feature: str) -> tuple[str, ...]:
        """Return the symbols injected by *feature*."""
        return tuple(n for n, f in self.names.items() if f == feature)


@contextlib.contextmanager
def _verbose_output(enabled: bool) -> Generator[None]:
    """Attach a temporary stdout handler to the package logger while *enabled*."""
    if not enabled:
        yield
        return
    pkg_logger = logging.getLogger('fabric_utils')
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter('%(message)s'))
    previous_level = pkg_logger.level
    pkg_logger.addHandler(handler)
    if previous_level == logging.NOTSET or previous_level > logging.INFO:
        pkg_logger.setLevel(logging.INFO)  # only ever lower the threshold, never raise it
    try:
        yield
    finally:
        pkg_logger.removeHandler(handler)
        pkg_logger.setLevel(previous_level)


def _resolve_features(
    features: Iterable[str] | None,
    include: Iterable[str],
    exclude: Iterable[str],
) -> tuple[str, ...]:
    """Resolve the requested feature set in registry order."""
    if isinstance(features, str):
        features = (features,)
    if isinstance(include, str):
        include = (include,)
    if isinstance(exclude, str):
        exclude = (exclude,)
    explicit_include = set(include)
    explicit_exclude = set(exclude)
    selected: set[str] = set(DEFAULT_FEATURES if features is None else features)
    selected.update(explicit_include)
    selected.difference_update(explicit_exclude)

    unknown = selected.difference(FEATURES)
    if unknown:
        known = ', '.join(f'{name}: {feature.description}' for name, feature in FEATURES.items())
        suggestions = [difflib.get_close_matches(name, FEATURES, n=1, cutoff=0.6) for name in sorted(unknown)]
        suggestion_text = '; '.join(f'did you mean {matches[0]!r}?' for matches in suggestions if matches)
        suffix = f' {suggestion_text}' if suggestion_text else ''
        raise ValueError(f'Unknown inject feature(s): {sorted(unknown)}. Valid features: {known}.{suffix}')
    ordered = tuple(name for name in FEATURES if name in selected)
    return ordered


def _inject_feature(
    feature: Feature,
    ns: dict[str, object],
    manifest: InjectManifest,
) -> None:
    try:
        module = importlib.import_module(feature.module, __package__)
    except Exception as exc:
        raise RuntimeError(f'Failed to import feature {feature.name!r} ({feature.module})') from exc

    def _bind(name: str, value: object) -> None:
        if name in ns and ns[name] is not value:
            logger.warning('%s - replacing existing notebook name %r', feature.name, name)
            manifest.overwritten[name] = feature.name
        ns[name] = value
        manifest.names[name] = feature.name
        logger.info('%s - adding: %s', feature.name, name)

    names: tuple[str, ...]
    names = feature.names if feature.names is not None else tuple(getattr(module, '__all__', ()))
    if feature.alias:
        _bind(feature.alias, module)

    for name in names:
        value = getattr(module, name, None)
        if value is None and not hasattr(module, name):
            logger.warning('%s - %s is not available in %s; skipped', feature.name, name, feature.module)
            continue
        _bind(name, value)

    spark_error = getattr(module, 'SPARK_IMPORT_ERROR', None)
    if spark_error is not None:
        reason = f'{type(spark_error).__name__}: {spark_error}'
        manifest.skipped[f'{feature.name}.spark'] = reason
        logger.warning('%s - Spark imports are unavailable in this kernel and were skipped (%s)', feature.name, reason)

    if feature.version_name:
        version = getattr(module, feature.version_attr, None)
        if version is not None:
            _bind(feature.version_name, version)


def inject(
    ns: dict[str, object],
    *,
    features: Iterable[str] | None = None,
    include: Iterable[str] = (),
    exclude: Iterable[str] = (),
    metadata_config: MetadataConfig | None = None,
    start_timer: bool = True,
    reset_counts_on_inject: bool = True,
    reset_run_start_on_inject: bool = True,
    verbose: bool = False,
) -> InjectManifest:
    """Make the library's helpers available in a notebook with one call, instead of many imports.

    Parameters
    ----------
    ns : dict
        The caller's ``globals()``, e.g. ``inject(globals())``.
    features : Iterable[str] | None
        Explicit feature set. ``None`` means :data:`DEFAULT_FEATURES`.
    include, exclude : Iterable[str]
        Features to add to / remove from the base set. Valid keys are the
        entries of :data:`FEATURES`.
    metadata_config : MetadataConfig | None
        Optional custom ``MetadataConfig`` injected as ``METADATA_CONFIG`` and
        used as the default for every helper in this Python process until changed.
    start_timer : bool
        When ``contract`` is injected, create and expose ``RUN_TIMER`` via ``nb_contract.new_timer()``.
    reset_counts_on_inject : bool
        When ``contract`` is injected, reset the shared row counts via ``nb_contract.reset_counts()``.
    reset_run_start_on_inject : bool
        When ``contract`` is injected, refresh the notebook run start so default contracts measure elapsed time from
        this call.
    verbose : bool
        Echo every injected symbol to stdout through the package logger.

    Notes
    -----
    ``common`` binds ``datetime`` as the class (``from datetime import datetime``) and ``dt`` as the module.

    Returns
    -------
    InjectManifest
        The features and names that were injected (also bound as ``INJECTED``).

    Examples
    --------
    >>> from fabric_utils.autorun import init, inject
    >>> init(spark=spark)  # doctest: +SKIP
    >>> manifest = inject(globals(), include={'patterns', 'lakehouse'})  # doctest: +SKIP
    >>> 'COUNTS' in globals()  # the default features include the notebook contract  # doctest: +SKIP
    True
    """
    ordered = _resolve_features(features, include, exclude)
    manifest = InjectManifest(features=ordered)

    with _verbose_output(verbose):
        for name in ordered:
            _inject_feature(FEATURES[name], ns, manifest)

        if 'contract' in ordered:
            nc = importlib.import_module('.nb_contract', __package__)
            if reset_counts_on_inject:
                nc.reset_counts()
            timer_instance = nc.new_timer() if start_timer else None
            if reset_run_start_on_inject:
                nc.reset_run_start(timer_instance.started_utc if timer_instance is not None else None)
            if timer_instance is not None:
                ns['RUN_TIMER'] = timer_instance
                manifest.names['RUN_TIMER'] = 'contract'
                logger.info('contract - adding: RUN_TIMER')

        if metadata_config is not None:
            metadata = importlib.import_module('.metadata_conventions', __package__)
            metadata.set_active_config(metadata_config)
            ns['METADATA_CONFIG'] = metadata_config
            manifest.names['METADATA_CONFIG'] = 'metadata'
            logger.info('metadata-config - adding: METADATA_CONFIG custom instance')

        pkg = importlib.import_module(__package__ or 'fabric_utils')
        version = str(getattr(pkg, '__version__', '0.0.0'))
        manifest.version = version
        ns['FABRIC_UTILS_VERSION'] = version
        manifest.names['FABRIC_UTILS_VERSION'] = 'version'
        logger.info('version - adding: FABRIC_UTILS_VERSION as %s', version)

        ns['INJECTED'] = manifest
        manifest.names['INJECTED'] = 'version'

    return manifest


__all__ = [
    'DEFAULT_FEATURES',
    'FEATURES',
    'Feature',
    'InjectManifest',
    'active_spark',
    'init',
    'inject',
    'reset',
]

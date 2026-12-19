"""Centralized metadata naming conventions for Fabric notebooks.

All naming conventions are driven through :class:`MetadataConfig`. The module
exposes ``DEFAULT_CONFIG`` (the singleton instance), the timeline sentinel
strings, and lazily-built Spark timeline expressions.

This module never imports PySpark at import time. Call
:func:`timeline_expressions` to build Column expressions for a config.

Implementations customise naming via ``MetadataConfig.replace()``.
"""

from __future__ import annotations

import dataclasses
from datetime import datetime
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Final
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

if TYPE_CHECKING:
    from collections.abc import Mapping

    from pyspark.sql import Column


# ── Configurable metadata conventions ─────────────────────────────────────


@dataclasses.dataclass(frozen=True, slots=True)
class MetadataConfig:
    """Per-implementation metadata naming conventions.

    Every naming convention consumed by pattern functions, DataFrame helpers,
    and autorun injection is driven through an instance of this class.

    All column names use the ``__`` (double-underscore) prefix convention
    with ``snake_case`` naming.

    Parameters
    ----------
    landing_prefix, staging_prefix, psa_prefix, bronze_prefix, silver_prefix, gold_prefix : str
        Layer prefixes that :func:`build_table_name` and :func:`parse_table_name` put in front of table names.
    string_concatenator : str
        Separator used in composite business keys.
    object_name_concatenator : str
        Separator between the layer prefix and the name parts in :func:`build_table_name`.
    null_replacement : str
        Literal substituted for NULL values before hashing.
    hash_separator : str
        Separator placed between canonicalised column values before hashing.
    hash_bits : int
        Hash digest size in bits (``224``, ``256``, ``384`` or ``512``), used only by ``sha2``; ``xxhash64`` ignores it.
    hash_algorithm : str
        Hash family (``'sha2'`` or ``'xxhash64'``).
    start_of_time, end_of_time : str
        Timeline/SCD2 window sentinel timestamp strings.
    current_flag_true, current_flag_false : str
        Values stored in ``row_is_current``.
    change_type_insert, change_type_update, change_type_delete, change_type_unchanged : str
        Vocabulary written to ``row_change_type`` by Change/CT/CDC detection.
    psa_* : str
        Persistent staging area column names.
    int_* : str
        Integration / serving column names.
    bp_* : str
        Business-process flag column names.
    row_* : str
        Row-level audit, CDC and lineage column names.
    display_timezone : str
        IANA zone used for human-readable timestamps in logs and print
        helpers (data is always stored in UTC).
    control_schema : str
        Schema of the library's control tables (``<control_schema>.watermarks`` for
        :class:`~fabric_utils.patterns.watermark.WatermarkStore`). May carry a lakehouse and workspace prefix
        (``lakehouse.schema`` or ``workspace.lakehouse.schema``, backtick-quoted where a part has a dot).

    The PSA (``psa_*``), integration (``int_*``) and row (``row_*``) groups
    name some of the same logical columns (``__row_checksum``,
    ``__effective_start_ts``, ``__change_type``, ``__audit_id``). They are
    independent fields: overriding one does not change the others. Hashing and
    transforms read ``row_*``; PSA helpers read ``psa_*``.
    """

    # ── Layer prefixes ────────────────────────────────────────────────────
    landing_prefix: str = 'lnd'
    staging_prefix: str = 'stg'
    psa_prefix: str = 'psa'
    bronze_prefix: str = 'brz'
    silver_prefix: str = 'slv'
    gold_prefix: str = 'gld'

    # ── Naming tokens ─────────────────────────────────────────────────────
    string_concatenator: str = '~'
    object_name_concatenator: str = '_'

    # ── Hashing ───────────────────────────────────────────────────────────
    null_replacement: str = 'NVL'
    hash_separator: str = '|'
    hash_bits: int = 256
    hash_algorithm: str = 'sha2'

    # ── Timeline sentinels ────────────────────────────────────────────────
    start_of_time: str = '1900-01-01 00:00:00.000'
    end_of_time: str = '9999-12-31 00:00:00.000'

    # ── Flag and vocabulary tokens ────────────────────────────────────────
    current_flag_true: str = 'Y'
    current_flag_false: str = 'N'

    change_type_insert: str = 'I'
    change_type_update: str = 'U'
    change_type_delete: str = 'D'
    change_type_unchanged: str = 'N'

    # ── PSA column names ──────────────────────────────────────────────────
    psa_effective_from: str = '__effective_start_ts'
    psa_effective_to: str = '__effective_end_ts'
    psa_audit_id: str = '__audit_id'
    psa_change_type: str = '__change_type'
    psa_record_source: str = '__record_source'
    psa_checksum: str = '__row_checksum'

    # ── Integration / serving column names ────────────────────────────────
    int_source_system_code: str = '__source_system_code'
    int_source_system_name: str = '__source_system_name'
    int_source_system_instance: str = '__source_system_instance'
    int_event_timestamp: str = '__event_ts'
    int_effective_from: str = '__effective_start_ts'
    int_effective_to: str = '__effective_end_ts'
    int_effective_from_type: str = '__effective_from_type'
    int_sequence_number: str = '__sequence_number'
    int_change_type: str = '__change_type'
    int_audit_id: str = '__audit_id'
    int_audit_timestamp: str = '__audit_ts'
    int_checksum: str = '__row_checksum'

    # ── Business process columns ──────────────────────────────────────────
    bp_is_active: str = '__is_active'
    bp_is_adjusted: str = '__is_adjusted'
    bp_adjustment_reference: str = '__adjustment_reference'

    # ── Row / medallion audit columns ─────────────────────────────────────
    row_effective_end_ts: str = '__effective_end_ts'
    row_effective_start_ts: str = '__effective_start_ts'
    row_last_seen: str = '__last_seen_ts'
    row_inserted_ts: str = '__inserted_ts'
    row_updated_ts: str = '__updated_ts'
    row_inserted_run_id: str = '__inserted_run_id'
    row_updated_run_id: str = '__updated_run_id'
    row_is_current: str = '__is_current'
    row_business_key: str = '__business_key'
    row_surrogate_key: str = '__surrogate_key'
    row_key_column: str = '__key_column'
    row_checksum: str = '__row_checksum'
    row_watermark: str = '__watermark'
    row_iud_flag: str = '__iud_flag'
    row_source_file_name: str = '__source_file_name'
    row_source_file_metadata: str = '__source_file_metadata'
    row_change_type: str = '__change_type'

    # ── Locale / control ──────────────────────────────────────────────────
    display_timezone: str = 'UTC'

    # ── Control tables ────────────────────────────────────────────────────
    control_schema: str = 'meta'

    def __post_init__(self) -> None:
        """Validate field types, sentinels, flags and vocabularies."""
        for field in dataclasses.fields(self):
            if field.name == 'hash_bits':
                continue
            value = getattr(self, field.name)
            if not isinstance(value, str):
                raise TypeError(f'{field.name} must be str, got {type(value).__name__}')
            if not value.strip():
                raise ValueError(f'{field.name} must be a non-empty string')

        if isinstance(self.hash_bits, bool) or not isinstance(self.hash_bits, int):
            raise TypeError(f'hash_bits must be int, got {type(self.hash_bits).__name__}')
        if self.hash_bits not in (224, 256, 384, 512):
            raise ValueError(f'hash_bits must be one of 224/256/384/512, got {self.hash_bits}')
        if self.hash_algorithm not in ('sha2', 'xxhash64'):
            raise ValueError(f"hash_algorithm must be 'sha2' or 'xxhash64', got {self.hash_algorithm!r}")
        try:
            ZoneInfo(self.display_timezone)
        except ZoneInfoNotFoundError as exc:
            raise ValueError(f'display_timezone must be a valid IANA timezone, got {self.display_timezone!r}') from exc

        try:
            start = datetime.fromisoformat(self.start_of_time)
        except ValueError as exc:
            raise ValueError(f'start_of_time must be a valid ISO timestamp, got {self.start_of_time!r}') from exc
        try:
            end = datetime.fromisoformat(self.end_of_time)
        except ValueError as exc:
            raise ValueError(f'end_of_time must be a valid ISO timestamp, got {self.end_of_time!r}') from exc
        try:
            ordered = start < end
        except TypeError as exc:
            raise ValueError('start_of_time and end_of_time must use comparable timezone forms') from exc
        if not ordered:
            raise ValueError('start_of_time must be earlier than end_of_time')
        if self.current_flag_true == self.current_flag_false:
            raise ValueError('current_flag_true and current_flag_false must differ')
        change_types = {
            self.change_type_insert,
            self.change_type_update,
            self.change_type_delete,
            self.change_type_unchanged,
        }
        if len(change_types) != 4:
            raise ValueError(
                'change_type_insert, change_type_update, change_type_delete and change_type_unchanged must differ'
            )

    # ── Derived lookup helpers ────────────────────────────────────────────

    def layer_prefixes(self) -> dict[str, str]:
        """Return all layer prefixes as a plain dict."""
        return {
            'landing': self.landing_prefix,
            'staging': self.staging_prefix,
            'psa': self.psa_prefix,
            'bronze': self.bronze_prefix,
            'silver': self.silver_prefix,
            'gold': self.gold_prefix,
        }

    def hashing_config(self) -> dict[str, str | int]:
        """Return hashing parameters as a dict."""
        return {
            'null_replacement': self.null_replacement,
            'hash_separator': self.hash_separator,
            'hash_bits': self.hash_bits,
            'hash_algorithm': self.hash_algorithm,
        }

    def change_type_vocabulary(self) -> dict[str, str]:
        """Return the change-type vocabulary used by CDC detection and merges."""
        return {
            'insert': self.change_type_insert,
            'update': self.change_type_update,
            'delete': self.change_type_delete,
            'unchanged': self.change_type_unchanged,
        }

    def psa_columns(self) -> dict[str, str]:
        """Return PSA column names as a dict."""
        return {
            'effective_from': self.psa_effective_from,
            'effective_to': self.psa_effective_to,
            'audit_id': self.psa_audit_id,
            'change_type': self.psa_change_type,
            'record_source': self.psa_record_source,
            'checksum': self.psa_checksum,
        }

    def psa_column_order(self) -> tuple[str, ...]:
        """Return PSA columns in standard projection order."""
        return (
            self.psa_effective_from,
            self.psa_effective_to,
            self.psa_audit_id,
            self.psa_change_type,
            self.psa_record_source,
            self.psa_checksum,
        )

    def integration_columns(self) -> dict[str, str]:
        """Return integration/serving column names as a dict."""
        return {
            'source_system_code': self.int_source_system_code,
            'source_system_name': self.int_source_system_name,
            'source_system_instance': self.int_source_system_instance,
            'event_timestamp': self.int_event_timestamp,
            'effective_from': self.int_effective_from,
            'effective_to': self.int_effective_to,
            'effective_from_type': self.int_effective_from_type,
            'sequence_number': self.int_sequence_number,
            'change_type': self.int_change_type,
            'audit_id': self.int_audit_id,
            'audit_timestamp': self.int_audit_timestamp,
            'checksum': self.int_checksum,
        }

    def business_process_columns(self) -> dict[str, str]:
        """Return business-process column names as a dict."""
        return {
            'is_active': self.bp_is_active,
            'is_adjusted': self.bp_is_adjusted,
            'adjustment_reference': self.bp_adjustment_reference,
        }

    def row_audit_columns(self) -> dict[str, str]:
        """Return row-level audit column names as a dict."""
        return {
            'effective_end_ts': self.row_effective_end_ts,
            'effective_start_ts': self.row_effective_start_ts,
            'last_seen': self.row_last_seen,
            'inserted_ts': self.row_inserted_ts,
            'updated_ts': self.row_updated_ts,
            'inserted_run_id': self.row_inserted_run_id,
            'updated_run_id': self.row_updated_run_id,
            'is_current': self.row_is_current,
            'business_key': self.row_business_key,
            'surrogate_key': self.row_surrogate_key,
            'key_column': self.row_key_column,
            'checksum': self.row_checksum,
            'watermark': self.row_watermark,
            'iud_flag': self.row_iud_flag,
            'source_file_name': self.row_source_file_name,
            'source_file_metadata': self.row_source_file_metadata,
            'change_type': self.row_change_type,
        }

    def row_reserved_columns(self) -> tuple[str, ...]:
        """Return all row audit column names as a tuple (for exclusion checks)."""
        return tuple(self.row_audit_columns().values())

    def non_hash_columns(self) -> tuple[str, ...]:
        """Return all system columns that should be excluded from row hashing."""
        # Deduplicate while preserving order (PSA/int/bp share some column names)
        seen: set[str] = set()
        result: list[str] = []
        for col in (
            *self.psa_column_order(),
            *self.integration_columns().values(),
            *self.business_process_columns().values(),
            *self.row_reserved_columns(),
        ):
            if col not in seen:
                seen.add(col)
                result.append(col)
        return tuple(result)

    def default_temporal_order(self) -> tuple[str, ...]:
        """Return the default ordering columns for temporal queries."""
        return (
            self.int_effective_from,
            self.int_sequence_number,
            self.int_audit_id,
        )

    def timeline_literals(self) -> dict[str, str]:
        """Return the SCD2 window sentinels as strings."""
        return {'start': self.start_of_time, 'end': self.end_of_time}

    def replace(self, **overrides: Any) -> MetadataConfig:
        """Derive a config that differs in a few fields, without changing the original.

        Parameters
        ----------
        **overrides
            Field names to override (must be valid ``MetadataConfig`` fields).

        Examples
        --------
        >>> cfg = MetadataConfig().replace(row_checksum='row_hash')
        >>> cfg.row_checksum
        'row_hash'
        >>> MetadataConfig().row_checksum
        '__row_checksum'
        """
        return dataclasses.replace(self, **overrides)


DEFAULT_CONFIG: Final[MetadataConfig] = MetadataConfig()
_active_config: MetadataConfig = DEFAULT_CONFIG


def active_config() -> MetadataConfig:
    """Return the process-wide config helpers use when no ``config=`` is passed."""
    return _active_config


def set_active_config(config: MetadataConfig | None) -> MetadataConfig:
    """Set the process-wide default for helpers and return the previous config.

    Pass ``None`` to restore :data:`DEFAULT_CONFIG`.
    """
    global _active_config
    if config is not None and not isinstance(config, MetadataConfig):
        raise TypeError(f'config must be a MetadataConfig, got {type(config).__name__}')
    previous = _active_config
    _active_config = config if config is not None else DEFAULT_CONFIG
    return previous


# ── Table names ──────────────────────────────────────────────────────────

#: Characters Fabric reserves or some Fabric engine rejects in table names
#: (https://learn.microsoft.com/fabric/fundamentals/delta-lake-interoperability#special-characters-on-table-names).
RESERVED_TABLE_NAME_CHARACTERS: Final[str] = '"\'#%+:?`'


def build_table_name(layer: str, *parts: str, config: MetadataConfig | None = None) -> str:
    """Return a table name that starts with the layer prefix, for example ``slv_sales_orders``.

    The prefix comes from :meth:`MetadataConfig.layer_prefixes` and the parts are joined with
    ``object_name_concatenator``. The result is the table part only: combine it with a schema yourself, for example
    ``TableName(None, None, 'silver', build_table_name('silver', 'orders'))``.

    Parameters
    ----------
    layer : str
        Layer key: ``landing``, ``staging``, ``psa``, ``bronze``, ``silver`` or ``gold`` (any case).
    *parts : str
        Name parts after the prefix (at least one), for example a source system and an entity.
    config : MetadataConfig | None
        Naming conventions (default: the active config).

    Raises
    ------
    ValueError
        For an unknown layer, no parts, an empty part, or a character that Fabric reserves in table names
        (``" ' # % + : ?`` and the backtick).

    Examples
    --------
    >>> build_table_name('silver', 'sales', 'orders')
    'slv_sales_orders'
    >>> build_table_name('Gold', 'dim_customer')
    'gld_dim_customer'
    """
    cfg = config if config is not None else active_config()
    prefixes = cfg.layer_prefixes()
    key = layer.casefold() if isinstance(layer, str) else layer
    if key not in prefixes:
        raise ValueError(f'Unknown layer {layer!r}; expected one of {sorted(prefixes)}')
    if not parts:
        raise ValueError('build_table_name needs at least one name part after the layer')
    for part in parts:
        if not isinstance(part, str) or not part.strip():
            raise ValueError(f'name parts must be non-empty strings, got {part!r}')
        reserved = sorted({c for c in part if c in RESERVED_TABLE_NAME_CHARACTERS})
        if reserved:
            raise ValueError(f'name part {part!r} contains characters Fabric does not allow in table names: {reserved}')
    return cfg.object_name_concatenator.join((prefixes[key], *parts))


def _folded_prefix_end(name: str, head: str) -> int | None:
    """Return the index in *name* where the case-folded *head* ends, or ``None`` when *name* does not start with it.

    The index is found in *name* itself: ``casefold()`` can change the length (``'ß'`` folds to ``'ss'``), so the
    length of *head* cannot be used to slice *name*.
    """
    for end in range(len(name) + 1):
        folded = name[:end].casefold()
        if folded == head:
            return end
        if not head.startswith(folded):
            return None
    return None


def parse_table_name(name: str, config: MetadataConfig | None = None) -> tuple[str, str]:
    """Split a table name built by :func:`build_table_name` into its layer and the rest of the name.

    The prefix is matched without regard to case; when several prefixes match, the longest wins. The rest is
    returned as one string, because a part may itself contain the concatenator (``order_lines``).

    Parameters
    ----------
    name : str
        Table part of a name (no schema), for example ``slv_sales_orders``.
    config : MetadataConfig | None
        Naming conventions (default: the active config).

    Returns
    -------
    tuple[str, str]
        The layer key and the name after the prefix and concatenator.

    Raises
    ------
    ValueError
        When *name* does not start with a layer prefix followed by ``object_name_concatenator`` and more text.

    Examples
    --------
    >>> parse_table_name('slv_sales_orders')
    ('silver', 'sales_orders')
    """
    cfg = config if config is not None else active_config()
    if not isinstance(name, str):
        raise ValueError(f'name must be a string, got {type(name).__name__}')
    separator = cfg.object_name_concatenator
    candidates = sorted(cfg.layer_prefixes().items(), key=lambda item: len(item[1]), reverse=True)
    for layer, prefix in candidates:
        end = _folded_prefix_end(name, (prefix + separator).casefold())
        if end is not None and end < len(name):
            return layer, name[end:]
    raise ValueError(
        f'{name!r} does not start with a layer prefix and {separator!r}; '
        f'known prefixes: {sorted(cfg.layer_prefixes().values())}'
    )


# ── Timeline sentinels ───────────────────────────────────────────────────

START_OF_TIME: Final[str] = DEFAULT_CONFIG.start_of_time
END_OF_TIME: Final[str] = DEFAULT_CONFIG.end_of_time

TIMELINE_LITERALS: Final[Mapping[str, str]] = MappingProxyType(DEFAULT_CONFIG.timeline_literals())


def timeline_expressions(config: MetadataConfig | None = None) -> dict[str, Column]:
    """Return ``{'start': Column, 'end': Column}`` timestamp literals for *config*.

    Imports PySpark on call, not on module import.
    """
    cfg = config if config is not None else active_config()
    try:
        from pyspark.sql import SparkSession
        from pyspark.sql import functions as F
    except ModuleNotFoundError as exc:  # pragma: no cover - environment-specific
        raise RuntimeError('timeline_expressions() requires PySpark') from exc
    if SparkSession.getActiveSession() is None:
        raise RuntimeError('timeline_expressions() requires an active SparkSession')
    return {
        'start': F.lit(cfg.start_of_time).cast('timestamp'),
        'end': F.lit(cfg.end_of_time).cast('timestamp'),
    }


__all__ = [
    'DEFAULT_CONFIG',
    'END_OF_TIME',
    'START_OF_TIME',
    'TIMELINE_LITERALS',
    'MetadataConfig',
    'active_config',
    'build_table_name',
    'parse_table_name',
    'set_active_config',
    'timeline_expressions',
]

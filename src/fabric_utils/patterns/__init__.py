"""DataFrame hashing, transforms, Delta appends, overwrites and merges, watermark stores and change data feed helpers for Fabric notebooks."""

from __future__ import annotations

from importlib import import_module
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # pragma: no cover - import-time only hints
    from .cdc import apply_changes, enable_cdf, feed_start_version, read_changes, version_window
    from .changes import detect_changes
    from .hashing import (
        business_key_expr,
        canonical_column_expr,
        canonical_text_expr,
        digest_expr,
        hashable_columns,
        row_hash_expr,
        surrogate_key_expr,
        with_business_key,
        with_row_hash,
    )
    from .merge import MergeMetrics, append, append_dedup, merge_into, overwrite, scd1_upsert, scd2_merge
    from .transforms import (
        add_operational_metadata,
        calculate_row_checksum,
        deduplicate,
        enrich,
        enrich_raw,
        filter_watermark,
        flatten_json,
        top_one_with_ties,
    )
    from .watermark import DirectWatermarkStore, WatermarkStore, WatermarkStoreProtocol

__all__ = [
    'DirectWatermarkStore',
    'MergeMetrics',
    'WatermarkStore',
    'WatermarkStoreProtocol',
    'add_operational_metadata',
    'append',
    'append_dedup',
    'apply_changes',
    'business_key_expr',
    'calculate_row_checksum',
    'canonical_column_expr',
    'canonical_text_expr',
    'deduplicate',
    'detect_changes',
    'digest_expr',
    'enable_cdf',
    'enrich',
    'enrich_raw',
    'feed_start_version',
    'filter_watermark',
    'flatten_json',
    'hashable_columns',
    'merge_into',
    'overwrite',
    'read_changes',
    'row_hash_expr',
    'scd1_upsert',
    'scd2_merge',
    'surrogate_key_expr',
    'top_one_with_ties',
    'version_window',
    'with_business_key',
    'with_row_hash',
]

_LAZY_ATTRS: dict[str, str] = {
    'DirectWatermarkStore': 'watermark',
    'MergeMetrics': 'merge',
    'WatermarkStore': 'watermark',
    'WatermarkStoreProtocol': 'watermark',
    'add_operational_metadata': 'transforms',
    'append': 'merge',
    'append_dedup': 'merge',
    'apply_changes': 'cdc',
    'business_key_expr': 'hashing',
    'calculate_row_checksum': 'transforms',
    'canonical_column_expr': 'hashing',
    'canonical_text_expr': 'hashing',
    'deduplicate': 'transforms',
    'detect_changes': 'changes',
    'digest_expr': 'hashing',
    'enable_cdf': 'cdc',
    'enrich': 'transforms',
    'enrich_raw': 'transforms',
    'feed_start_version': 'cdc',
    'filter_watermark': 'transforms',
    'flatten_json': 'transforms',
    'hashable_columns': 'hashing',
    'merge_into': 'merge',
    'overwrite': 'merge',
    'read_changes': 'cdc',
    'row_hash_expr': 'hashing',
    'scd1_upsert': 'merge',
    'scd2_merge': 'merge',
    'surrogate_key_expr': 'hashing',
    'top_one_with_ties': 'transforms',
    'version_window': 'cdc',
    'with_business_key': 'hashing',
    'with_row_hash': 'hashing',
}


def __getattr__(name: str) -> Any:
    """Lazily import pattern helpers as they are accessed."""
    module_name = _LAZY_ATTRS.get(name)
    if not module_name:
        raise AttributeError(f"module '{__name__}' has no attribute '{name}'")

    module = import_module(f'.{module_name}', __name__)
    value = getattr(module, name)
    globals()[name] = value  # cache for future lookups
    return value

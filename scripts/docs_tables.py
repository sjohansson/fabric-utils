"""Generate the Markdown tables that README.md and specs/conventions.md embed.

Usage
-----
Print one table::

    python scripts/docs_tables.py features
    python scripts/docs_tables.py spark-settings
    python scripts/docs_tables.py metadata

Regenerate the tables inside a file (after changing ``autorun.FEATURES``, ``spark_settings.SETTINGS`` or
``MetadataConfig``)::

    python scripts/docs_tables.py --write README.md
    python scripts/docs_tables.py --write specs/conventions.md

Fail (exit 1) when a file's tables are out of date::

    python scripts/docs_tables.py --check README.md

A table lives between ``<!-- generated:NAME:start -->`` and ``<!-- generated:NAME:end -->`` markers. Without a
table name, ``--check`` and ``--write`` handle every table that has markers in the file.
"""

from __future__ import annotations

import argparse
import dataclasses
import importlib
import re
import sys
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / 'src'
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

TABLE_NAMES = ('features', 'spark-settings', 'metadata')

# Extra distributions a feature needs beyond the core dependencies.
FEATURE_EXTRAS: dict[str, str] = {'keyvault': '`keyvault` extra (`azure-keyvault-secrets`)'}

# Names `inject()` binds for a feature besides its module symbols (see autorun.inject).
FEATURE_EXTRA_NAMES: dict[str, tuple[str, ...]] = {'contract': ('RUN_TIMER',)}

METADATA_GROUPS: tuple[tuple[str, str], ...] = (
    ('landing_prefix', 'Layer prefixes'),
    ('string_concatenator', 'Naming tokens'),
    ('null_replacement', 'Hashing'),
    ('start_of_time', 'Timeline sentinels'),
    ('current_flag_true', 'Flag and vocabulary tokens'),
    ('psa_effective_from', 'PSA columns'),
    ('int_source_system_code', 'Integration columns'),
    ('bp_is_active', 'Business-process columns'),
    ('row_effective_end_ts', 'Row audit columns'),
    ('display_timezone', 'Locale'),
    ('control_schema', 'Control tables'),
)

_HASH = '`patterns.hashing`'
_TRANSFORMS = '`patterns.transforms`'
_MERGE = '`patterns.merge`'
_CHANGES = '`patterns.changes`'
_CDC = '`patterns.cdc`'
_TABLES = '`lakehouse.tables` (`ensure_table_for`)'
_NAMES = '`build_table_name`, `parse_table_name`'
_ORDER = '`utils.frames.proper_order_columns` (default order)'
_EXCLUDED = 'Hashing exclusions'
_NO_EXCLUDE = 'Excluded from hashing (`non_hash_columns()`); no helper reads the name'

# Hand-kept: which helper reads each field, traced with `grep` over src/ (2026-11-16). Fields not listed fall
# back to the group default below. Keep it in step with the code: a field that no helper reads and that is not a
# hashing exclusion should get a consumer or be removed.
METADATA_CONSUMERS: dict[str, str] = {
    'landing_prefix': _NAMES,
    'staging_prefix': _NAMES,
    'psa_prefix': _NAMES,
    'bronze_prefix': _NAMES,
    'silver_prefix': _NAMES,
    'gold_prefix': _NAMES,
    'string_concatenator': f'{_HASH} (business and surrogate keys), {_TRANSFORMS}',
    'object_name_concatenator': _NAMES,
    'null_replacement': f'{_HASH}, {_TRANSFORMS}',
    'hash_separator': f'{_HASH} (row checksum)',
    'hash_bits': f'{_HASH} (`sha2` only)',
    'hash_algorithm': f'{_HASH}',
    'start_of_time': f'{_TRANSFORMS}, `timeline_expressions()`',
    'end_of_time': f'{_TRANSFORMS}, {_MERGE} (`scd2_merge`), `timeline_expressions()`',
    'current_flag_true': f'{_TRANSFORMS}, {_MERGE}',
    'current_flag_false': f'{_MERGE} (`scd2_merge` closes, `soft_delete`)',
    'change_type_insert': f'{_CHANGES}, {_CDC}, {_MERGE} (`scd2_merge`)',
    'change_type_update': f'{_CHANGES}, {_CDC}, {_MERGE} (`scd2_merge`)',
    'change_type_delete': f'{_CHANGES}, {_CDC}, {_MERGE}, `utils.delta` (materialized lake view delete marker)',
    'change_type_unchanged': f'{_CHANGES}, {_CDC} (skipped by `apply_changes`)',
    'psa_effective_from': f'{_EXCLUDED}, `utils.delta` (materialized lake view), {_ORDER}',
    'psa_effective_to': f'{_EXCLUDED}, {_ORDER}',
    'psa_audit_id': f'{_EXCLUDED}, `utils.delta` (MLV tie-break), {_ORDER}',
    'psa_change_type': f'{_EXCLUDED}, `utils.delta` (materialized lake view), {_ORDER}',
    'psa_record_source': f'{_EXCLUDED}, {_ORDER}',
    'psa_checksum': f'{_EXCLUDED}, {_ORDER}',
    'int_sequence_number': f'{_EXCLUDED}, {_TRANSFORMS} (`deduplicate` default ordering)',
    'row_business_key': f'{_HASH}, {_TRANSFORMS}, {_MERGE} (`scd2_merge`)',
    'row_checksum': f'{_HASH}, {_TRANSFORMS}, {_MERGE}, {_CHANGES}, {_TABLES}',
    'row_surrogate_key': f'{_TRANSFORMS}, {_MERGE} (`scd2_merge`)',
    'row_effective_start_ts': f'{_TRANSFORMS}, {_MERGE} (`scd2_merge`), {_TABLES}',
    'row_effective_end_ts': f'{_TRANSFORMS}, {_MERGE} (`scd2_merge`), {_TABLES}',
    'row_is_current': f'{_TRANSFORMS}, {_MERGE}, {_TABLES}',
    'row_inserted_ts': f'{_TRANSFORMS}',
    'row_updated_ts': f'{_TRANSFORMS}',
    'row_inserted_run_id': f'{_TRANSFORMS}',
    'row_updated_run_id': f'{_TRANSFORMS}',
    'row_last_seen': f'{_TRANSFORMS}',
    'row_key_column': f'{_TRANSFORMS}',
    'row_watermark': f'{_TRANSFORMS}',
    'row_source_file_name': f'{_TRANSFORMS}',
    'row_source_file_metadata': f'{_TRANSFORMS}',
    'row_change_type': f'{_CHANGES}, {_CDC}, {_MERGE}, {_TABLES}',
    'display_timezone': '`utils.print` (notebook output)',
    'control_schema': '`patterns.WatermarkStore` (default table `<control_schema>.watermarks`)',
}

METADATA_GROUP_DEFAULT: dict[str, str] = {
    'PSA columns': _NO_EXCLUDE,
    'Integration columns': _NO_EXCLUDE,
    'Business-process columns': _NO_EXCLUDE,
    'Row audit columns': _NO_EXCLUDE,
}


def _cell(text: str) -> str:
    """Escape a value for a Markdown table cell."""
    return text.replace('|', '\\|').replace('\n', ' ')


def _table(header: tuple[str, ...], rows: Sequence[tuple[str, ...]]) -> str:
    lines = [
        '| ' + ' | '.join(header) + ' |',
        '| ' + ' | '.join('---' for _ in header) + ' |',
        *('| ' + ' | '.join(_cell(c) for c in row) + ' |' for row in rows),
    ]
    return '\n'.join(lines)


def features_table() -> str:
    """Return one row per ``autorun.FEATURES`` entry."""
    autorun = importlib.import_module('fabric_utils.autorun')
    rows: list[tuple[str, ...]] = []
    for key, feature in autorun.FEATURES.items():
        module = importlib.import_module(feature.module, 'fabric_utils')
        names: list[str] = []
        if feature.alias:
            names.append(feature.alias)
        if feature.names is None:
            module_names = list(getattr(module, '__all__', ()))
            spark_names = getattr(module, 'SPARK_NAMES', ())
            names.extend(sorted({*module_names, *spark_names}))  # same list with or without PySpark
        else:
            names.extend(feature.names)
        names.extend(FEATURE_EXTRA_NAMES.get(key, ()))
        if feature.version_name:
            names.append(feature.version_name)
        injected = ', '.join(f'`{n}`' for n in names)
        default = 'default' if key in autorun.DEFAULT_FEATURES else 'opt-in'
        rows.append((f'`{key}`', default, feature.description, injected, FEATURE_EXTRAS.get(key, 'none')))
    return _table(('Feature', 'Default', 'Description', 'Names injected', 'Extra dependency'), rows)


def spark_settings_table() -> str:
    """Return one row per ``spark_settings.SETTINGS`` entry."""
    spark_settings = importlib.import_module('fabric_utils.spark_settings')
    rows = [
        (f'`{s.key}`', f'`{s.value}`', s.reason, f'[docs]({s.source})')
        for s in spark_settings.SETTINGS  # keep declaration order (grouped by purpose)
    ]
    return _table(('Key', 'Value', 'Reason', 'Source'), rows)


def _group_of(field_name: str) -> str:
    group = ''
    names = [f.name for f in _metadata_fields()]
    start_index = dict(METADATA_GROUPS)
    for name in names:
        if name in start_index:
            group = start_index[name]
        if name == field_name:
            return group
    return group


def _metadata_fields() -> tuple[dataclasses.Field[object], ...]:
    module = importlib.import_module('fabric_utils.metadata_conventions')
    return dataclasses.fields(module.MetadataConfig)


def metadata_table() -> str:
    """Return one row per ``MetadataConfig`` field."""
    rows: list[tuple[str, ...]] = []
    for f in _metadata_fields():
        group = _group_of(f.name)
        consumer = METADATA_CONSUMERS.get(f.name) or METADATA_GROUP_DEFAULT.get(group, 'No helper reads this field')
        rows.append((f'`{f.name}`', f'`{f.default}`', group, consumer))
    return _table(('Field', 'Default', 'Group', 'Consumed by'), rows)


BUILDERS = {'features': features_table, 'spark-settings': spark_settings_table, 'metadata': metadata_table}


def _markers(name: str) -> tuple[str, str]:
    return f'<!-- generated:{name}:start -->', f'<!-- generated:{name}:end -->'


def _block_pattern(name: str) -> re.Pattern[str]:
    start, end = _markers(name)
    return re.compile(rf'({re.escape(start)})\n(.*?)\n?({re.escape(end)})', re.DOTALL)


def _read(path: Path) -> str:
    return path.read_text(encoding='utf-8').replace('\r\n', '\n')


def sync_file(path: Path, names: list[str], *, write: bool) -> list[str]:
    """Compare (or rewrite) the generated blocks of *path*; return the names that were out of date."""
    text = _read(path)
    stale: list[str] = []
    for name in names:
        pattern = _block_pattern(name)
        match = pattern.search(text)
        if match is None:
            raise SystemExit(f'{path}: no <!-- generated:{name}:start/end --> markers found')
        table = BUILDERS[name]()
        if match.group(2).strip() != table.strip():
            stale.append(name)
            text = text[: match.start()] + f'{match.group(1)}\n{table}\n{match.group(3)}' + text[match.end() :]
    if write and stale:
        path.write_text(text, encoding='utf-8', newline='\n')
    return stale


def names_in(path: Path) -> list[str]:
    """Return the table names that have a start marker in *path*."""
    text = _read(path)
    return [n for n in TABLE_NAMES if _markers(n)[0] in text]


def main(argv: list[str] | None = None) -> int:
    """Entry point; returns the process exit code."""
    parser = argparse.ArgumentParser(description=__doc__.split('\n')[0] if __doc__ else None)
    parser.add_argument('table', nargs='?', choices=TABLE_NAMES, help='table to print or limit --check/--write to')
    action = parser.add_mutually_exclusive_group()
    action.add_argument('--check', metavar='FILE', type=Path, help='exit 1 when the generated blocks are stale')
    action.add_argument('--write', metavar='FILE', type=Path, help='rewrite the generated blocks in FILE')
    args = parser.parse_args(argv)

    target = args.check or args.write
    if target is None:
        if args.table is None:
            parser.error('give a table name, --check FILE or --write FILE')
        print(BUILDERS[args.table]())
        return 0

    names = [args.table] if args.table else names_in(target)
    if not names:
        print(f'{target}: no generated tables found', file=sys.stderr)
        return 1
    stale = sync_file(target, names, write=args.write is not None)
    if args.check and stale:
        print(
            f'{target}: out of date: {", ".join(stale)}. Run: python scripts/docs_tables.py --write {target}',
            file=sys.stderr,
        )
        return 1
    if args.write and stale:
        print(f'{target}: updated {", ".join(stale)}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())

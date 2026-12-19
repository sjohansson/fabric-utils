"""Fabric lakehouse discovery, path resolution and Delta maintenance.

Why this package: notebooks need to find tables, build their storage paths and keep Delta tables healthy without
hard-coding workspace GUIDs or lakehouse layouts.

Concepts

* A **flat lakehouse** stores tables as ``Tables/<table>``. A **schema-enabled lakehouse** stores them as
  ``Tables/<schema>/<table>`` (for example ``Tables/dbo/sales``) and has a default schema.
* Table data lives under the lakehouse's ``Tables/`` folder. The full OneLake location is an ``abfss://`` path such
  as ``abfss://<workspace>@onelake.dfs.fabric.microsoft.com/<lakehouse>.Lakehouse/Tables/dbo/sales``.
* Use a **catalog name** (``schema.table`` or ``lakehouse.schema.table``) for tables in the attached lakehouse, where
  Spark SQL can resolve the name. Use a **path** (``abfss://...`` or ``Tables/...``) for a lakehouse in another
  workspace or when no catalog entry exists. :func:`resolve_table_path` turns a name into a path.
* Workspace-wide functions (``optimize_all_tables``, ``vacuum_all_tables``, ``drop_tables_by_pattern``) default to
  ``dry_run=True`` because they touch many tables at once. They return the statements they would run; pass
  ``dry_run=False`` to execute them, and ``confirm=True`` as well to drop tables.
* ``VACUUM`` deletes the old files that time travel and concurrent readers may still need. A retention below the
  table's ``delta.deletedFileRetentionDuration`` (Delta's default is :data:`VACUUM_MINIMUM_RETENTION_HOURS`, 168
  hours or 7 days) is refused unless you pass ``force=True``.
* The Delta 4.2 features used here (liquid clustering, deletion vectors, ``REORG``) are Spark-only: they run through
  a Spark session and are not available to Python (non-Spark) notebooks.

Modules

* :mod:`~fabric_utils.lakehouse.catalog` — workspace / lakehouse lookup,
  schema-enabled detection, table listing and storage-path resolution.
* :mod:`~fabric_utils.lakehouse.tables` — create schemas and Delta tables with clustering and table properties
  (``TablePolicy`` presets per layer), and check that the SQL analytics endpoint and Direct Lake can read them.
* :mod:`~fabric_utils.lakehouse.maintenance` — ``OPTIMIZE`` / ``VACUUM`` /
  ``REORG`` / liquid clustering / table health for Delta Lake 4.2 on Fabric
  Runtime 2.0, per table and workspace-wide.
* :mod:`~fabric_utils.utils.delta` — table-existence and materialized lake view helpers.

Heavy dependencies (PySpark, requests) are imported lazily so the package can
be imported — and the config/dataclasses used — without a Spark session.

See ``docs/maintenance.md`` for the maintenance guide.
"""

from __future__ import annotations

from importlib import import_module
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # pragma: no cover - import-time only hints
    from .catalog import (
        LakehouseInfo,
        TableName,
        TableRef,
        current_workspace_id,
        current_workspace_name,
        default_lakehouse_name,
        get_all_lakehouses,
        get_lakehouse,
        is_current_workspace,
        is_schema_enabled,
        list_all_tables,
        quote_identifier,
        relative_table_path,
        resolve_table_path,
        runtime_context,
        split_identifier,
        sql_string_literal,
    )
    from .maintenance import (
        VACUUM_MINIMUM_RETENTION_HOURS,
        MaintenanceError,
        MaintenanceResult,
        TableHealth,
        TableRowCount,
        count_all_table_rows,
        drop_tables_by_pattern,
        optimize_all_tables,
        optimize_table,
        purge_deletion_vectors,
        set_liquid_clustering,
        table_health,
        target_identifier,
        vacuum_all_tables,
        vacuum_table,
    )
    from .tables import (
        TableFeatures,
        TablePolicy,
        apply_policy,
        assert_fabric_compatible,
        describe_table_features,
        ensure_schema,
        ensure_table,
        ensure_table_for,
    )

__all__ = [  # noqa: RUF022
    'LakehouseInfo',
    'MaintenanceError',
    'MaintenanceResult',
    'TableFeatures',
    'TableHealth',
    'TableName',
    'TablePolicy',
    'TableRef',
    'TableRowCount',
    'VACUUM_MINIMUM_RETENTION_HOURS',
    'apply_policy',
    'assert_fabric_compatible',
    'count_all_table_rows',
    'current_workspace_id',
    'current_workspace_name',
    'default_lakehouse_name',
    'describe_table_features',
    'drop_tables_by_pattern',
    'ensure_schema',
    'ensure_table',
    'ensure_table_for',
    'get_all_lakehouses',
    'get_lakehouse',
    'is_current_workspace',
    'is_schema_enabled',
    'list_all_tables',
    'optimize_all_tables',
    'optimize_table',
    'purge_deletion_vectors',
    'quote_identifier',
    'relative_table_path',
    'resolve_table_path',
    'runtime_context',
    'set_liquid_clustering',
    'split_identifier',
    'sql_string_literal',
    'table_health',
    'target_identifier',
    'vacuum_all_tables',
    'vacuum_table',
]

_LAZY_ATTRS: dict[str, str] = {
    'LakehouseInfo': 'catalog',
    'TableName': 'catalog',
    'TableRef': 'catalog',
    'current_workspace_id': 'catalog',
    'current_workspace_name': 'catalog',
    'default_lakehouse_name': 'catalog',
    'get_all_lakehouses': 'catalog',
    'get_lakehouse': 'catalog',
    'is_current_workspace': 'catalog',
    'is_schema_enabled': 'catalog',
    'list_all_tables': 'catalog',
    'quote_identifier': 'catalog',
    'relative_table_path': 'catalog',
    'resolve_table_path': 'catalog',
    'runtime_context': 'catalog',
    'split_identifier': 'catalog',
    'sql_string_literal': 'catalog',
    'VACUUM_MINIMUM_RETENTION_HOURS': 'maintenance',
    'MaintenanceError': 'maintenance',
    'MaintenanceResult': 'maintenance',
    'TableHealth': 'maintenance',
    'TableRowCount': 'maintenance',
    'count_all_table_rows': 'maintenance',
    'drop_tables_by_pattern': 'maintenance',
    'optimize_all_tables': 'maintenance',
    'optimize_table': 'maintenance',
    'purge_deletion_vectors': 'maintenance',
    'set_liquid_clustering': 'maintenance',
    'table_health': 'maintenance',
    'target_identifier': 'maintenance',
    'vacuum_all_tables': 'maintenance',
    'vacuum_table': 'maintenance',
    'TableFeatures': 'tables',
    'TablePolicy': 'tables',
    'apply_policy': 'tables',
    'assert_fabric_compatible': 'tables',
    'describe_table_features': 'tables',
    'ensure_schema': 'tables',
    'ensure_table': 'tables',
    'ensure_table_for': 'tables',
}


def __getattr__(name: str) -> Any:
    """Lazily import lakehouse helpers as they are accessed."""
    module_name = _LAZY_ATTRS.get(name)
    if not module_name:
        raise AttributeError(f"module '{__name__}' has no attribute '{name}'")

    module = import_module(f'.{module_name}', __name__)
    value = getattr(module, name)
    globals()[name] = value  # cache for future lookups
    return value

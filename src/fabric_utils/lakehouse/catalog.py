"""Fabric lakehouse discovery and path resolution.

Thin, Spark-free helpers around ``notebookutils.lakehouse`` and
``notebookutils.runtime.context`` that answer three questions notebooks keep
asking:

* *Which workspace / default lakehouse am I running in?* —
  :func:`current_workspace_id`, :func:`default_lakehouse_name`.
* *Is this lakehouse schema-enabled and where do its tables live?* —
  :func:`get_lakehouse`, :func:`is_schema_enabled`, :func:`resolve_table_path`.
* *Which tables exist, across every schema?* — :func:`list_all_tables`.

Only :func:`list_all_tables` touches Spark (``SHOW SCHEMAS`` / ``SHOW TABLES``
with fully-qualified names — it never issues ``USE`` and therefore never
mutates session state). When no session is available it falls back to the
OneLake Delta table API with percent-encoded path segments.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

from fabric_utils.utils._fabric_rest import ONELAKE_TABLE_API_BASE_URL, OneLakeTableClient
from fabric_utils.utils._notebookutils_stub import lazy_notebookutils

if TYPE_CHECKING:
    from collections.abc import Iterable

    from pyspark.sql import SparkSession

notebookutils = lazy_notebookutils()

__all__ = [
    'LakehouseInfo',
    'TableName',
    'TableRef',
    'current_workspace_id',
    'current_workspace_name',
    'default_lakehouse_name',
    'get_all_lakehouses',
    'get_lakehouse',
    'is_current_workspace',
    'is_schema_enabled',
    'list_all_tables',
    'quote_identifier',
    'relative_table_path',
    'resolve_table_path',
    'runtime_context',
    'split_identifier',
    'sql_string_literal',
]

logger = logging.getLogger(__name__)

TABLES_FOLDER = 'Tables'
_INFORMATION_SCHEMA = 'information_schema'


# ── Data classes ──────────────────────────────────────────────────────────


@dataclass(frozen=True)
class LakehouseInfo:
    """Lakehouse descriptor returned by :func:`get_lakehouse` / :func:`get_all_lakehouses`.

    Parameters
    ----------
    display_name : str
        Lakehouse display name.
    id : str
        Lakehouse item GUID.
    schema_enabled : bool
        ``True`` when the lakehouse uses the ``Tables/<schema>/<table>`` layout.
    workspace_id : str
        Workspace GUID the lakehouse belongs to.
    abfs_path : str
        ``abfss://`` root of the lakehouse (empty when not reported).
    default_schema : str | None
        Default schema of a schema-enabled lakehouse (``None`` for flat lakehouses).
    """

    display_name: str
    id: str
    schema_enabled: bool
    workspace_id: str = ''
    abfs_path: str = ''
    default_schema: str | None = None

    @property
    def tables_root(self) -> str:
        """Return the ``Tables`` folder of the lakehouse (ABFSS when known, else relative)."""
        return f'{self.abfs_path.rstrip("/")}/{TABLES_FOLDER}' if self.abfs_path else TABLES_FOLDER

    def table_path(self, table: str, schema: str | None = None) -> str:
        """Return the storage path of ``table`` in this lakehouse.

        Schema-enabled lakehouses resolve to ``<root>/Tables/<schema>/<table>``
        (``schema`` defaults to :attr:`default_schema`); flat lakehouses ignore
        ``schema`` and resolve to ``<root>/Tables/<table>``.
        """
        workspace_part, lakehouse_part, schema_part, table_part = _split_name(table, schema)
        if workspace_part:
            raise ValueError(f'Table paths cannot include a workspace name: {table!r}')
        if lakehouse_part and lakehouse_part.casefold() != self.display_name.casefold():
            raise ValueError(
                f'Table name targets lakehouse {lakehouse_part!r}, but this LakehouseInfo is {self.display_name!r}'
            )
        if self.schema_enabled:
            effective_schema = schema_part or self.default_schema
            if not effective_schema:
                raise ValueError(
                    f"Lakehouse {self.display_name!r} is schema-enabled; pass schema='dbo' or use 'dbo.table'."
                )
            return f'{self.tables_root}/{effective_schema}/{table_part}'
        if schema_part:
            raise ValueError(f'Flat lakehouse {self.display_name!r} does not support a schema.')
        return f'{self.tables_root}/{table_part}'


@dataclass(frozen=True)
class TableName:
    """A one to four part table name: ``[[[workspace.]lakehouse.]schema.]table``.

    Parameters
    ----------
    workspace : str | None
        Workspace name (four-part names only).
    lakehouse : str | None
        Lakehouse name.
    schema : str | None
        Schema name.
    table : str
        Table name.

    Notes
    -----
    Four-part names that point at a second workspace are rendered as Fabric documents them, but
    they have not been run against a second workspace.

    Examples
    --------
    >>> name = TableName.parse('`my.lake`.dbo.sales')
    >>> name.sql
    '`my.lake`.`dbo`.`sales`'
    >>> name.with_defaults(lakehouse='other').lakehouse
    'my.lake'
    >>> TableName.parse('dbo.sales').relative_path
    'Tables/dbo/sales'
    """

    workspace: str | None
    lakehouse: str | None
    schema: str | None
    table: str

    def __post_init__(self) -> None:
        """Reject empty parts and a workspace without a lakehouse and schema.

        A workspace without a schema would render as three parts, which Spark reads as
        ``lakehouse.schema.table`` and so points at a different table.
        """
        if not self.table:
            raise ValueError('table must not be empty')
        for label, value in (('workspace', self.workspace), ('lakehouse', self.lakehouse), ('schema', self.schema)):
            if value is not None and not value:
                raise ValueError(f'{label} must not be empty')
        if self.workspace and not self.lakehouse:
            raise ValueError('a workspace part requires a lakehouse part')
        if self.workspace and not self.schema:
            raise ValueError('a workspace part requires a schema part (four-part names only)')

    @classmethod
    def parse(cls, text: str) -> TableName:
        """Parse one to four dotted, optionally backtick-quoted parts.

        Doubled backticks inside a quoted part escape a backtick.

        Raises
        ------
        ValueError
            On empty parts, more than four parts or unbalanced backticks.

        Examples
        --------
        >>> TableName.parse('lh.dbo.sales').lakehouse
        'lh'
        """
        parts = split_identifier(text)
        if len(parts) > 4:
            raise ValueError(f'Table name {text!r} has more than four identifier parts')
        padded: list[str | None] = [None] * (4 - len(parts)) + list(parts)
        return cls(padded[0], padded[1], padded[2], parts[-1])

    @property
    def sql(self) -> str:
        """Return the backtick-quoted SQL identifier of the parts present."""
        parts = [p for p in (self.workspace, self.lakehouse, self.schema, self.table) if p]
        return quote_identifier(*parts)

    @property
    def relative_path(self) -> str:
        """Return ``Tables/<schema>/<table>`` (``Tables/<table>`` without a schema)."""
        return relative_table_path(quote_identifier(self.table), self.schema)

    def with_defaults(self, *, lakehouse: str | None = None, schema: str | None = None) -> TableName:
        """Return a copy with a missing lakehouse and/or schema filled in."""
        return replace(
            self,
            lakehouse=self.lakehouse or lakehouse,
            schema=self.schema or schema,
        )

    def __str__(self) -> str:
        """Return :attr:`sql`."""
        return self.sql


@dataclass(frozen=True)
class TableRef:
    """Fully-qualified table reference within a lakehouse."""

    lakehouse: str
    schema: str | None
    table: str

    @property
    def name(self) -> TableName:
        """Return this reference as a :class:`TableName`."""
        return TableName(None, self.lakehouse, self.schema, self.table)

    @property
    def qualified_name(self) -> str:
        """Return the backtick-escaped Spark SQL identifier."""
        if self.schema:
            return quote_identifier(self.lakehouse, self.schema, self.table)
        return quote_identifier(self.lakehouse, self.table)

    @property
    def relative_path(self) -> str:
        """Return the path relative to the lakehouse root (``Tables/[schema/]table``)."""
        return relative_table_path(quote_identifier(self.table), self.schema)


# ── Runtime context ───────────────────────────────────────────────────────


def runtime_context() -> dict[str, Any]:
    """Return ``notebookutils.runtime.context`` as a plain dictionary."""
    context = getattr(getattr(notebookutils, 'runtime', None), 'context', None)
    if context is None:
        return {}
    try:
        return dict(context)
    except Exception:  # pragma: no cover - defensive against exotic runtime objects
        return {}


def _context_value(key: str) -> str | None:
    value = runtime_context().get(key)
    return str(value) if value else None


def current_workspace_id() -> str | None:
    """Return the GUID of the workspace the notebook runs in (``None`` outside Fabric)."""
    return _context_value('currentWorkspaceId')


def current_workspace_name() -> str | None:
    """Return the display name of the workspace the notebook runs in (``None`` outside Fabric)."""
    return _context_value('currentWorkspaceName')


def default_lakehouse_name() -> str | None:
    """Return the display name of the notebook's default lakehouse, if one is attached."""
    return _context_value('defaultLakehouseName')


# ── Lakehouse lookup ──────────────────────────────────────────────────────


def _attr(obj: Any, name: str, default: Any = None) -> Any:
    """Read ``name`` from an object attribute or mapping key."""
    if isinstance(obj, dict):
        return obj.get(name, default)
    return getattr(obj, name, default)


def _properties(artifact: Any) -> dict[str, Any]:
    props = _attr(artifact, 'properties', None) or {}
    try:
        return dict(props)
    except Exception:  # pragma: no cover - defensive
        return {}


def _normalize_guid(value: str | None) -> str:
    return (value or '').strip().lower()


def is_current_workspace(workspace_id: str | None) -> bool:
    """Return whether *workspace_id* is empty or matches the notebook workspace."""
    return not workspace_id or _normalize_guid(workspace_id) == _normalize_guid(current_workspace_id())


def _lakehouse_artifact(name: str | None, workspace_id: str | None) -> Any:
    api = notebookutils.lakehouse
    getter = getattr(api, 'getWithProperties', None) or api.get
    if not name:
        # "The default lakehouse" only exists for the notebook's own workspace.
        if workspace_id and _normalize_guid(workspace_id) != _normalize_guid(current_workspace_id()):
            raise ValueError(
                'A lakehouse name is required when workspace_id differs from the current workspace '
                f'({workspace_id!r}); the default lakehouse only exists in the notebook workspace.'
            )
        return getter()
    if workspace_id:
        return getter(name, workspace_id)
    return getter(name)


def _info_from_artifact(artifact: Any, *, fallback_workspace_id: str | None = None) -> LakehouseInfo:
    props = _properties(artifact)
    default_schema = props.get('defaultSchema')
    return LakehouseInfo(
        display_name=str(_attr(artifact, 'displayName', '') or ''),
        id=str(_attr(artifact, 'id', '') or ''),
        schema_enabled='defaultSchema' in props,
        workspace_id=str(_attr(artifact, 'workspaceId', None) or fallback_workspace_id or ''),
        abfs_path=str(props.get('abfsPath') or ''),
        default_schema=str(default_schema) if default_schema else None,
    )


def get_lakehouse(name: str | None = None, workspace_id: str | None = None) -> LakehouseInfo:
    """Return the :class:`LakehouseInfo` for ``name`` (default lakehouse when omitted).

    Parameters
    ----------
    name : str | None
        Lakehouse display name. ``None`` resolves the notebook's default lakehouse.
    workspace_id : str | None
        Workspace GUID. ``None`` means the current workspace.

    Raises
    ------
    ValueError
        If ``name`` is omitted while ``workspace_id`` is not the current workspace.
    """
    artifact = _lakehouse_artifact(name, workspace_id)
    return _info_from_artifact(artifact, fallback_workspace_id=workspace_id or current_workspace_id())


def is_schema_enabled(lakehouse_name: str | None = None, workspace_id: str | None = None) -> bool:
    """Return ``True`` when the lakehouse uses the schema-enabled (``Tables/<schema>/<table>``) layout."""
    return get_lakehouse(lakehouse_name, workspace_id).schema_enabled


def get_all_lakehouses(workspace_id: str | None = None) -> list[LakehouseInfo]:
    """List every lakehouse in a workspace with its schema-enabled status.

    Lakehouses whose properties cannot be read are still returned (with
    ``schema_enabled=False``) and the failure is logged.
    """
    api = notebookutils.lakehouse
    raw_items: Iterable[Any] = api.list(workspace_id) if workspace_id else api.list()
    results: list[LakehouseInfo] = []
    for item in raw_items:
        name = str(_attr(item, 'displayName', '') or '')
        try:
            info = get_lakehouse(name, workspace_id)
        except Exception as exc:
            logger.warning('Could not read properties of lakehouse %r: %s', name, exc)
            info = _info_from_artifact(item, fallback_workspace_id=workspace_id)
        results.append(info)
    return results


# ── Path resolution ───────────────────────────────────────────────────────


def split_identifier(name: str) -> list[str]:
    """Split a dotted Spark SQL identifier, honoring backtick quoting and escaping."""
    text = name.strip()
    parts: list[str] = []
    buffer: list[str] = []
    quoted = False
    index = 0
    while index < len(text):
        char = text[index]
        if not quoted and char.isspace():
            index += 1
            continue
        if char == '`':
            if quoted and index + 1 < len(text) and text[index + 1] == '`':
                buffer.append('`')
                index += 2
                continue
            quoted = not quoted
        elif char == '.' and not quoted:
            parts.append(''.join(buffer))
            buffer = []
        else:
            buffer.append(char)
        index += 1
    if quoted:
        raise ValueError(f'Unbalanced backtick in identifier {name!r}')
    parts.append(''.join(buffer))
    if any(not part for part in parts):
        raise ValueError(f'Empty part in identifier {name!r}')
    return parts


def quote_identifier(*parts: str) -> str:
    """Return parts as a backtick-quoted Spark SQL identifier."""
    if not parts or any(not isinstance(part, str) or not part for part in parts):
        raise ValueError('identifier parts must be non-empty strings')
    return '.'.join('`' + part.replace('`', '``') + '`' for part in parts)


def sql_string_literal(value: str) -> str:
    """Return *value* as a single-quoted Spark SQL string literal.

    Spark SQL escapes with backslashes (``spark.sql.parser.escapedStringLiterals`` is false by default);
    two adjacent single quotes are two concatenated literals, not an escape.
    """
    escaped = value.replace('\\', '\\\\').replace("'", "\\'")
    return f"'{escaped}'"


def _split_name(table: str, schema: str | None) -> tuple[str | None, str | None, str | None, str]:
    """Return the optional workspace/lakehouse/schema and the table part from a dotted name (one to four parts)."""
    parts = split_identifier(table)
    if len(parts) > 4:
        raise ValueError(f'Table name {table!r} has more than four identifier parts')
    workspace: str | None = None
    lakehouse: str | None = None
    dotted_schema: str | None = None
    if len(parts) == 1:
        table_part = parts[0]
    elif len(parts) == 2:
        dotted_schema, table_part = parts
    elif len(parts) == 3:
        lakehouse, dotted_schema, table_part = parts
    else:
        workspace, lakehouse, dotted_schema, table_part = parts
    if schema and dotted_schema and schema.casefold() != dotted_schema.casefold():
        raise ValueError(f'Explicit schema {schema!r} does not match schema {dotted_schema!r} in {table!r}')
    return workspace, lakehouse, schema or dotted_schema, table_part


def relative_table_path(table: str, schema: str | None = None) -> str:
    """Return ``Tables/[schema/]table`` relative to a lakehouse root (no lookup performed)."""
    workspace_part, lakehouse_part, schema_part, table_part = _split_name(table, schema)
    if workspace_part or lakehouse_part:
        raise ValueError(f'Relative table paths cannot include a lakehouse name: {table!r}')
    if schema_part:
        return f'{TABLES_FOLDER}/{schema_part}/{table_part}'
    return f'{TABLES_FOLDER}/{table_part}'


def resolve_table_path(
    table: str,
    *,
    schema: str | None = None,
    lakehouse: str | LakehouseInfo | None = None,
    workspace_id: str | None = None,
) -> str:
    """Get the ``abfss://`` storage path of a table, for reading or writing Delta files by path.

    Parameters
    ----------
    table : str
        Table name, optionally as ``schema.table``.
    schema : str | None
        Explicit schema (schema-enabled lakehouses only; defaults to the lakehouse default schema).
    lakehouse : str | LakehouseInfo | None
        Lakehouse name or an already-resolved :class:`LakehouseInfo`; ``None`` uses the default lakehouse.
    workspace_id : str | None
        Workspace GUID when the lakehouse lives in another workspace.

    Examples
    --------
    >>> resolve_table_path('dbo.sales')  # doctest: +SKIP
    'abfss://<workspace>@onelake.dfs.fabric.microsoft.com/<lakehouse>.Lakehouse/Tables/dbo/sales'
    """
    info = lakehouse if isinstance(lakehouse, LakehouseInfo) else get_lakehouse(lakehouse, workspace_id)
    return info.table_path(table, schema)


# ── Table listing ─────────────────────────────────────────────────────────


def _rows(spark: SparkSession, sql: str) -> list[Any]:
    return list(spark.sql(sql).collect())


def _error_condition(exc: BaseException) -> str:
    """Return the Spark error condition of ``exc`` (``''`` for errors without one), without importing PySpark."""
    get_condition = getattr(exc, 'getCondition', None)
    return str(get_condition() or '') if callable(get_condition) else ''


def _list_tables_spark(spark: SparkSession, info: LakehouseInfo) -> list[TableRef]:
    """List tables with fully-qualified ``SHOW`` statements (no ``USE``).

    A schema that ``SHOW SCHEMAS`` lists but ``SHOW TABLES`` cannot find (dropped in between, or listed by Fabric
    without being readable) is skipped with a warning instead of failing the whole listing.
    """
    lakehouse = info.display_name
    results: list[TableRef] = []
    if info.schema_enabled:
        schemas = [str(row[0]) for row in _rows(spark, f'SHOW SCHEMAS IN {quote_identifier(lakehouse)}')]
        for schema in schemas:
            if schema.lower() == _INFORMATION_SCHEMA:
                continue
            namespace = quote_identifier(lakehouse, schema)
            try:
                rows = _rows(spark, f'SHOW TABLES IN {namespace}')
            except Exception as exc:
                if not _error_condition(exc).startswith('SCHEMA_NOT_FOUND'):
                    raise
                logger.warning('Schema %s is listed but cannot be found; its tables are skipped', namespace)
                continue
            for row in rows:
                if not _attr(row, 'isTemporary', False):
                    results.append(TableRef(lakehouse=lakehouse, schema=schema, table=str(row['tableName'])))
        return results
    for row in _rows(spark, f'SHOW TABLES IN {quote_identifier(lakehouse)}'):
        if not _attr(row, 'isTemporary', False):
            results.append(TableRef(lakehouse=lakehouse, schema=None, table=str(row['tableName'])))
    return results


def _onelake_catalog_url(info: LakehouseInfo, workspace: str) -> str:
    """Return the OneLake Delta table API root for the lakehouse with every path segment percent-encoded."""
    workspace_segment = quote(workspace, safe='')
    item_segment = quote(info.id or f'{info.display_name}.Lakehouse', safe='')
    return f'{ONELAKE_TABLE_API_BASE_URL}/{workspace_segment}/{item_segment}/api/2.1/unity-catalog'


def _onelake_client() -> OneLakeTableClient:
    """Return the retrying client for the OneLake table API, authenticated with the ``storage`` audience."""
    return OneLakeTableClient(lambda: str(notebookutils.credentials.getToken('storage')))


def _list_tables_rest(info: LakehouseInfo, workspace: str) -> list[TableRef]:
    """List tables of a schema-enabled lakehouse through the OneLake Delta table API (429/5xx are retried)."""
    catalog = f'{info.display_name}.Lakehouse'
    client = _onelake_client()
    root = _onelake_catalog_url(info, workspace)

    def _list_pages(endpoint: str, params: dict[str, str], collection: str) -> list[dict[str, Any]]:
        return client.list_pages(f'{root}/{endpoint}', collection, params)

    schemas = _list_pages('schemas', {'catalog_name': catalog}, 'schemas')
    schema_names = [str(schema['name']) for schema in schemas]

    results: list[TableRef] = []
    for schema in schema_names:
        if schema.lower() == _INFORMATION_SCHEMA:
            continue
        tables = _list_pages('tables', {'catalog_name': catalog, 'schema_name': schema}, 'tables')
        for table in tables:
            results.append(TableRef(lakehouse=info.display_name, schema=schema, table=str(table['name'])))
    return results


def list_all_tables(
    lakehouse_name: str | None = None,
    workspace_name: str | None = None,
    workspace_id: str | None = None,
    *,
    spark: SparkSession | None = None,
) -> list[TableRef]:
    """Find every table in a lakehouse, across all schemas, whether it is flat or schema-enabled.

    Parameters
    ----------
    lakehouse_name : str | None
        Lakehouse display name (``None`` = the notebook's default lakehouse).
    workspace_name : str | None
        Workspace display name; used as the REST URL segment only when no workspace ID is known.
    workspace_id : str | None
        Workspace GUID (``None`` = current workspace).
    spark : SparkSession | None
        Session used for ``SHOW SCHEMAS`` / ``SHOW TABLES``. Falls back to the
        active session, then to the OneLake Delta table API.

    Returns
    -------
    list[TableRef]
        Every table found, across all schemas for schema-enabled lakehouses.

    Examples
    --------
    >>> [t.qualified_name for t in list_all_tables(spark=spark)]  # doctest: +SKIP
    ['`Bronze`.`dbo`.`sales`', '`Bronze`.`dbo`.`customers`']
    """
    info = get_lakehouse(lakehouse_name, workspace_id)
    if not is_current_workspace(info.workspace_id):
        if not info.schema_enabled:
            raise ValueError('listing a flat lakehouse in another workspace is not supported')
        workspace = info.workspace_id or workspace_id or workspace_name
        if not workspace:
            raise RuntimeError('workspace_id (or workspace_name) is required to list tables through the OneLake API.')
        return _list_tables_rest(info, workspace)

    session = spark
    if session is None:
        try:
            from pyspark.sql import SparkSession

            session = SparkSession.getActiveSession()
        except Exception:  # pragma: no cover - PySpark missing locally
            session = None

    if session is not None:
        try:
            return _list_tables_spark(session, info)
        except Exception as exc:
            if not info.schema_enabled:
                raise
            logger.warning(
                'Spark listing failed for lakehouse %r (%s); using OneLake table API.', info.display_name, exc
            )

    if not info.schema_enabled:
        raise RuntimeError(
            'A SparkSession is required to list tables of a flat lakehouse; pass spark=spark or call init(spark=spark) first.'
        )

    workspace = info.workspace_id or workspace_id or current_workspace_id() or workspace_name
    if not workspace:
        raise RuntimeError('workspace_id (or workspace_name) is required to list tables through the OneLake API.')
    return _list_tables_rest(info, workspace)

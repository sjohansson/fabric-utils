# utils

`fabric_utils.utils` holds the everyday notebook helpers: dates, strings, input validation, printing, DataFrame
hygiene, schema checks and Delta helpers. `inject()` binds the package as `utils` by default, and `print_helpers` is
the `utils.print` module. Importing the package is Spark-free: each name loads its module on first use, so
`utils.slugify` never imports PySpark.

The Key Vault helpers live in `utils.keyvault` and are injected by name with `include={'keyvault'}`.

## Dates (`utils.dates`)

Naive datetimes and naive ISO-8601 strings always mean UTC, never the host or session time zone.

| Function | Purpose | Returns `Result`? |
| --- | --- | --- |
| `now_utc()` | Current time as a UTC-aware `datetime` | no |
| `parse_iso_utc(s)` | ISO-8601 text to a UTC-aware `datetime`; `None` for empty, unparseable or non-string input | no |
| `iso_utc(d)` | `datetime` to ISO-8601 text with a trailing `Z` | no |
| `to_utc_ts_expr(col)` | Spark expression that parses a text column of mixed ISO-8601 forms to a timestamp; bad values become NULL | no |

## Strings (`utils.strings`)

| Function | Purpose | Returns `Result`? |
| --- | --- | --- |
| `slugify(s, *, lower=True, dash='-')` | Free text to a safe name for files, tables or URLs; accents and letters such as `ß` and `Æ` become ASCII | no |
| `coalesce_str(*vals, default='')` | First value that is not `None` and not blank, returned untrimmed | no |

## Input validation (`utils.validation`)

| Function | Purpose | Returns `Result`? |
| --- | --- | --- |
| `coerce_int(value, *, allow_none=False, default=None)` | Integer from a parameter or config value; rejects floats and booleans | no (raises) |
| `coerce_utc_timestamp(value, *, allow_none=False, default=None)` | UTC-aware `datetime` from a `datetime`, `date` (midnight UTC), ISO string or epoch seconds (`int`, `float`, numpy and pandas scalars) | no (raises) |

## Printing (`utils.print`, injected as `print_helpers`)

This is the only module in the library that calls `print()`.

| Function | Purpose |
| --- | --- |
| `print_formatted(message, color=None, bold=False)` | One line with optional colour and bold |
| `print_bold(output)` | One bold line |
| `print_bold_heading(output, color=None, bold=True)` | Heading between `=` rules; long text wraps instead of being cut |
| `print_exception_heading()` | Red heading that marks an exception boundary |
| `print_success(message)`, `print_warning(message)`, `print_error(message)` | `SUCCESS:`, `WARNING:` and `ERROR:` lines in green, yellow and red |
| `print_col(left_col, right_col, ...)` | Two aligned columns with per-side colour and bold |
| `print_dict(heading, values, ...)` | A mapping in aligned columns under a heading |
| `print_separator(separator_character='=', ...)` | A horizontal rule |
| `print_fancy_schema(df, ...)` | Column names (and optionally types) ready to paste into a `select` |
| `print_distinct_types(df)` | The distinct Spark types in a frame |
| `separator_text(...)`, `heading_lines(output, ...)` | The rule and wrapped heading text without printing |
| `get_color_code(color)` | The ANSI code for a colour name; unknown names raise `ValueError` |
| `local_time_str(...)` | Current time in `MetadataConfig.display_timezone` |
| `set_color_enabled(enabled)`, `color_enabled()` | Switch ANSI styling off (`False`), on (`True`) or back to automatic (`None`) |

None of these return `Result`. Colour and bold are on by default. Set the `NO_COLOR` environment variable
(<https://no-color.org>) or call `print_helpers.set_color_enabled(False)` to keep escape codes out of pipeline driver
logs. `utils.print.RULE_WIDTH` (80) is the rule width shared by the print helpers and the schema reports.

## DataFrames (`utils.frames`)

| Function | Purpose | Returns `Result`? |
| --- | --- | --- |
| `safe_count(df)` | Row count that does not project every column | no |
| `create_safe_column_name(column_name, *, trim=True)` | One name made safe for Delta, Spark SQL and the SQL analytics endpoint | no |
| `create_safe_column_names(df, *, trim=True)` | Every column renamed with `create_safe_column_name`; a case-insensitive collision raises `ValueError` | no |
| `get_duplicate_columns(df)` | Names that appear more than once, compared case-insensitively | no |
| `print_duplicate_columns(df)` | Prints the duplicate-name check | no |
| `proper_order_columns(df, primary_keys, primary_key_components, metadata_column_order, *, strict=True, config=None)` | Reorders columns: keys, key components, metadata, then the rest | no (raises) |
| `schema_check(df, df_name='', ...)` | Prints a health report for a person: column count, `validate_schema` issues, row presence | no |

`proper_order_columns` matches names case-insensitively, raises `ValueError` on duplicate column names and, with
`strict=True`, on names that are not in the frame. When `metadata_column_order` is `None` it uses
`MetadataConfig.psa_column_order()` and skips the PSA columns the frame does not have.

## Schema checks (`utils.schema_validate`, `utils.schema_compare`)

| Name | Purpose | Returns `Result`? |
| --- | --- | --- |
| `validate_schema(schema, table_name='', ...)` | Rule check of one schema; returns a `ValidationReport` of `ColumnIssue`s with a `Severity` | no |
| `ValidationReport`, `ColumnIssue`, `Severity` | The report, one issue, and `ERROR` / `WARNING` / `INFO` | |
| `compare_schemas(source_schema, target_schema, *, case_sensitive=False, check_nullability=False)` | Column-level differences between two schemas, as a list of `ColumnDiff` | no |
| `compare_table_sets(source_tables, target_tables, ...)` | Missing tables and schema drift between two environments; returns a `CompareResult` of `TableComparison`s | no |
| `ColumnDiff`, `ChangeType`, `CompareResult`, `TableComparison`, `DriftStatus` | Diff records and their vocabularies | |

`validate_schema` reports floats, void columns, decimal scale, types the SQL analytics endpoint cannot read, temporal
names on non-temporal types, case-insensitive duplicates, characters that are not valid in a Delta column name
(`unsafe_column_name`) and names longer than 128 characters (`column_name_length`); `check_names=False` turns the
last two off. `compare_schemas` ignores nullability unless you pass `check_nullability=True`. Both reports render
with `.render()`, `.to_markdown()` and `.print_report()`.

## Delta (`utils.delta`)

| Name | Purpose | Returns `Result`? |
| --- | --- | --- |
| `table_exists_and_has_rows(schema_name, table_name=None, *, lakehouse=None, check_rows=True, spark=None)` | Schema, table, row and folder presence as a `TableExistenceCheck`; also takes a `TableName` as the first argument (folder presence is checked for the default lakehouse only) | no |
| `TableExistenceCheck` | The probe result, with `qualified_name` and `table_path` | |
| `refresh_delta_table_stats(schema_qualified_table_name, *, spark=None)` | `ANALYZE TABLE ... COMPUTE DELTA STATISTICS`, falling back to `COMPUTE STATISTICS`; metadata lists `attempted` and `errors` | yes |
| `create_psa_current_mlv(...)` | Materialized lake view with the current row per business key from a PSA table | yes |
| `refresh_mlv(schema_qualified_mlv_name, *, full_refresh=False, spark=None)` | `REFRESH MATERIALIZED LAKE VIEW`, optionally `FULL` | yes |

`create_psa_current_mlv` keeps the latest version per key, breaks ties on the PSA audit id (`tiebreak=False` turns
that off) and drops keys whose latest change type is the delete marker; a NULL change type is kept. Column names and
the delete marker come from `MetadataConfig`. `recreate=True` issues `CREATE OR REPLACE`. Fabric stores view names in
lowercase, and Microsoft recommends scheduling refreshes from the lakehouse lineage view instead of notebooks.

## Key Vault (`utils.keyvault`)

| Function | Purpose | Returns `Result`? |
| --- | --- | --- |
| `get_secret(vault_name, secret_name, *, tenant_id=None, client_id=None, client_secret=None)` | Secret as the runtime identity, or as a service principal when all three credentials are passed | no (raises) |
| `try_get_secret(...)` | Same arguments as `get_secret` | yes |
| `get_secret_identity(vault_name, secret_name)` | Always the runtime identity | yes |
| `get_secret_sp(tenant_id, client_id, client_secret, vault_name, secret_name)` | Always a service principal | yes |
| `vault_url(vault_name)` | Vault name, host or URL to an `https://` URL; a bare name means the public cloud | no |
| `SecretStr` | Wrapper whose `repr` hides the value | |

Inside Fabric the identity path uses `notebookutils.credentials.getSecret`; outside Fabric it uses
`azure-keyvault-secrets` with `FabricFirstCredential` (see below). Install the `keyvault` extra for the SDK path.

`SecretStr` hides its value only in `repr`, which is what dataclass reprs, notebook cell output and `%r` logging
show. `str(secret)`, f-strings, `print` and JSON serialization return the real value. Fabric may mask secrets in
notebook output, but that is best effort and not a security boundary. Never print a secret, and do not put one in a
log message, an exit payload or a `Result.metadata` entry.

`FabricFirstCredential(fallback)` (in `utils._fabric_credential`) is an `azure-identity` style credential that asks
`notebookutils.credentials.getToken()` first and falls back to the credential you pass, for example
`DefaultAzureCredential`, outside Fabric. `DefaultAzureCredential` alone fails inside Fabric because Fabric exposes no
IMDS endpoint. `direct_interface` and the Key Vault helpers use it.

## Which one do I use?

- **`schema_check`, `validate_schema` or `compare_schemas`.** `schema_check(df)` prints a report for a person
  reading the notebook. `validate_schema(df.schema)` returns the same issues as data, so code can fail a run on
  `report.error_count`. `compare_schemas` and `compare_table_sets` compare two schemas or two environments instead of
  checking one schema against rules.
- **`get_secret` or `try_get_secret`.** Use `get_secret` when the notebook cannot continue without the secret; it
  raises. Use `try_get_secret` to handle a missing secret yourself through the `Result`.
- **`parse_iso_utc` or `coerce_utc_timestamp`.** `parse_iso_utc` is lenient and returns `None` when the text is not
  a timestamp. `coerce_utc_timestamp` is strict, accepts more input types and raises, which suits notebook
  parameters that must be valid.

## Local runs

Outside Fabric, `utils._notebookutils_stub` stands in for `notebookutils`: runtime context keys, tokens and secrets
come from `FABRIC_*` environment variables, and `fs.exists` checks `Files/...` and `Tables/...` paths under
`FABRIC_LOCAL_LAKEHOUSE_ROOT`. The module docstring lists every variable.

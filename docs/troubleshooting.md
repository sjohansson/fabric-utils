# Troubleshooting

Find your message or symptom in the table, then read the matching section for the cause, the fix and an example. The
message texts are copied from the library source, so you can search for them.

| # | Message or symptom | Cause | Fix |
| --- | --- | --- | --- |
| 1 | No active SparkSession found | `init()` found no session | Pass `spark=spark` |
| 2 | Unable to load Fabric variables library | Library missing or in another workspace | Fix the name or use env vars |
| 3 | Missing configuration value | A required DIRECT setting is unset | Add the variable or env var |
| 4 | `ModuleNotFoundError: pyodbc`, Data source name not found | Package or ODBC Driver 18 missing | Install both |
| 5 | A publish stays Running | Environment publish is slow or stuck | Wait, then raise the timeout |
| 6 | Spark setting ... was not applied | The session rejected `conf.set` | Set it in the Environment |
| 7 | `Result.success` true, DIRECT said Abort | The call ran; DIRECT decided no | Check `can_proceed` |
| 8 | Notebook Succeeded, contract `success: false` | A contract exit is not a failure | Decode the exit value |
| 9 | `ValueError` from `filter_watermark` | Missing column or bad bound | Fix the column or the bound |
| 10 | VACUUM refused | Retention below the table floor | Use the floor, or `force=True` |
| 11 | Maintenance skipped views | Views are not Delta tables | Expected; read the reasons |
| 12 | Spark required but unavailable | No JVM, or a Windows host | Run through WSL or CI |
| 13 | No hashable columns left | Only system columns in the frame | Add a data column |
| 14 | Unknown inject feature(s) | Typo in `include=` | Use a name from `FEATURES` |
| 15 | Retired Spark settings | An override uses a removed key | Remove the key |
| 16 | Duplicate keys in the source | Two source rows share a key | Deduplicate the source first |
| 17 | `... is missing columns [...]` from a merge | The target lacks a key or audit column | Add the column to the target |
| 18 | A Delta `Concurrent...Exception` after retries | Other writers kept committing first | Retry later or serialise the writers |
| 19 | Rows not newer than the current version | An SCD2 row is older than history | Fix the times or `late_rows='skip'` |
| 20 | `... was not created: the schema has N error(s)` | `ensure_table_for` found an unsafe or void column | Rename or cast the column |
| 21 | `Cannot resolve <column> in UPDATE clause` | The target has a column the merge source lacks | Add it to the source, or drop it from the table |
| 22 | `DELTA_UNKNOWN_CONFIGURATION ... delta.parquet.vorder.enabled` | V-Order is a Fabric property; open-source Delta rejects it | Run in Fabric, or use a policy without `vorder` locally |

## 1. No active SparkSession found

Message (a `RuntimeError` from `init()`):

```text
No active SparkSession found. Call fabric_utils.autorun.init(spark=spark) from the notebook or ensure a Spark
session is started before importing.
```

The maintenance helpers raise a similar `RuntimeError('No active SparkSession detected.')`.

Cause: `init()` looks for a session when you do not pass one, and there is none. This happens in a plain Python
script, before a session starts, or in a Fabric Python notebook (which has no Spark).

Fix: in a Spark notebook, pass the session. In a Python notebook, skip `init()` and use only the helpers that need no
Spark.

```python
from fabric_utils.autorun import init, inject

init(spark=spark)
inject(globals(), include={'patterns'})
```

If PySpark is not installed in the kernel, you see `PySpark is not available in this kernel; pass spark= explicitly or
use a Spark notebook.` instead. After `inject()` in a notebook without Spark, `INJECTED.skipped` lists the Spark names
that were left out.

## 2. Unable to load Fabric variables library

This is a warning, not an error. The text is:

```text
Unable to load Fabric variables library "variables" (<reason>). Variable libraries are read with the notebook
identity, are not supported for service principals, and must be in the same workspace. Falling back to environment
variables.
```

Cause: `Config` asked `notebookutils.variableLibrary.getLibrary(...)` for the library and the call failed. The usual
reasons are a wrong library name (the default is `variables`), a library in another workspace, a service principal
running the notebook, or code running outside Fabric.

Fix: name the right library, or supply the settings as environment variables (the fallback).

```python
from fabric_utils.direct_interface import Config

Config.reconfigure(direct_control_variable_library='my_library')
```

You can also set `DIRECT_CONTROL_VARIABLE_LIBRARY`. Variable and library names are case-sensitive; see the
[NotebookUtils variable library page](
https://learn.microsoft.com/fabric/data-engineering/notebookutils/notebookutils-variable-library).

## 3. Missing configuration value

Message (a `ConfigError`):

```text
Missing configuration value "direct_control_server". Looked in: overrides, Fabric Variable Library "variables"
(loaded), environment variable DIRECT_CONTROL_SERVER. Add a variable named direct_control_server to the library or
set DIRECT_CONTROL_SERVER.
```

Cause: a required setting (`direct_control_server` or `direct_control_database`) is in none of the three places.
After a failed library load the middle part reads `(not loaded: <reason>)`; fix that first (see section 2).

Fix: add a variable with that exact name to the Variable Library, or set the environment variable named in the
message.

```python
import os

os.environ['DIRECT_CONTROL_SERVER'] = 'myserver.database.windows.net'
os.environ['DIRECT_CONTROL_DATABASE'] = 'DIRECT'
```

## 4. pyodbc or Data source name not found

Two messages point at the same family of problems.

- `pyodbc must be installed to connect to Direct Control.` (a `ConfigError`, also seen as
  `ModuleNotFoundError: No module named 'pyodbc'`): the Python package is missing.
- `Data source name not found` (text from the ODBC driver manager, not from the library): the driver the library asks
  for is not installed. It requests exactly `ODBC Driver 18 for SQL Server`.

Fix: install `pyodbc` (a core dependency of the wheel) and Microsoft's ODBC Driver 18 for SQL Server on the machine
that runs the code. Check what the machine has:

```python
import pyodbc

print(pyodbc.drivers())
```

The expected output includes `'ODBC Driver 18 for SQL Server'`. A similar message, `sqlalchemy must be installed to
build Direct Control connections.`, means the SQLAlchemy package is missing.

## 5. A publish stays Running

Symptom: the Environment publish does not finish when you deploy the wheel with `scripts/deploy_environment.py`.

The script polls the publish. If it does not finish in time (30 minutes by default) it stops with

```text
publish did not finish within 30 minutes
```

and asks Fabric to cancel the publish. If another publish is already going when you start, it waits, and then fails
with `another publish is in progress`.

Fix: open the Environment in Fabric and check its publish state. If a publish is still running, wait for it. Then run
the deploy again with a longer limit:

```sh
python scripts/deploy_environment.py deploy ... --timeout-minutes 60
```

(`...` stands for your usual workspace, Environment and wheel arguments.)

## 6. Spark setting ... was not applied

Message (a warning from the `fabric_utils.spark_settings` logger):

```text
Spark setting spark.sql.example.key was not applied: <ExceptionType>: <reason>
```

Cause: `spark.conf.set` raised for that key. A common reason is a setting that Spark only reads when the session
starts. Nothing else is affected; the other settings are still applied.

Fix: find the failed keys from the return value of `init()`, then set them where the session is created, for example
in the Environment's Spark properties or in a `%%configure` cell at the top of the notebook (see the
[native execution engine page](
https://learn.microsoft.com/fabric/data-engineering/native-execution-engine-overview#enable-the-native-execution-engine)
for the `%%configure` form).

```python
applied = init(spark=spark)
print({key: ok for key, ok in applied.items() if not ok})
```

An empty `{}` means every setting was applied.

## 7. Result.success is true but DIRECT said Abort

Symptom: `batch_evaluation` or `module_evaluation` returns a `Result` with `success=True`, but the run must not start.

Cause: `success` only says the stored procedure ran. DIRECT also succeeds when it decides the instance must not run
(`Abort`, `Cancel`). The decision is in the metadata.

Fix: branch on `metadata['can_proceed']`, which is true only when the call succeeded and the status is `Proceed`.

```python
evaluated = orchestrator.batch_evaluation(batch_id)
if not evaluated.metadata['can_proceed']:
    raise RuntimeError(evaluated.metadata['InternalProcessingStatusCode'])
```

## 8. The notebook shows Succeeded but the contract says success false

Cause: this is by design. `NotebookResultContract.fail(...).exit_base64()` ends the notebook normally, so the activity
status is Succeeded and the failure is only inside the exit value.

Fix: pick the behaviour you want.

| You want | Do |
| --- | --- |
| The activity to fail and retry | Raise the saved exception at the top level of the notebook |
| A controlled failure the pipeline branches on | Exit with `fail(...).exit_base64()`, then decode `success` |

The pipeline must Base64-decode the exit value and read `success`. Call `exit_base64()` at the top level, never inside
`try/except`, because the exit works by raising an exception
([notebook exit](https://learn.microsoft.com/fabric/data-engineering/notebookutils/notebookutils-notebook-run)). See
the [nb_contract readme](../src/fabric_utils/nb_contract/readme.md).

## 9. ValueError from filter_watermark

Three messages, all `ValueError`:

```text
Watermark column '__watermark' not in DataFrame; available columns: [...]
start bound '2024-13-45' cannot be cast to timestamp
end bound 'tomorrow' cannot be cast to timestamp
```

Cause: the frame has no watermark column (the default name is `__watermark`), or a bound cannot be parsed as the
column's type. The function raises on purpose, because filtering everything out silently would hide the mistake.

Fix: pass `column='your_column'`, or `missing_ok=True` to return the frame unchanged when the column is absent. Give
bounds that the column type accepts, such as `'2024-01-01 00:00:00'` for a timestamp.

```python
new_rows = patterns.filter_watermark(df, '2024-01-01 00:00:00', None, column='updated_at')
```

The window is `[start, end)`: the start is included and the end is not.

## 10. VACUUM refused below the retention floor

Two messages:

```text
retention_hours=24 is below the table retention of 168 hours for <table>; pass force=True to override (time travel
to older versions will break).
retention_hours=24 is below the Delta minimum of 168.
```

The first comes from `vacuum_table`. The floor is the table's `delta.deletedFileRetentionDuration`, or 168 hours (7
days) when the property is unset. The second comes from `vacuum_all_tables`, which has no `force`.

Fix: leave `retention_hours` out to use the table's own retention. Use a lower value only if you accept that time
travel and concurrent readers older than that break, and only on one table with `force=True`:

```python
res = lakehouse.vacuum_table(spark, 'sales.orders', retention_hours=24, force=True)
```

See [Microsoft's VACUUM guidance](https://learn.microsoft.com/fabric/data-engineering/delta-lake-vacuum).

## 11. A maintenance run skipped views

Symptom: the summary from `optimize_all_tables` or `vacuum_all_tables` shows `Skipped: 3` and a list like

```text
  Skipped tables:
    sales.v_orders: view
    sales.mlv_orders: materialized view
    raw.events: provider parquet
```

Cause: the workspace-wide operations only run on Delta tables. Views, materialized lake views and tables with another
provider are skipped, and the reason is listed.

Fix: nothing is wrong. Read the reasons with `print(res.data.render())`. Run the operation first with the default
`dry_run=True` to see the statements.

## 12. Spark required but unavailable in tests

Message (pytest failure):

```text
Spark required (FABRIC_UTILS_REQUIRE_SPARK=1) but unavailable: <reason>
```

Cause: `FABRIC_UTILS_REQUIRE_SPARK=1` turns a skipped Spark test into a failure, and no local Spark could start. The
reason says why, for example `no JVM found (java not on PATH and JAVA_HOME unset)` or
`Windows needs HADOOP_HOME/winutils.exe for local Spark; run the Spark suite under WSL or CI`.

Fix: install Java 21, or on Windows run the Spark tests in WSL with `scripts/spark-test.sh` (see `AGENTS.md`). Without
the variable, Spark tests are skipped and the summary line says `Spark-marked tests NOT executed`.

## 13. No hashable columns left after excluding

Message (a `ValueError` from `with_row_hash`, `calculate_row_checksum` or `enrich`):

```text
No hashable columns left after excluding: [...]
```

Cause: every column of the frame is a system column (or in `exclude`), so there is nothing to hash.

Fix: add a data column, or pass `allow_empty=True` to `calculate_row_checksum` or `enrich` to write a NULL checksum.

## 14. Unknown inject feature(s)

Message (a `ValueError` from `inject()`):

```text
Unknown inject feature(s): ['pattern']. Valid features: <name: description list>. did you mean 'patterns'?
```

Fix: use a key from `autorun.FEATURES`: `common`, `metadata`, `print_helpers`, `utils`, `contract`,
`direct_interface`, `patterns`, `lakehouse`, `keyvault`.

## 15. Retired Spark settings cannot be applied

Message (a `ValueError` from `init()`):

```text
Retired Spark settings cannot be applied: ['spark.sql.parquet.vorder.enable']
```

Cause: `spark_overrides` contains a key that Runtime 2.0 no longer uses. The check runs before the session is touched.

Fix: remove the key. To control V-Order, use `init(vorder=True)`, which sets `spark.sql.parquet.vorder.default`
([V-Order](https://learn.microsoft.com/fabric/data-engineering/delta-optimization-and-v-order)).

## 16. Duplicate keys in the source

Message (a failed `Result` from `merge_into`, `scd1_upsert` or `scd2_merge`):

```text
Duplicate keys in the source: more than one source row matched the same row of `silver`.`customers` on ['customer_id']. ...
Duplicate keys in the source: 3 value(s) of ['customer_id'] occur more than once. scd2_merge needs one row per key; ...
```

Cause: a merge needs one source row per key. `merge_into` notices only when two source rows match the same target
row; two new rows with the same key are both inserted. `scd2_merge` checks every key before it writes, so nothing is
written.

Fix: reduce the source to one row per key before the merge, for example with `patterns.deduplicate(df, keys,
order_by)`. `append_dedup` does that itself.

## 17. A merge says the target is missing columns

Message (a failed `Result` from a merge pattern):

```text
`silver`.`dim_customer` is missing columns ['__is_current', '__effective_start_ts']; it has [...]
```

Cause: the target table lacks a key column or an audit column the pattern writes. `scd2_merge` needs
`__row_checksum`, `__is_current`, `__effective_start_ts` and `__effective_end_ts` (names from `MetadataConfig`);
`merge_into` with the default `when_matched='update_changed'` needs `__row_checksum`.

Fix: add the columns to the target (`ALTER TABLE ... ADD COLUMNS`), or create the target with them. For
`merge_into`, `when_matched='update_all'` works without a checksum column.

## 18. A write conflict ran out of retries

Message (a failed `Result` whose `exception` is the last Delta error), after log warnings such as:

```text
scd2_merge `silver`.`dim_customer` failed on attempt 1/4 with transient error ConcurrentAppendException: ...
```

Cause: other writers committed to the same table between each attempt and its commit. The merge patterns retry
`ConcurrentAppendException`, `ConcurrentDeleteReadException`, `ConcurrentDeleteDeleteException` and
`MetadataChangedException` (`retries=3` by default, with exponential backoff). They do not retry
`ConcurrentTransactionException` (two streams sharing a checkpoint) or `ProtocolChangedException`, which are setup
errors.

Fix: run the notebook again, raise `retries=`, or schedule the writers to the same table one after another. Writers
that touch different partitions or clustering ranges conflict less
([Delta concurrency control](https://docs.delta.io/latest/concurrency-control.html)).

## 19. Rows not newer than the current version

Message (a failed `Result` from `scd2_merge`):

```text
1 source row(s) are not newer than the current version of their key ('valid_from' <= '__effective_start_ts'); ...
```

Cause: a changed row's `effective_from` is at or before the start of the version it would close, so the closed
version would end before it starts. With `delete_mode='close'`, an `as_of` at or before a version's start is
reported the same way. Nothing is written.

Fix: check the source times. To load the other rows and leave the late ones out, pass `late_rows='skip'`; the
result reports them in `MergeMetrics.skipped`.

## 20. ensure_table_for refused the schema

Message (a failed `Result` from `lakehouse.ensure_table_for`):

```text
`silver`.`orders` was not created: the schema has 1 error(s): Order No: Column name contains characters that are not valid in a Delta table (' '); ...
```

Cause: `ensure_table_for` runs `utils.validate_schema` on the DataFrame's columns before it creates anything. An
error, such as a column name with a space or a `NullType` (void) column from `F.lit(None)` without a cast, stops it.
Warnings (a `double` column, a name longer than 128 characters) are only logged. `res.metadata['validation']` holds
the full report.

Fix: rename the columns with `utils.create_safe_column_names(df)` and cast untyped NULL columns
(`F.lit(None).cast('string')`), then call it again.

## 21. A merge cannot resolve a column of the target

Message (a failed `Result` from `merge_into` or `scd1_upsert`):

```text
[DELTA_MERGE_UNRESOLVED_EXPRESSION] Cannot resolve extra in UPDATE clause given columns s.id, s.name, ...
```

Cause: `UPDATE *` and `INSERT *` set every column of the target from the source, so a target column the source lacks
cannot be resolved. A table created by hand, or with more audit columns than the source carries, has such a column.

Fix: select or add the column in the source (for example with `patterns.enrich`), or create the table with
`lakehouse.ensure_table_for(source, ...)`, which adds only the columns the merges fill. `scd2_merge` sets its columns
one by one and is not affected.

## 22. V-Order property rejected outside Fabric

Message (a failed `Result` from `ensure_table` or `apply_policy` with `TablePolicy.gold()` or `vorder=True`):

```text
[DELTA_UNKNOWN_CONFIGURATION] Unknown configuration was specified: delta.parquet.vorder.enabled
```

Cause: `delta.parquet.vorder.enabled` is a Fabric table property. Open-source Delta, as in a local Spark session,
rejects table properties it does not know.

Fix: none needed in Fabric. In local tests, set `spark.databricks.delta.allowArbitraryProperties.enabled` to `true`
for the session, or use a policy without `vorder`.


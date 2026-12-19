# Delta table maintenance

This page explains why Delta tables need upkeep, what each maintenance command does, and how to run the commands
safely with `fabric_utils.lakehouse`.

Source: `src/fabric_utils/lakehouse/maintenance.py`. All functions need a Spark session (a Fabric notebook on
Runtime 2.0). Every function returns a `Result`; see [result.md](result.md).

## Why tables need upkeep

A **Delta table** is a folder of Parquet data files plus a transaction log. Every write adds files. Updates and
deletes either rewrite files or mark rows as deleted.

- **Small files.** Many tiny writes leave many tiny files. Spark must open each one, so reads and the SQL endpoint
  get slower. Microsoft calls out small files as a cost for Spark, the SQL analytics endpoint and Direct Lake
  (<https://learn.microsoft.com/fabric/fundamentals/table-maintenance-optimization>).
- **Deletion vectors.** A **deletion vector** (DV) is a small side file that says "ignore these rows in that data
  file". It makes `DELETE`, `UPDATE` and `MERGE` cheap because the big file is not rewritten. The rows are still on
  disk until the file is rewritten.
- **Old files.** Rewritten files stay in storage so that time travel and concurrent readers keep working. They are
  removed only by `VACUUM`.

## The commands, in the order you usually need them

| Step | What it does | fabric-utils call |
| --- | --- | --- |
| `OPTIMIZE` | Compacts small files into larger ones. Idempotent. | `optimize_table(spark, t)` |
| `OPTIMIZE ... FULL` | On a liquid-clustered table, reclusters every file, not only new ones. | `optimize_table(spark, t, full=True)` |
| `REORG ... APPLY (PURGE)` | Rewrites files that carry deletion vectors so deleted rows are physically gone. | `purge_deletion_vectors(spark, t)` |
| `VACUUM` | Deletes files that the log no longer references and that are older than the retention period. | `vacuum_table(spark, t)` |
| Liquid clustering | Groups similar values into the same files so queries can skip files. Replaces partitioning and Z-Order. | `set_liquid_clustering(spark, t, ['col'])` |
| Auto compaction | Compacts small files as part of each write. A table property set by the `TablePolicy` presets, or a Spark setting. | `ensure_table(..., policy=TablePolicy.bronze())`, `apply_policy` |
| Optimize write | Bin-packs data before writing, at the cost of a shuffle. Spark setting. | Spark conf |
| V-Order | A write-time Parquet layout that helps Power BI Direct Lake and the SQL endpoint. | `optimize_table(..., vorder=True)` |

Notes on each:

- **Liquid clustering and Z-Order.** Microsoft states they are incompatible, and recommends liquid clustering
  (<https://learn.microsoft.com/fabric/data-engineering/liquid-clustering>). `optimize_table` returns a failed
  `Result` if you pass both `zorder_by` and `full`. After `set_liquid_clustering`, run `optimize_table(full=True)`
  once to recluster existing data.
- **Purge.** Plain `OPTIMIZE` already rewrites files that are above the deleted-rows threshold. Run
  `purge_deletion_vectors` only when deleted rows must be physically removed, for example for compliance.
- **V-Order.** Off by default in new workspaces. It controls a write layout, helps Direct Lake reads and costs write
  time (<https://learn.microsoft.com/fabric/data-engineering/delta-optimization-and-v-order>). Leave `vorder=None`
  to let the session default decide.
- **Auto compaction and optimize write.** Microsoft advises auto compaction for frequent small writes
  (<https://learn.microsoft.com/fabric/data-engineering/tune-file-size>). `init()` turns it on for the session
  (`spark.databricks.delta.autoCompact.enabled`), but Microsoft describes the session setting as applying to tables
  that session creates. Set it on the table as well, so compaction does not depend on the writing session: every
  `TablePolicy` preset sets `delta.autoOptimize.autoCompact`, and `lakehouse.apply_policy(spark, t,
  TablePolicy(auto_compact=True))` adds it to an existing table. On Runtime 2.0 it is compatible with liquid
  clustering.

### What Runtime 2.0 already does for you

Runtime 2.0 turns these on by default
(<https://learn.microsoft.com/fabric/data-engineering/runtime-2-0-migration-guide>):

- **Adaptive target file size.** Spark picks a target file size per table between 128 MB and 1 GB and re-evaluates it
  at each `OPTIMIZE` (<https://learn.microsoft.com/fabric/data-engineering/tune-file-size>).
- **File-level compaction targets.** `OPTIMIZE` skips files that already met an earlier target, which avoids rewriting
  them again.
- **Fast optimize.** Microsoft says it reduces write amplification and makes `OPTIMIZE` more idempotent.
- **Deletion vectors.** A delete, update or merge marks rows as deleted in a small side file instead of rewriting
  the data file. `OPTIMIZE` removes the marked rows later
  (<https://learn.microsoft.com/fabric/data-engineering/delta-lake-deletion-vectors>).

Optimize write is left unset on Runtime 2.0. You do not need to set any of the settings above.

## Why `VACUUM` keeps 168 hours

Delta's default retention is 7 days, which is 168 hours. fabric-utils exposes the number as
`VACUUM_MINIMUM_RETENTION_HOURS`. Files younger than the retention period are kept so that:

- **Time travel** (`VERSION AS OF`, `TIMESTAMP AS OF`) can read old versions.
- **Concurrent readers and writers** that started before the rewrite can finish. A shorter period can break them
  (<https://learn.microsoft.com/fabric/data-engineering/lakehouse-table-maintenance>).

`vacuum_table` reads the table's own `delta.deletedFileRetentionDuration` and refuses to go below it:

```python
from fabric_utils.lakehouse import vacuum_table

res = vacuum_table(spark, 'dbo.sales', retention_hours=24)
print(res.success)        # False
print(res.error_message)  # retention_hours=24 is below the table retention of 168 hours ...
```

`force=True` overrides the refusal. It switches off Spark's retention check for that one call and restores it
afterwards; a lock serialises that set-and-restore between threads of one Python process. The override is
session-wide while the statement runs, so other notebooks sharing the session (for example `runMultiple` children)
could see the check switched off. Whether they share session settings has not been verified in a Fabric workspace. After it runs, old versions are gone for good and running readers can fail. Use `dry_run=True` first
to list what would be deleted. `vacuum_all_tables` has no `force`: it refuses any explicit value below 168.

## The safe workflow

1. **Look at one table.** `table_health` reads `DESCRIBE DETAIL` and `DESCRIBE HISTORY`.
2. **Fix that table.** Run single-table operations and look at the result.
3. **Preview the whole workspace.** Workspace-wide functions default to `dry_run=True`.
4. **Run for real.** Pass `dry_run=False` once the preview looks right.

```python
from fabric_utils.lakehouse import optimize_table, table_health, optimize_all_tables

health = table_health(spark, 'dbo.sales')
if health:
    h = health.data
    print(h.num_files, h.avg_file_bytes, h.is_clustered)
    for note in h.recommendations:
        print(note)

print(optimize_table(spark, 'dbo.sales').metadata['rows'])   # OPTIMIZE metrics

preview = optimize_all_tables()            # dry_run=True by default
print(preview.data.render())               # statements that would run, skipped tables
```

`render()` prints something like this (illustrative, your table names will differ):

```text
[DRY RUN] OPTIMIZE complete.
  Processed: 12  Skipped: 2  Errors: 0
  Statements:
    OPTIMIZE ...
  Skipped tables:
    sales.dbo.v_sales: view
```

`recommendations` in `TableHealth` appear when a table has more than 20 files averaging under 32 MiB, when the history
records deletion vectors, or when the table is partitioned. The deletion-vector number is an estimate summed from
`DESCRIBE HISTORY` metrics, because `DESCRIBE DETAIL` does not expose it.

Table names can be `schema.table`, `lakehouse.schema.table`, `workspace.lakehouse.schema.table`, a `TableName`, or a
storage path such as `Tables/x` or an `abfss://` URL. Names are quoted for you (backticks escape dots inside a part);
a path becomes `` delta.`<path>` ``. `TableName.parse('lh.dbo.sales')` gives `.sql`, `.relative_path` and
`.with_defaults(lakehouse=..., schema=...)`. Four-part names that point at a second workspace have not been run against one; workspace-wide runs still refuse other workspaces.

### What workspace-wide runs do and skip

- They cover the **current workspace only**. A different `workspace_id` or `workspace_name` raises, and the
  `Result` is failed.
- They skip views, materialized lake views and tables whose provider is not `delta`. The reasons are listed in
  `res.data.skipped_reasons`.
- A failure on one table is recorded in `res.data.errors` and the run continues. `res.success` stays `True`, so
  check `res.data.has_errors`.
- Use `exclude_lakehouses=[...]` to leave lakehouses out.

## Sample nightly maintenance notebook

Attach the notebook to the Environment that has fabric-utils. Cell 1:

```python
from fabric_utils.autorun import init, inject

init(spark=spark)
inject(globals(), include={'lakehouse'})
```

Cell 2 (run `DRY_RUN = True` first and read the output):

```python
from fabric_utils.lakehouse import optimize_all_tables, vacuum_all_tables
from fabric_utils.nb_contract import NotebookResultContract

DRY_RUN = False
problems = []

for step in (optimize_all_tables, vacuum_all_tables):
    res = step(dry_run=DRY_RUN, strict=True)   # strict: a run with table errors is a failed Result
    if res.data is not None:
        print(res.data.render())               # failed strict runs still carry the MaintenanceResult
    if not res:
        problems.append(f'{step.__name__}: {res.error_message}')

contract = NotebookResultContract.fail('; '.join(problems)) if problems else NotebookResultContract.ok()
contract.exit_base64()
```

`vacuum_all_tables` uses each table's own retention when `retention_hours` is omitted.

`strict=True` (also on `optimize_all_tables` and `drop_tables_by_pattern`) turns a run with any table error into a
failed `Result`. The `MaintenanceResult` stays in `res.data`, so `res.data.errors` and `res.data.render()` still
work. Without `strict`, such a run is a successful `Result` and you must check `res.data.has_errors` yourself.

## Dropping tables: `drop_tables_by_pattern`

This function drops every table whose name ends with one of `suffix_patterns` (default `['_bkp']`). It is the one
destructive workspace-wide call, so it has extra guards:

- `dry_run=True` by default. With `dry_run=False` you must also pass `confirm=True`.
- `max_tables=50` by default. If more tables match, nothing is dropped and the `Result` is failed.
- Views, materialized views and non-Delta tables are skipped.

Always preview and read the list first:

```python
from fabric_utils.lakehouse import drop_tables_by_pattern

preview = drop_tables_by_pattern(suffix_patterns=['_bkp'], include_lakehouses=['bronze'])
print(preview.data.render())   # dry-run statements are only logged, so print them
```

**Shortcuts.** A OneLake shortcut can appear as a table. fabric-utils does not detect shortcuts, and Microsoft Learn
does not say what `DROP TABLE` or `VACUUM` does to the source data behind a shortcut. Keep lakehouses that
contain shortcuts out of destructive runs (`include_lakehouses` on drops, `exclude_lakehouses` elsewhere) and read the
dry-run list before you run.

## Delta 4.2 table features can break other engines

Runtime 2.0 writes Delta reader version 3 and writer version 7 with deletion vectors. Delta 4.x features outside
Lakehouse and Spark notebooks and jobs (collations, variant type, coordinated commits and more) are not supported in
Fabric, and Python notebooks (delta-rs) cannot read or write some features such as deletion vectors, liquid
clustering writes and type widening. The SQL analytics endpoint and Direct Lake support liquid clustering and
deletion vectors but not `TIMESTAMP_NTZ`
(<https://learn.microsoft.com/fabric/fundamentals/delta-lake-interoperability>).

In practice: do not enable table features beyond the defaults on a table that the SQL endpoint or Direct Lake reads,
run `lakehouse.assert_fabric_compatible(spark, t)` before they read it (it fails for `TIMESTAMP_NTZ`, `VARIANT`,
collations, coordinated commits and column mapping by id), and check `TableHealth.table_features`,
`min_reader_version` and `min_writer_version` when another engine cannot read
a table.

## Not covered here

- Maintenance for tables written by Dataflow Gen2 or pipelines uses the same commands; Microsoft advises scheduling
  it separately.
- Fabric's own Lakehouse Maintenance pipeline activity is a separate feature
  (<https://learn.microsoft.com/fabric/data-engineering/lakehouse-table-maintenance>).

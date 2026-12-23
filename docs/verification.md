# Verification status

This page says how each part of fabric-utils 0.1.0 has been tested, what has been run in a Fabric workspace and
what has not been checked there yet. Read it before you rely on a helper in production.

## What is tested, and where

| Level | What it covers | Runs |
| --- | --- | --- |
| Unit tests without Spark | Configuration, naming, SQL text, REST clients, retry, the result contract, the DIRECT client against a fake database client | On every pull request, on Python 3.12 and 3.13 |
| Spark tests | DataFrame transforms, hashing, table provisioning, appends and merges, change detection, watermarks, the change data feed and maintenance, on open-source PySpark 4.1.1 and Delta Lake 4.2.0 with Java 21 | On every pull request. CI fails when no Spark test ran |
| The medallion walkthrough | The code cells of `walkthrough-medallion.ipynb`, run three times on local Spark | On every pull request |
| The Python walkthrough | The code cells of `walkthrough-python.ipynb`, in a process without a Spark session: with PySpark and Delta blocked, and with only Delta blocked. The cells that need Fabric run against a fake `notebookutils`; the `%pip` cell does not run | On every pull request, on Python 3.12 and 3.13 |
| DIRECT database | `DirectWatermarkStore` against a local SQL Server database with the DIRECT dacpac published | By hand, on 2026-12-19 |
| DIRECT registration | `register_batch` and `register_module` (create, update, failure) and the registration, linking and start cells of `walkthrough-direct-interface.ipynb`, against a local SQL Server database with DIRECT 2.2.3 and 2.2.5 | By hand, on 2026-12-23 |
| DIRECT procedures | Every `DirectOrchestrator` method against a local SQL Server database with DIRECT 2.2.5: a parent and child batch, a failed run and its rollback statement, the one-call open and close, and module auto-registration on and off | By hand, on 2026-12-23 |
| Fabric workspace | The unit suite and the `fabric`-marked smoke tests, run by `reference-notebooks/test-runner.ipynb` on the notebook's session. See the next two sections | By hand, on 2026-12-19 |

Open-source Spark and Delta are not the Fabric runtime. Fabric adds `notebookutils`, OneLake, schema-enabled
lakehouses, materialized lake views, V-Order and its own build of Delta Lake. Local tests replace `notebookutils`
with a stub and cannot run materialized lake view statements at all.

## Verified in Fabric

`reference-notebooks/test-runner.ipynb` ran on 2026-12-19 on Runtime 2.0 (Spark 4.1.1.5.5) with a schema-enabled
default lakehouse attached, and every test passed. The run covers two things:

- **The smoke tests** in `tests/unit/test_fabric_smoke.py`, which call the real `notebookutils` and a real
  lakehouse. The first two rows of the table below say what they cover.
- **The unit suite**, including the Spark-marked tests, on the notebook's session. Those tests therefore passed on
  Fabric's build of Spark and Delta Lake as well as on the open-source one.

## Not yet verified in Fabric

The test runner does not make the checks in the rows marked Open below. Each names a case that needs a setup the
runner does not have (a second workspace, child notebooks, a Fabric-only table property) or a result that someone
has to read by hand.

Treat each row as unverified until its State column says otherwise. Where a row names a risk, test that case in
your own workspace first.

| Area | What has not been checked in Fabric | How to check | State |
| --- | --- | --- | --- |
| Smoke tests | The runtime context keys, `get_lakehouse()`, `list_all_tables` through Spark and through the OneLake table API (including paging), storage and SQL tokens, the settings that `init()` applies and the Runtime 2.0 Delta defaults, `OPTIMIZE ... FULL`, `VACUUM ... DRY RUN`, `REORG ... APPLY (PURGE)`, `refresh_delta_table_stats` | Run `reference-notebooks/test-runner.ipynb` | Verified on 2026-12-19 (Runtime 2.0, Spark 4.1.1.5.5, schema-enabled default lakehouse) |
| Materialized lake views | The statement `create_psa_current_mlv` emits, in both forms (`CREATE ... IF NOT EXISTS` and `CREATE OR REPLACE`), each with the NULL-safe delete filter and the two-column tie-break; `refresh_mlv`; how a view shows in `DESCRIBE TABLE EXTENDED` | The smoke tests; a small PSA table with a NULL change type and a tie on the effective start | Verified on 2026-12-19 (Runtime 2.0, Spark 4.1.1.5.5) by the smoke tests: both forms of the statement, the delete filter, the tie-break and `refresh_mlv` (incremental and full). Still open: how a view shows in `DESCRIBE TABLE EXTENDED` |
| Merges | The columns of the DataFrame that a merge returns in Fabric's Delta build. The metrics of `merge_into`, `scd1_upsert`, `scd2_merge`, `append_dedup` and `apply_changes` are read from it (open-source Delta: `num_affected_rows`, `num_updated_rows`, `num_deleted_rows`, `num_inserted_rows`) | Run one merge and compare `MergeMetrics` with the data | Open |
| Append and overwrite | That `txnAppId` and `txnVersion` make a repeated `append` write nothing; that the `userMetadata` write option reaches `DESCRIBE HISTORY`; that `overwrite` keeps liquid clustering and the table properties; that `numCopiedRows` is reported | Run both on a clustered scratch table, then read `DESCRIBE DETAIL` and the history | Open. All four hold on local Spark |
| Table provisioning | That Fabric accepts and records the preset properties (`delta.parquet.vorder.enabled`, `delta.autoOptimize.autoCompact`, `delta.enableChangeDataFeed`). Open-source Delta rejects the V-Order property, so the local tests allow arbitrary properties | `ensure_table` with each preset, then `describe_table_features` | Open |
| Table provisioning | `ensure_table` and `ensure_table_for` in a schema-enabled lakehouse with two-, three- and four-part names, including `spark.catalog.tableExists` on those names, which decides `metadata['created']` | Create, then create again | Open |
| Compatibility guard | That `DESCRIBE DETAIL` reports table features under the names `assert_fabric_compatible` matches (`timestampNtz`, `variantType`, `columnMapping`) | A scratch table with a `TIMESTAMP_NTZ` column | Open |
| Auto compaction | That a table written from a session without the auto compaction setting still compacts when `delta.autoOptimize.autoCompact` is set on the table | Write small files from a plain session and read `DESCRIBE HISTORY` | Open |
| Change data feed | `feed_start_version` against the history that Fabric's Delta build writes (`SET TBLPROPERTIES`, `UNSET TBLPROPERTIES`, a create with the feed property), and the error when reading before the feed start | Turn the feed on, off and on again on a scratch table, then call `feed_start_version` and `read_changes` | Open |
| Watermark store | `WatermarkStore` in a schema-enabled lakehouse with the default `meta.watermarks` and with a `lakehouse.schema` control schema | `ensure_table`, `commit`, `window` and `compact` on both | Open |
| Table names | Four-part names (`workspace.lakehouse.schema.table`) against a second workspace, for reads, `MERGE`, `OPTIMIZE` and `VACUUM`, on flat and schema-enabled lakehouses | Two workspaces, one statement of each kind | Open |
| Table names | A dot inside a quoted part (`` `a.b` ``), for merges and the watermark table. The local catalog rejects such names, so only the SQL text is tested | `merge_into` and `WatermarkStore` on such a name | Open |
| Shared sessions | Whether notebooks started by `notebookutils.notebook.runMultiple` see each other's `spark.conf.set`. If they do, a `vacuum_table(force=True)` in one child switches the retention check off for its siblings while it runs | Set a key in one child and read it in a sibling | Open |
| Shared state | Whether Python module state (`COUNTS`, the active `MetadataConfig`, the DIRECT `Config`) is shared between `%run`, `notebook.run`, `runMultiple` children and high-concurrency sessions | Change `COUNTS` in a child, read it in the parent and a sibling | Open |
| Hashing | Whether `to_json` and `get_json_object`, which the row hash uses for timestamps, run in the native execution engine or fall back to the JVM. This affects speed, not results | Compare plans and timings with `spark.native.enabled` on and off | Open |
| DIRECT | The ODBC driver name in the Runtime 2.0 image. The client asks for `ODBC Driver 18 for SQL Server` | `pyodbc.drivers()` in a notebook | Open |
| Python notebooks | `%pip install` of the wheel on the Python 3.12 kernel, including the `{WHEEL}` variable in the magic line and the dependencies `pip` fetches, and an import of the supported surface. Whether a pipeline or job run of the notebook allows the `%pip` cell (a Spark notebook needs the parameter `_inlineInstallationEnabled`) | Run `reference-notebooks/walkthrough-python.ipynb` top to bottom in a Python notebook, then once as a job | Verified 2026-12-23, including the call to the DIRECT database. |
| Python notebooks | `notebookutils` on the Python kernel as the library uses it: the `runtime.context` keys, `lakehouse.getWithProperties` and `lakehouse.list`, a `storage` token and the OneLake table API behind `list_all_tables` when there is no Spark session, and `notebook.exit` behind `exit_base64()` | The same run, with a schema-enabled default lakehouse that holds at least one table | Verified 2026-12-23 through the `reference-notebooks/walkthrough-python.ipynb` |
| Python notebooks | DIRECT from the Python kernel: the ODBC driver in its image (the client asks for `ODBC Driver 18 for SQL Server`), the Variable Library through `notebookutils.variableLibrary`, and the SQL token | The same run with `RUN_DIRECT = True`, after `manual_deploy_direct.ps1` | Verified 2026-12-23 through the `reference-notebooks/walkthrough-python.ipynb` |
| Walkthroughs | That `walkthrough-patterns.ipynb` and `walkthrough-medallion.ipynb` run as written, including the gold preset and `assert_fabric_compatible` | Run them; the medallion notebook with `BATCH_ID = 1`, again, then `BATCH_ID = 2` | Open. The medallion code cells run on local Spark |
| Delivery | Which publish mode (Full or Quick) a wheel gets when it is uploaded through the staging API and then published through REST (`deploy_environment.py`, used by `deploy.yml`) | Run the deploy workflow against a dev workspace and read the Environment's custom libraries | Open. A `fab import` of a definition gives Full mode (next rows), but this path is a different API call |
| Delivery | `scripts/deploy_workspace.py` end to end with Fabric CLI 1.9.0: creating the workspace and the schema-enabled lakehouse, the upload to `Files/python/`, `fab import` of an Environment definition that holds only the wheel (new and existing Environment), and `--run-tests` | Run it twice against a new workspace name, the second time with `--run-tests` | Open. Tested against a fake CLI only; command syntax and output shapes were read from the `ms-fabric-cli` 1.9.0 source |
| Delivery | `scripts/manual_deploy.ps1` end to end with Fabric CLI 1.9.0: interactive `fab auth login -t`, `fab mkdir` of a new Environment followed by the staged Runtime 2.0 patch and `fab import` of the wheel, the upload to `Files/python/` of the `storage` lakehouse, and the notebook import | Run it twice against a new workspace name; the second run must change nothing but the wheel | Verified on 2026-12-22 |
| Delivery | The Spark compute that `manual_deploy.ps1` stages with `PATCH .../staging/sparkcompute?beta=False`: Runtime 2.0, `spark.native.enabled=true` as an Environment Spark property, and dynamic allocation from 1 to 3 executors. Whether these survive the following `fab import` (the script stages them again and republishes when not), and whether the property turns the engine on like the **Acceleration** checkbox does | Run the script, then in a notebook on the Environment read `spark.conf.get('spark.native.enabled')` and look for `Transformer` or `NativeFileScan` nodes in `df.explain()`; read the Environment's Spark compute page | Verified 2026-12-23, The native execution engine is only by attribute, the UI checkbox is not controllable through the cli. |
| Delivery | Which publish mode a `fab import` of an Environment definition (`Libraries/CustomLibraries/<wheel>`) applies | Run `manual_deploy.ps1` and read the Environment's custom libraries | Verified on 2026-12-22: Full mode. Neither the API nor `fab` 1.9 can choose Quick mode; see "Quick mode by hand" in [delivery.md](delivery.md). |
| Delivery | That a new Environment created this way runs Runtime 2.0, and that replacing the definition of an existing one keeps its Spark compute settings. The script fails when the published runtime is not 2.0 | The same run; read the Environment's Spark compute page | Verified 2026-12-23 |
| Delivery | Whether Fabric accepts a custom library whose file name has a `+local` version part | Deploy a wheel built by `uv build` | Open. `build.ps1` avoids the case |
| Delivery | `scripts/manual_deploy_direct.ps1` against a workspace: `fab mkdir` of a SQL database with a collation, the connection details from the SQL database API, both SqlPackage sign-in modes, and whether SQL database in Fabric accepts the DIRECT dacpac, which targets SQL Server 2022 | Run it twice, then `run_direct_query('SELECT 1')` from a notebook | Verified 2026-12-23 |
| Delivery | The Variable Library `variables`: `fab mkdir` in `manual_deploy.ps1`, `fab export` of an empty library and `fab import` of the merged definition in `manual_deploy_direct.ps1`, and `walkthrough-direct-interface.ipynb` reading it through `notebookutils.variableLibrary` with no other configuration | Run both scripts against a new workspace, then run the notebook top to bottom; run `manual_deploy_direct.ps1` again after changing a timeout and adding a variable, which must both survive | Verified 2026-12-23 |
| Delivery | That `fab import` of `walkthrough-python.ipynb` gives a Python notebook: the file names the kernel with `kernel_info` (`name` `jupyter`, `jupyter_kernel_name` `python3.12`), `kernelspec.name` `jupyter` and `microsoft.language_group` `jupyter_python`. Microsoft Learn has no example of this metadata, so the values are unconfirmed. Also that the notebook gets the default lakehouse and no Environment, and that the wheel copied to `Files/python/` is readable at `/lakehouse/default/Files/python/` | Run `manual_deploy.ps1` or `deploy_workspace.py`, open the notebook and read its language selector, then run it. If it opens as PySpark, switch it to Python in the portal, export it and copy the exported metadata into the file | Open. `deploy_workspace.py` is tested against a fake CLI. The attach logic of `manual_deploy.ps1` was run on every reference notebook in a copy outside the script, not through `fab` |
| Delivery | The workspace identity that `manual_deploy.ps1` creates with `fab mkdir <workspace>.Workspace/.managedidentities/<workspace>.ManagedIdentity`, and `workspaceIdentity` in the Get Workspace response, which the script reads to see whether one exists | Run the script twice against a new workspace; the first run creates the identity, the second reports that it exists. Run it once with an account that is not a workspace admin: it must warn and finish | Verified 2026-12-23 |

## Checked outside a workspace

- **Core dependencies.** The Runtime 2.0 image ships all six core dependencies and `azure-keyvault-secrets` at or
  above the library's floors. Checked on 2026-11-14 against the published image inventory; the table is in
  [specs/architecture.md](../specs/architecture.md#dependency-policy).
- **Reader compatibility.** The features that `assert_fabric_compatible` rejects come from the Delta Lake
  interoperability matrix on Microsoft Learn, read on 2026-11-16. The date and the URL are constants in
  `fabric_utils.lakehouse.tables`.

## How to verify

1. Deploy the wheel to an Environment on Runtime 2.0 and upload `fabric_utils_tests.zip`;
   [delivery.md](delivery.md) describes both.
2. Run `reference-notebooks/test-runner.ipynb` with a default lakehouse attached. It runs the unit suite and the
   `fabric`-marked smoke tests on the notebook's session and writes the results to `Files/test-results/`.
3. Work through the rows above that are still Open; the test runner does not cover them.
4. Record the result in the State column: the date, the runtime version and what you ran. Describe a failure that
   cannot be fixed as a known limitation in the document of the helper concerned.

If you verify a row in your own workspace, a pull request that updates this table is welcome.

# Roadmap

Release 0.1.0 covers the path from a prepared DataFrame to a maintained Delta table: naming, hashing, transforms,
table provisioning, appends and merges, change detection, watermarks, the change data feed, Delta maintenance, the
notebook result contract and the DIRECT client. This document lists what is planned after it.

Nothing here is a promise or a date. The items are in dependency order, so an earlier group does not need a later
one. An item is described closely enough to be built from this page; open an issue before you start one, because the
design may have moved.

- [Rules for every item](#rules-for-every-item)
- [Known gaps in 0.1.0](#known-gaps-in-010)
- [1. Quality and ingestion](#1-quality-and-ingestion)
- [2. Orchestration, configuration and observability](#2-orchestration-configuration-and-observability)
- [3. Platform operations](#3-platform-operations)
- [4. DIRECT runs and streaming](#4-direct-runs-and-streaming)
- [5. Delivery, testing kit and 1.0.0](#5-delivery-testing-kit-and-100)
- [Not scheduled](#not-scheduled)
- [Not planned](#not-planned)

Tags: **[FABRIC]** means the item depends on behaviour that only a Fabric workspace shows; build it behind unit
tests, then add a row to [docs/verification.md](../docs/verification.md) and check it there. **[DIRECT-DB]** means it
needs a database with the DIRECT dacpac published. Effort: S is up to a day, M is two to four days, L is a week or
more.

## Rules for every item

`AGENTS.md` applies in full. In addition:

- New modules go inside an existing subpackage. Public names go into the package `__all__` and `_LAZY_ATTRS`
  (sorted), so the existing `autorun` features expose them. The `contract` feature is the exception: it injects an
  explicit `names` tuple, so extend that tuple and test that `inject()` exposes the new name.
- Every operation that can fail returns `Result`. A write reports its row counts through a `counts=` parameter whose
  default is the shared `COUNTS`.
- Column names, vocabularies and hashing come from `MetadataConfig` (`active_config()` by default) and
  `patterns.hashing`.
- Table arguments accept `str | TableName`. Identifiers go through `quote_identifier` and literals through
  `sql_string_literal`.
- Reach `notebookutils` only through `load_notebookutils()` or `real_notebookutils()` in
  `utils/_notebookutils_stub.py`, and resolve an optional `spark` argument only with `require_spark_session()` in
  `utils/_spark.py`. Retry only through `utils/_retry.py`, and call Fabric REST only through `utils/_fabric_rest.py`.
- Rules are Spark expressions. No Python UDFs for data quality or hashing.
- Definition of done: numpy docstrings with an `Examples` section, unit tests (Spark-marked where DataFrame
  semantics matter), a walkthrough cell that `tests/unit/test_reference_notebooks.py` checks, README and docs rows, a
  `CHANGELOG.md` entry, and regenerated tables when `FEATURES`, `SETTINGS` or `MetadataConfig` changed.

## Known gaps in 0.1.0

These are limits of code that is released. Each is closed by the item named.

| Gap | Where | Closed by |
| --- | --- | --- |
| The in-Fabric test runner passed on 2026-12-19 (unit suite and `fabric`-marked smoke tests), but most rows of the verification table need a check the runner does not make and are still open | [docs/verification.md](../docs/verification.md) | The verification pass in [group 5](#5-delivery-testing-kit-and-100) |
| Workspace-wide maintenance discards the metric rows that `OPTIMIZE` and `VACUUM` return, runs one table at a time, has no time budget and keeps nothing after the notebook ends | `lakehouse/maintenance.py`, `_run_workspace_operation` | Maintenance plans |
| `optimize_all_tables` has no `full=` or `zorder_by=` | `lakehouse/maintenance.py` | Maintenance plans |
| Destructive workspace-wide operations do not detect shortcuts. `docs/maintenance.md` warns about it under "Dropping tables" | `lakehouse/maintenance.py` | Table inventory |
| Workspace-wide maintenance refuses other workspaces, although `TableName` renders four-part names | `lakehouse/maintenance.py` | Table inventory |
| A forced vacuum switches the Delta retention check off for the whole session while the statement runs. A lock covers threads of one Python process only | `vacuum_table(force=True)` | Verification (whether sibling notebooks share session settings) |
| The contract can be written but not read back, carries no run identity, and cannot be reported from a Spark job definition, where `notebook.exit` does not exist | `nb_contract` | Contract helpers; run log |
| `init(vorder=True)` sets V-Order only. The `readHeavyForPBI` resource profile also turns on optimize write | `spark_settings.py`, `autorun.init` | Session settings report and profiles |
| Timestamp hashing goes through `to_json` and `get_json_object`. Whether these run in the native execution engine is not documented | `patterns/hashing.py`, `_utc_timestamp_text` | Verification; change the expression only if a measurement justifies it, and keep `test_utc_timestamp_text_matches_date_format_at_boundaries` green |
| DIRECT configuration is one process-wide `Config` with a fixed ODBC driver name (`ODBC Driver 18 for SQL Server`) | `direct_interface/config.py`, `connection.py` | Variable Library helper; DIRECT run context managers and diagnostics |

## 1. Quality and ingestion

Outcome: bad rows are caught and kept, and files are ingested incrementally.

1. **Row-level data quality (M).** New `patterns/quality.py`.
   - Rule constructors `not_null(*cols)`, `unique(*cols)`, `accepted_values(col, values)`, `in_range(col, low=None,
     high=None)`, `matches(col, regex)`, `references(col, other, other_col)`, `freshness(col, max_age)` and
     `row_count_between(low, high)`, each with a `severity` (reuse `utils.schema_validate.Severity`).
   - `check(df, rules) -> Result[QualityReport]` in one aggregation.
   - `split_valid(df, rules, *, counts=COUNTS)` returns the valid frame, the rejected frame with a rejection-reason
     column (name from `MetadataConfig`) and the report, and adds the rejected count to `COUNTS.rejected`.
   - `QualityReport` has `render()`, `to_markdown()` and `to_list()` like `ValidationReport`.
   - `to_mlv_constraints(rules)` renders row rules as `CONSTRAINT name CHECK (expr) ON MISMATCH DROP` or `FAIL` for
     materialized lake views.
   - Spark tests per rule: it passes, it fails, the reasons, the constraint text.
2. **Typed parsing with quarantine (S).** `parse_columns(df, spec)` in `patterns/transforms.py`, using `try_cast` and
   `try_to_timestamp`. It returns the parsed frame and a frame of the rows that failed, with the failing column
   names. Its output feeds `split_valid`.
3. **Incremental file ingestion (L) [FABRIC].** New `patterns/ingest.py`.
   - `list_new_files`, `read_new_files` and `commit_files` over a ledger table in the control schema (path, size,
     modification time, run id). The ledger is committed only after the target write succeeded.
   - `stream_files(...)` returns an available-now file stream with an explicit schema and a checkpoint under
     `Files/_checkpoints/<target>`. The underscore matters: Spark's file listing skips names that start with one, so
     reading the parent folder does not pick up checkpoint files.
   - Extend the `notebookutils` stub with `fs.ls` under `FABRIC_LOCAL_LAKEHOUSE_ROOT`.
   - Add a section to `docs/concepts.md` on when a file-ingestion materialized lake view (`USING OneLake_Files`) is
     the simpler choice.
4. **Schema drift policy (M).** `apply_schema_policy(df, target_schema, policy)` with `fail`, `add_new_columns`,
   `drop_extra` and `cast_compatible`, and `CompareResult.assert_no_drift(allow_additive=True)`. Type widening stays
   off unless the caller asks, because it raises the table protocol for every reader.

## 2. Orchestration, configuration and observability

Outcome: notebooks are orchestrated, configured and logged in one way.

1. **Contract helpers (M).** In `nb_contract`.
   - `NotebookResultContract.from_exit_value(text)` (Base64 or plain JSON), `aggregate(contracts)` (sums the counts;
     success only if all succeeded), `from_result(result)`, and `run_notebook_main(main)`, which runs `main`, builds
     the contract and exits once, outside any handler.
   - A `context` block filled from `notebookutils.runtime.context` when present: notebook name and id, workspace id,
     `activityId`, `currentRunId`, `parentRunId`, `rootRunId`, `isForPipeline`, environment id and library version.
     Add `warnings: list[str]`. Bump `CONTRACT_SCHEMA_VERSION` to `1.1.0`; the change is additive.
   - `emit()` comes with the run log below: in a notebook it delegates to `exit_base64()`; in a Spark job definition
     it records the contract through the run-log sink and raises on failure.
   - Tests: round trips, aggregation, a fake `notebookutils`. Update `nb_contract/readme.md`.
2. **Child notebooks and DAGs (M) [FABRIC].** New `nb_contract/orchestrate.py`.
   - `run_child(path, *, args=None, timeout_s=3600, workspace=None) -> Result[NotebookResultContract]`.
   - A `Dag` builder: `add(name, path, *, args=None, depends_on=(), retry=0, retry_interval_s=0,
     timeout_per_cell_s=None)`.
   - `run_dag(dag, *, concurrency=None, timeout_s=None)` calls `validateDAG` first, keeps partial results when
     `RunMultipleFailedException` is raised, decodes every `exitVal` and returns `Result[dict[str,
     NotebookResultContract]]`. Concurrency defaults to the platform value, which follows the available cores.
   - `parse_params(defaults, given)`, built on `coerce_int` and `coerce_utc_timestamp`.
   - Document the platform limits next to the API: 90 seconds per cell by default, the shared session, and the
     default-lakehouse rule for child notebooks. Tests with a fake `notebookutils.notebook`.
3. **Variable Library helper (S).** New `utils/variables.py`.
   - `get_variable(name, default=None, *, library='variables', type='str')` with typed values (`str`, `int`, `bool`,
     `json`) and the upper-cased environment variable as fallback.
   - `describe_config(names)` returns the source of each value, with secrets masked.
   - Move the reading code out of `direct_interface.config.Config`; its public API stays.
   - Document that the library is read with the notebook identity in the same workspace and is not available to
     service principals, so environment variables are the path for those runs.
4. **Run log and logging (M) [FABRIC].** New `nb_contract/run_log.py`.
   - `RunLogger` with a Delta sink (append-only table `run_log` in the control schema), a DIRECT event-log sink and a
     logging sink. `record(contract, *, params=None)` writes one row with the context block, counts, duration, error
     and the parameters as JSON.
   - `MergeMetrics`, `QualityReport` and `MaintenanceResult` get `to_log_rows()`, so that a load, its checks and its
     maintenance land in the same place.
   - New `utils/logging.py`: `configure_logging(level='INFO', *, json_format=False)` for the `fabric_utils` logger and
     `get_logger(name)` for notebook code. Both add the run identity to every record.
   - New `docs/observability.md`: what the library logs, how to route it with the Spark Diagnostic Emitter at
     Environment level (emitter type `AzureLogIngestion`, a logger-name filter), and KQL samples for failed runs and
     row counts.
   - Check in Fabric whether Python `logging` records reach the emitter. A log4j bridge through `spark._jvm` breaks
     the Spark Connect rule; allow one only if that check shows it is needed, as one guarded function that is off by
     default and does nothing on Spark Connect.
5. **Session settings report and profiles (M).**
   - `init(resource_profile=None)` sets `spark.fabric.resourceProfile`, validates the three built-in names
     (`writeHeavy`, `readHeavyForSpark`, `readHeavyForPBI`) and is mutually exclusive with `vorder=`. The library
     does not add a profile vocabulary of its own.
   - `spark_settings.verify(spark) -> Result[SettingsReport]` reads every setting back and reports mismatches and
     refused keys.
   - `runtime_report(spark)` returns the Spark, Delta and Python versions, the native engine switch, the profile and
     V-Order, and fails with a clear message on a runtime older than 2.0.
   - Regenerate the README table.

## 3. Platform operations

Outcome: tables are inventoried, maintained and published to SQL and Power BI consumers.

1. **Table inventory (M) [FABRIC].** `TableRef` gains `workspace`, `kind` (table, view, materialized view),
   `provider`, `is_shortcut` and `location`; `list_all_tables(..., with_details=False)`. Detect shortcuts through the
   OneLake shortcuts REST API and skip them by default in every destructive operation. Remove the refusal of other
   workspaces once four-part names are verified. Note in the docs that with outbound access protection,
   cross-workspace Spark SQL can fail while the DataFrame API works. A path helper `files_path(relative, *,
   lakehouse=None, workspace_id=None, form='abfss')` for `Files/` belongs here too.
2. **SQL analytics endpoint refresh (S) [FABRIC].** New `lakehouse/endpoint.py`: `refresh_sql_endpoint(lakehouse=None,
   *, workspace_id=None, wait=True, timeout=timedelta(minutes=10)) -> Result[list[EndpointTableStatus]]`. Document
   one call at the end of a load, as Microsoft advises because of lock contention. Document also that Microsoft
   reserves the API for schema changes: for data-only changes it names the T-SQL procedure
   `sys.sp_dw_refresh_ext_table`, which exists only on endpoints created with the new metadata sync (preview). Tests
   with `requests` mocked: success, 429 then success, a failed operation.
3. **Maintenance plans (L).**
   - `plan_maintenance(spark, tables=None, *, policy)` builds per-table steps from `table_health`, with the reason
     for each. `MaintenancePolicy` holds the small-file thresholds, the deletion-vector ratio for `OPTIMIZE`,
     `purge_for_compliance: bool = False`, the vacuum mode (`'full'` or `'lite'`) and the retention (`None` is the
     table default). A plan renders to text and Markdown.
   - `apply_maintenance_plan(spark, plan, *, max_workers=4, time_budget=None, log_table=None)` runs the steps, keeps
     the metric rows and the duration of every statement, stops starting work when the budget is spent, and appends
     the result to the run log.
   - `optimize_all_tables(full=..., zorder_by=...)` and `vacuum_table(..., lite=False)` (`VACUUM ... LITE`,
     **[FABRIC]**).
   - Add two paragraphs to `docs/maintenance.md`: tables read by Direct Lake should be compacted less often, because
     every rewritten file is transcoded again, and `VACUUM` must not remove the version that a framed semantic model
     still points to; and the two Fabric-native alternatives (the Lakehouse Maintenance pipeline activity and the
     table maintenance REST job).
4. **Materialized lake view toolkit (M) [FABRIC].** New `lakehouse/mlv.py`.
   - Move `create_psa_current_mlv` and `refresh_mlv` there. This changes an import path, so it is a breaking change
     and the changelog must say so.
   - Add `create_mlv(spark, name, select_sql, *, replace=False, constraints=(), partitioned_by=(),
     refresh_hint_keys=(), comment=None, properties=None)`, `drop_mlv`, `list_mlvs`, `show_create_mlv`,
     `prepare_sources(spark, tables)` (turns on the change data feed, which incremental refresh needs) and
     `explain_refresh_mode(select_sql)`, which names the constructs that force a full refresh.
   - Keep `refresh_mlv` for ad hoc use, and keep the advice to schedule refresh from the lineage view, which also
     orders dependent views.
   - Experiment: express the PSA current view without a window function (`MAX(STRUCT(effective_start, audit_id))` per
     key, joined back) and record whether optimal refresh then runs incrementally. The new form must give the same
     rows as today's view: keep the NULL-safe delete filter and the audit-id tie-break.
5. **Semantic model refresh (S) [FABRIC].** `refresh_semantic_model(workspace, model, *, wait=True)` through the REST
   client, with no new dependency. Keep the docs clear that a pipeline activity is the simpler choice when the load
   already runs from a pipeline.

## 4. DIRECT runs and streaming

Outcome: DIRECT runs and streaming loads use the same building blocks as batch loads.

1. **DIRECT run context managers and diagnostics (L) [DIRECT-DB].**
   - `with orchestrator.batch_run('CODE') as run:` and `orchestrator.module_run('CODE', batch=run)`: create,
     evaluate, expose `can_proceed`, the instance id and the load window, and always close with Success or Failure.
     The module instance id is the `operation_id` for `patterns.enrich`, the load window feeds `filter_watermark`,
     and the shared `COUNTS` go to `update_module_instance` on exit.
   - `Config.diagnose()` reports the source of each setting, the installed ODBC drivers (`pyodbc.drivers()`), the
     token audience and a `SELECT 1`.
   - A setting `direct_control_odbc_driver`, with today's driver as the default.
   - A nox session `direct_db` that publishes the DIRECT dacpac to a local instance and runs create, evaluate, end
     and log.
2. **Streaming helpers (M) [FABRIC].** New `patterns/streaming.py`: `checkpoint_path(target)`,
   `foreach_batch_upsert(target, *, keys)` and `foreach_batch_append(target, *, app_id)`, built on `merge_into` and
   `append` with no driver state captured, and `await_all(queries)`. Document that production streams run as Spark
   job definitions with a retry policy and one checkpoint per query, use `emit()` in place of the notebook exit, and
   get no native engine acceleration.

## 5. Delivery, testing kit and 1.0.0

1. **Fabric verification pass (M) [FABRIC].** The first part is done: `reference-notebooks/test-runner.ipynb`,
   which includes the `fabric`-marked smoke tests, passed in a Fabric workspace on 2026-12-19. What remains: work
   through every open row of [docs/verification.md](../docs/verification.md) and fill in the date, the runtime and
   the result. Fix each failure on its own branch and repeat until every row is verified or
   described as a known limitation. Then make the smoke tests part of every deploy to `dev`. This item does not wait
   for the others; it is listed here because the delivery work below makes it repeatable.
2. **Delivery (M).** Build provenance (`actions/attest-build-provenance`) for the wheel and the tests archive;
   `pip-audit` on the core dependencies; a workflow that deploys development wheels from `main` to the dev
   Environment; a scheduled job, allowed to fail, against the next PySpark and delta-spark pair and the Fabric
   early-access release channel; a `rollback --to vX.Y.Z` command in `scripts/deploy_environment.py`.
3. **Testing kit for notebook authors (M).** A public `fabric_utils.testing` module: `local_spark()` (the session
   builder now in `tests/conftest.py`), `install_notebookutils_stub()`, `assert_frames_equal` over
   `pyspark.testing.assertDataFrameEqual`, and `local_lakehouse(tmp_path)`. It is the one new top-level module that is
   agreed: it serves test code and should not sit in a package that `inject` exposes.
4. **Discoverability (S).** `fabric_utils.help(name=None)` and `InjectManifest.describe()`: each injected name with
   the first line of its docstring, grouped by feature.
5. **Freeze the public API and release 1.0.0 (S).** Write the public names of every package to
   `specs/public-api.md`, add a test that fails when an `__all__` differs from it, and state the deprecation rule in
   `AGENTS.md` (one minor release with a warning before removal). Until then the library is on `0.y.z` and a minor
   release may break an API; the changelog lists every such change under **BREAKING CHANGES**.

## Not scheduled

Pick these up when a project needs them.

- **Hashing explain and a reference implementation.** `explain(df, columns=None)` lists each column in hashing order
  with its type and canonical rule. A pure-Python `canonical_row_text(row, schema)` follows the same rules, lets tests
  cross-check Spark output, and documents the rules for other engines. Canonical rules for `VARIANT`, `TIME`,
  intervals and collated strings.
- **Key Vault caching.** `get_secret(..., cache_ttl=None)` with an in-process cache, and `get_secrets(vault, names)`.
- **Plain-text output.** A `FABRIC_UTILS_NO_COLOR` variable and text-returning variants of the print helpers.
  `NO_COLOR`, `set_color_enabled`, `color_enabled`, `separator_text` and `heading_lines` exist already.
- **Date helpers.** `to_local_ts_expr(col, tz=None)` (default `display_timezone`, DST-safe), `date_dim(spark, start,
  end)` and `utc_floor(ts, unit)`.
- **Result additions.** `Result.all(results)`, `map_err`, `tap` and `to_dict()`.
- **More transforms.** `union_by_name_with_report(frames)`, more `deduplicate` strategies, and a `flatten` for arrays
  of structs and `VARIANT`.
- **More schema tools.** `compare_schemas(..., recurse=True)` with dotted nested paths, `schema_of(spark, table)`, and
  a rule registry for `validate_schema`.
- **More of DIRECT.** A public `DirectOrchestrator.invoke(proc, params)`, wrappers for the remaining `omd`
  procedures, a service-principal credential that re-reads its secret after an authentication failure, and a review
  of the transient error list against Fabric SQL database throttling.
- **More delivery.** Typed `run-notebook --param name:type=value`, importing an `environment.yml` with public
  libraries, pushing `spark_settings.SETTINGS` into the Environment's Spark compute at deploy, and a Python-notebook
  variant of the in-Fabric runner for the Spark-free modules. A library publish-mode choice (Full or Quick) in
  `deploy_workspace.py`, `manual_deploy.ps1` and `deploy_environment.py`, once the Environment API or the Fabric
  CLI offers one; until then the scripts publish in Full mode and Quick mode is a manual upload.
- **Other sources.** Four-part names for mirrored tables, shortcut listing and validation, a read helper for
  Eventhouse, and a guard that rejects writes into shortcut targets.

## Not planned

Ideas that were considered and should not be built, with the reason.

- **Writing lakehouse tables from Python notebooks with delta-rs, Polars or DuckDB.** Runtime 2.0 turns deletion
  vectors on by default and none of these engines can write them, so such a writer fails on the tables the Spark side
  creates. Reading through them is the caller's choice and needs no helper.
- **Features that Microsoft documents for Azure Databricks only.** There is no Fabric documentation for `CLUSTER BY
  AUTO`, predictive optimization, Auto Loader (`cloudFiles`) or Lakeflow declarative pipelines, and Fabric states
  that Serializable is the only isolation level, so `delta.isolationLevel = 'WriteSerializable'` is out. Find a
  Fabric page on Microsoft Learn before building on any of them.
- **Refreshing materialized lake views from notebooks as the scheduled path.** Microsoft says to schedule refresh
  from the lineage view. `refresh_mlv` stays for ad hoc use.
- **A log4j bridge through `spark._jvm` as the default logging path.** It breaks the Spark Connect rule in
  `AGENTS.md`.
- **Putting Runtime 2.0 defaults back into `SETTINGS`.** Deletion vectors, adaptive target file size, file-level
  compaction targets and fast optimize are on already. Setting them again freezes values that Microsoft tunes; the
  library reports them (`spark_settings.REPORT_KEYS`). The same holds for a fixed `delta.targetFileSize`, which
  Microsoft keeps for legacy compatibility only.
- **Turning on V-Order everywhere.** It slows every write, and Microsoft recommends it for tables that Direct Lake
  reads. Set it per table through `TablePolicy.gold()`.
- **Delta features that only Spark can read, as defaults.** Type widening, column mapping, `VARIANT`,
  `TIMESTAMP_NTZ` and collations raise the table protocol or cannot be read by the SQL analytics endpoint or Direct
  Lake. `assert_fabric_compatible` guards them; no preset turns them on.
- **Partitioning or Z-Order on new tables.** Microsoft recommends liquid clustering and says to avoid partitioning by
  default. Partition only to isolate concurrent writers.
- **`REORG ... APPLY (PURGE)` in routine maintenance.** `OPTIMIZE` already purges files above the deleted-rows
  threshold. Keep purge for compliance, as `docs/maintenance.md` says.
- **Python UDFs for data quality rules or hashing.** Catalyst cannot optimise them, and every row pays for Python
  serialisation.
- **Another retry loop or another HTTP client.** There is one of each in the wheel: `utils/_retry.py` and
  `utils/_fabric_rest.py`.

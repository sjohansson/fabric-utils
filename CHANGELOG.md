# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

<!-- Release workflow:
  1. Add entries under [Unreleased] in your PR (CI warns if empty).
  2. When ready to release, run scripts/release.ps1 on main. It renames [Unreleased] to
     [X.Y.Z] - YYYY-MM-DD (deriving the notes from commits when it is empty), adds a fresh empty
     [Unreleased] section above it, commits and tags vX.Y.Z.
  3. Push: git push --atomic origin main vX.Y.Z
  4. The release pipeline extracts this section for the GitHub Release body.
     It will fail if no matching ## [X.Y.Z] section exists. -->

## [Unreleased]

## [0.3.0] - 2026-12-24

### Added

- `DirectOrchestrator.register_batch` and `DirectOrchestrator.register_module` create a batch or module, or update an existing one, through `omd.RegisterBatch` and `omd.RegisterModule`. The id is in `metadata['BatchId']` or `metadata['ModuleId']`. `register_module` also reports success for a new module on DIRECT releases before 2.2.5, where the procedure itself reports failure.
- `scripts/manual_deploy_direct.ps1` deploys the latest DIRECT release to a SQL database (default name `direct`) in a Fabric workspace and stores its connection settings in the Variable Library `variables`, where `direct_interface` looks for them.
- `scripts/manual_deploy.ps1` creates an empty Variable Library named `variables` when it is missing, and a workspace identity when the workspace has none (`-NoWorkspaceIdentity` skips it).
- `walkthrough-python.ipynb`, a reference notebook for Fabric Python notebooks (no Spark). It installs the wheel with `%pip`, checks that the import loads no Spark or database driver, and walks through `inject()` without `init()`, naming, `Result`, the utilities, the exit contract, table names and the lakehouse catalog. Every section asserts what it shows, so a full run is a test of the library on that kernel.

### Changed

- `direct_interface` targets DIRECT 2.2.5 (was 2.2.3). With that release `create_module_instance` registers an unknown module code, in area `MAINT` and without an executable, unless `AUTO_REGISTER_MODULES` is `N`; it used to fail.
- `scripts/deploy_workspace.py` and `scripts/manual_deploy.ps1` copy the wheel to `Files/python/` of the lakehouse, where Python notebooks install it from, and attach a notebook that names the Python kernel to the lakehouse only, because that kernel cannot use an Environment.
- `walkthrough-direct-interface.ipynb` runs a complete orchestration without edits: it registers a parent batch, a child batch and two modules with a run order and executable code, starts the batches, lists the child batch and module expected to run next, shows when DIRECT refuses a run, and closes everything in reverse order.

## [0.2.0] - 2026-12-22

### Changed

- **Breaking**: the wheel no longer declares the `dev` and `deploy` extras. They held development tooling only, which now lives in dependency groups in `pyproject.toml` and is installed from `uv.lock` with `uv sync` (`uv run --group deploy` adds the Fabric CLI). The `spark` and `keyvault` extras are unchanged.
- The `pandas` floor is 2.2.1 (was 2.2). pandas 2.2.0 emits a `DeprecationWarning` on import when `pyarrow` is not installed. Fabric Runtime 2.0 ships 2.3.3, so Environments are unaffected.
- Address CodeQL scanning findings

## [0.1.0] - 2026-12-19

First public release. It targets Microsoft Fabric Runtime 2.0 (Spark 4.1.1, Delta Lake 4.2, Python 3.13); the
Spark-free core also installs on Python 3.12. The library is on `0.y.z`: a minor release may change an API, and the
changelog marks every such change **Breaking**. The test suite and the Fabric smoke tests passed in a Fabric
workspace on 2026-12-19; [docs/verification.md](docs/verification.md) lists what is tested, where, and what is still
unchecked in Fabric.

### Added

- **Notebook bootstrap** (`fabric_utils.autorun`). `init(spark=spark)` applies the library's Spark session settings on top of the Runtime 2.0 defaults (`spark_overrides=` and `vorder=` change them) and never stops or recreates the session. `inject(globals(), include=..., exclude=...)` copies the selected features into the notebook and returns an `InjectManifest`. `import fabric_utils` does not import PySpark.
- **Naming and metadata** (`fabric_utils.metadata_conventions`). `MetadataConfig` is the single source of the metadata column names, layer prefixes, hashing parameters, change-type and current-flag vocabularies, the control schema and the display time zone. `set_active_config` and `active_config` set and read the default; `build_table_name` and `parse_table_name` apply and split the layer prefix.
- **`Result[T]`** (`fabric_utils.result`), the failure envelope that every operation that can fail returns.
- **Hashing and keys** (`fabric_utils.patterns`). `with_row_hash`, `with_business_key`, `row_hash_expr`, `business_key_expr` and `surrogate_key_expr` compute deterministic digests: columns are ordered by `(name.casefold(), name)`, system columns are excluded in any letter case, and values are length-prefixed, so the same row gives the same value in any session.
- **Transforms** (`fabric_utils.patterns`). `enrich`, `enrich_raw`, `add_operational_metadata`, `deduplicate`, `top_one_with_ties`, `filter_watermark` (also with `window=`) and `flatten_json`.
- **Writes and merges** (`fabric_utils.patterns`). `append` (with `idempotency_key` and `batch_id` a retried batch writes nothing), `overwrite` (all rows, or `replace_where=`; keeps clustering, properties and history), `merge_into`, `scd1_upsert`, `scd2_merge` and `append_dedup`. Each returns `Result[MergeMetrics]` read from its own commit, matches keys null-safe, retries Delta write conflicts and updates `COUNTS`. `scd2_merge` rejects duplicate or NULL keys and rows older than the current version before it writes.
- **Change detection and the change data feed** (`fabric_utils.patterns`). `detect_changes` tags the rows of a snapshot as insert, update, delete or unchanged against a table. `enable_cdf`, `feed_start_version`, `version_window`, `read_changes` and `apply_changes` read a table's change data feed and replay it on another table.
- **Watermark stores** (`fabric_utils.patterns`). `WatermarkStore` keeps incremental-load watermarks in a Delta control table with blind appends, so parallel notebooks do not conflict; `DirectWatermarkStore` offers the same interface over a DIRECT database; `WatermarkStoreProtocol` types code that accepts either.
- **Table provisioning** (`fabric_utils.lakehouse`). `ensure_schema`, `ensure_table`, `ensure_table_for` and `apply_policy` create and align Delta tables from a `TablePolicy` (liquid clustering, change data feed, V-Order, auto compaction, deletion vectors, retention) with the presets `TablePolicy.bronze()`, `.silver()` and `.gold()`. `describe_table_features` reads a table's protocol and features, and `assert_fabric_compatible` fails when the SQL analytics endpoint or Direct Lake cannot read it.
- **Catalog and names** (`fabric_utils.lakehouse`). `TableName` parses and renders one to four part names (`workspace.lakehouse.schema.table`, backtick-aware); `get_lakehouse`, `get_all_lakehouses`, `list_all_tables`, `resolve_table_path`, `quote_identifier` and `sql_string_literal` cover discovery and safe SQL text. Every table argument in the library accepts a string or a `TableName`.
- **Delta maintenance** (`fabric_utils.lakehouse`). `optimize_table`, `vacuum_table` (refuses a retention below the table's own unless `force=True`), `purge_deletion_vectors`, `set_liquid_clustering` and `table_health` for one table; `optimize_all_tables`, `vacuum_all_tables` and `drop_tables_by_pattern` for a workspace, dry-run by default, with `strict=True` to fail when any table failed.
- **Notebook result contract** (`fabric_utils.nb_contract`). `NotebookResultContract.ok()` and `.fail()` report status, row counts (`COUNTS`), timing and errors to the calling pipeline in one Base64 exit value (`exit_base64()`).
- **DIRECT client** (`fabric_utils.direct_interface`). `DirectOrchestrator`, `DirectDatabaseClient`, `run_direct_call` and `run_direct_query` call the DIRECT orchestration database over ODBC with Entra tokens, timeouts and bounded retries; settings come from a Variable Library with an environment-variable fallback.
- **Utilities** (`fabric_utils.utils`). Schema validation and comparison (`validate_schema`, `compare_schemas`, `compare_table_sets`, `schema_check`), column helpers (`create_safe_column_names`, `proper_order_columns`, `get_duplicate_columns`), UTC date helpers (`now_utc`, `iso_utc`, `parse_iso_utc`, `to_utc_ts_expr`), coercion (`coerce_int`, `coerce_utc_timestamp`), `slugify`, Delta probes and PSA views (`table_exists_and_has_rows`, `refresh_delta_table_stats`, `create_psa_current_mlv`, `refresh_mlv`), notebook print helpers that honour `NO_COLOR`, and Key Vault access with the `keyvault` extra (`get_secret`, `try_get_secret`, `SecretStr`).
- **Reference notebooks** (`reference-notebooks/`): a setup notebook, nine walkthroughs including an end-to-end medallion load, and an in-Fabric test runner.
- **Delivery.** A wheel on GitHub Releases, built by `release.yml` from a `vX.Y.Z` tag; `deploy.yml` and `scripts/deploy_environment.py` publish it to Fabric Environments (`dev`, `test`, `prod`) and can run the test notebook there. For a local build, `scripts/deploy_workspace.py` drives the Fabric CLI (the `deploy` extra): it creates the workspace, a schema-enabled lakehouse and the Environment when they are missing, uploads the wheel and the tests ZIP, imports the reference notebooks attached to both, and can run the test notebook. It has not been run against Fabric yet.

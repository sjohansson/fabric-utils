# fabric-utils

fabric-utils is a Python library of helpers for data engineering notebooks on **Microsoft Fabric Runtime 2.0**
(Spark 4.1, Delta Lake 4.2, Python 3.13). It ships as a wheel that you install into a Fabric **Environment** item and
use from notebooks.

It solves five recurring problems:

- **Consistent metadata columns.** One `MetadataConfig` names the audit, key and checksum columns, so every notebook
  and table uses the same ones.
- **Deterministic hashing and keys.** Row checksums, business keys and surrogate keys are computed one way, so the
  same row always gives the same value, in any session.
- **Safe Delta maintenance.** `OPTIMIZE`, `VACUUM`, deletion-vector purge and liquid clustering run behind helpers
  that return a `Result` instead of raising.
- **A result contract for pipelines.** A notebook tells the calling pipeline how it went (row counts, status, errors)
  in one exit value.
- **A hardened client for the DIRECT orchestration database.** Retries, timeouts and Entra authentication are handled
  for you.

It is for data engineers who write PySpark notebooks in Fabric and want these pieces ready instead of rewriting them
in every notebook.

## Status

This is release line `0.y.z`, the first public one.

- **Stability.** Until 1.0.0 a minor release may change an API. [CHANGELOG.md](CHANGELOG.md) lists every such
  change under **Breaking changes**. Pin the wheel version in your Environment.
- **Verification.** The library is tested on open-source Spark 4.1.1 and Delta Lake 4.2.0 on every pull request.
  The same suite and the Fabric smoke tests passed in a Fabric workspace on Runtime 2.0 on 2026-12-19. Some Fabric
  behaviour is still unchecked. [docs/verification.md](docs/verification.md) lists what is tested, what is not, and
  how to check a helper in your own workspace before you rely on it.
- **Distribution.** The wheel is published on
  [GitHub Releases](https://github.com/sjohansson/fabric-utils/releases), not on PyPI.
- **Plans.** [specs/roadmap.md](specs/roadmap.md) lists the known gaps and what is planned.
- **Licence.** [MIT](LICENSE).

## Quick start

In a Fabric notebook attached to the Environment that has the wheel (see [Install in Fabric](#install-in-fabric)),
nothing else needs installing:

```python
from fabric_utils.autorun import init, inject

init(spark=spark)
inject(globals(), include={'patterns'})

raw = spark.createDataFrame([(1, 'Ada'), (2, 'Grace')], 'customer_id int, name string')
silver = patterns.with_row_hash(patterns.with_business_key(raw, ['customer_id']))
silver.show(truncate=False)       # adds __business_key and __row_checksum

COUNTS.update(input=raw.count(), inserted=silver.count())
NotebookResultContract.ok().exit_base64()   # last cell, outside try/except
```

- `init(spark=spark)` applies the library's Spark session settings once (see [Spark settings](#spark-settings)).
- `inject(globals(), include={'patterns'})` copies the default helpers plus the `patterns` module into the notebook.
- `raw` is a small DataFrame with a key column and a value column.
- `with_business_key` adds `__business_key`, a digest of `customer_id`; `with_row_hash` then adds `__row_checksum`, a
  digest of the remaining non-system columns (system columns such as `__business_key` are not hashed).
- `silver.show(truncate=False)` prints both digests in full.
- `COUNTS` is the shared row-count object that `inject` reset; `update` records what this run did.
- `NotebookResultContract.ok()` builds a success result from `COUNTS` and the run start time, and `exit_base64()` ends
  the notebook with it as the exit value, so run it in the last cell, outside any `try/except`.

## Which helper do I use?

| I want to | Use | Why not the other one |
| --- | --- | --- |
| identify a row by its natural key | `patterns.with_business_key` | The row checksum changes with any column; the business key only changes when the key does. |
| detect whether a row changed | `patterns.with_row_hash` | The business key does not change when other columns do. |
| get a stable key per version of a row (SCD2) | `patterns.surrogate_key_expr` | `uuid()` gives a new value on every action, so a re-run would change the keys. |
| keep exactly one row per key | `patterns.deduplicate` | `top_one_with_ties` keeps every row that ties for latest. |
| keep every row that ties for latest | `patterns.top_one_with_ties` | `deduplicate` picks one row and drops the other ties. |
| name tables the same way in every notebook | `build_table_name('silver', 'sales', 'orders')` | A hand-typed prefix drifts from `MetadataConfig`; this reads the layer prefixes from it. |
| create a table for a first load | `lakehouse.ensure_table_for(df, ...)`, `ensure_table`, `TablePolicy.bronze()` / `.silver()` / `.gold()` | Hand-written DDL has to repeat the columns, the clustering and the properties (auto compaction, change data feed, V-Order), and nothing checks the column names first. |
| check that the SQL analytics endpoint and Direct Lake can read a table | `lakehouse.assert_fabric_compatible` (`describe_table_features` returns the protocol, features and properties it checks) | `table_health` reports the features but does not say which ones Fabric readers reject. |
| append a batch so a retried run does not append it twice | `patterns.append(..., idempotency_key=..., batch_id=...)` | `df.write.mode('append')` appends again on every retry. |
| replace a table, or the rows that match a predicate | `patterns.overwrite(..., replace_where=...)` | `saveAsTable(mode='overwrite')` replaces the table and drops its liquid clustering, and dynamic partition overwrite depends on the session. |
| upsert, keep history (SCD2) or append without duplicates | `patterns.merge_into`, `scd2_merge`, `append_dedup` | A hand-written MERGE has to handle checksums, the current flag, retries and row counts itself. |
| resume an incremental load where the last one stopped | `patterns.WatermarkStore`, `DirectWatermarkStore` | A hand-kept watermark moves before the write succeeds or is lost with the notebook; these commit it only after the load, so a failed run repeats its window. |
| replay only what changed in a table on another table | `patterns.read_changes`, `apply_changes`, `version_window` | Reading the change data feed by hand starts at version 0, which fails when the feed was turned on later, and mislabels update pre-images. |
| find new, changed and deleted rows between a snapshot and a table | `patterns.detect_changes` | A hand-written full outer join has to compare checksums over the same columns, match NULL keys and check for duplicate keys itself. |
| load only new rows | `patterns.filter_watermark` | A hand-written `filter` has to cast the bounds to the column type and handle a missing column itself. |
| check a schema before writing | `utils.validate_schema(df.schema)` | `schema_check` prints a report for a person; it returns nothing to act on in code. |
| compare two schemas or environments | `utils.compare_schemas`, `utils.compare_table_sets` | `validate_schema` checks one schema against rules, not two against each other. |
| print a quick report in a notebook | `utils.schema_check` | The compare and validate helpers return objects for code, not a printout. |
| compact or clean a table | `lakehouse.optimize_table`, `vacuum_table`, `purge_deletion_vectors`, `set_liquid_clustering`, `table_health` | Raw SQL does not return a `Result`. See [docs/maintenance.md](docs/maintenance.md). |
| tell a pipeline how the notebook went | `NotebookResultContract` | A bare `notebook.exit(...)` has no agreed shape. See the [nb_contract readme](src/fabric_utils/nb_contract/readme.md). |
| call DIRECT | `DirectOrchestrator` | Hand-rolled pyodbc code misses the retries, timeouts and autocommit handling. See the [DIRECT readme](src/fabric_utils/direct_interface/readme.md). |

`patterns`, `lakehouse` and `utils` are namespaces that `inject()` binds: `utils` by default, the other two with
`include=`. `DirectOrchestrator` is injected by name when you include `direct_interface`.

## Use in a notebook

Keep one `setup` notebook in the workspace (see [`reference-notebooks/setup.ipynb`](reference-notebooks/setup.ipynb))
and call it with `%run setup`, or paste the snippet directly:

```python
from fabric_utils.autorun import init, inject

init(spark=spark)  # central Spark settings; never stops or recreates the session
manifest = inject(globals(), include={'patterns', 'lakehouse', 'direct_interface'})
print(INJECTED.names_for('contract'))
```

The last line prints the names the `contract` feature injected:
`('NotebookResultContract', 'NotebookRowCounts', 'NotebookRunInfo', 'RunTimer', 'now_utc', 'COUNTS', 'NB_CONTRACT_VERSION', 'RUN_TIMER')`.

### What `init()` does

`init()` changes Spark session settings, once per session. A repeat call with the same session does nothing unless you
pass `spark_overrides` or `vorder`. It never stops or recreates the session. The settings are in the
[Spark settings](#spark-settings) table.

### What `inject()` does

- It copies the names of the selected features into the notebook's globals. The defaults are `common`, `metadata`,
  `print_helpers`, `utils` and `contract`; add opt-in features with `include=` (a set, or one name such as
  `include='patterns'`) and remove defaults with `exclude=`.
- It returns an `InjectManifest` and also binds it as `INJECTED`. `INJECTED.names_for('contract')` lists the names one
  feature injected, and `INJECTED.skipped` lists what could not be injected.
- When `contract` is injected, it resets `COUNTS` and starts `RUN_TIMER`.
- It warns when it replaces a name that already exists in the notebook, and records it in `INJECTED.overwritten`.
  For example `datetime` is the class (`from datetime import datetime`) and `dt` is the module, so a notebook
  variable named `datetime` is replaced.
- It binds `FABRIC_UTILS_VERSION`, and `METADATA_CONFIG` when you pass `metadata_config=`.

To opt out of a default feature:

```python
inject(globals(), exclude={'print_helpers'})
```

In a Fabric Python notebook (no Spark), the Spark names (`F`, `T`, `W`, `DataFrame`, `DeltaTable`, `Row`,
`StorageLevel`) are skipped instead of failing, and the reason is listed in `INJECTED.skipped` under `common.spark`.
`init()` needs a Spark session, so do not call it there.

### Features

Generated from `autorun.FEATURES`; update it with `python scripts/docs_tables.py --write README.md`.

<!-- generated:features:start -->
| Feature | Default | Description | Names injected | Extra dependency |
| --- | --- | --- | --- | --- |
| `common` | default | Common Python, pandas, Spark, and Delta imports | `Counter`, `DataFrame`, `DeltaTable`, `F`, `Iterator`, `MetadataConfig`, `Result`, `Row`, `StorageLevel`, `T`, `W`, `ZoneInfo`, `base64`, `dataclass`, `date`, `datetime`, `dt`, `json`, `math`, `os`, `pd`, `re`, `reduce`, `relativedelta`, `time`, `timedelta`, `timezone` | none |
| `metadata` | default | Metadata naming and vocabulary | `DEFAULT_CONFIG`, `END_OF_TIME`, `MetadataConfig`, `START_OF_TIME`, `TIMELINE_LITERALS`, `active_config`, `build_table_name`, `parse_table_name`, `set_active_config`, `timeline_expressions` | none |
| `print_helpers` | default | Formatted notebook output | `print_helpers` | none |
| `utils` | default | General data engineering utilities | `utils` | none |
| `contract` | default | Notebook run counts and pipeline result contract | `NotebookResultContract`, `NotebookRowCounts`, `NotebookRunInfo`, `RunTimer`, `now_utc`, `COUNTS`, `RUN_TIMER`, `NB_CONTRACT_VERSION` | none |
| `direct_interface` | opt-in | DIRECT orchestration database helpers | `direct_interface`, `DirectOrchestrator`, `DirectDatabaseClient`, `run_direct_call`, `run_direct_query` | none |
| `patterns` | opt-in | Hashing, DataFrame transforms, Delta writes and merges, watermark stores and change data feed | `patterns` | none |
| `lakehouse` | opt-in | Lakehouse catalog, table provisioning and Delta maintenance | `lakehouse` | none |
| `keyvault` | opt-in | Key Vault secret retrieval | `SecretStr`, `get_secret`, `get_secret_identity`, `get_secret_sp`, `try_get_secret`, `vault_url` | `keyvault` extra (`azure-keyvault-secrets`) |
<!-- generated:features:end -->

`print_helpers` writes ANSI colour and bold codes. Set the `NO_COLOR` environment variable, or call
`print_helpers.set_color_enabled(False)`, to keep them out of pipeline driver logs.

Supported examples live in [`reference-notebooks/`](reference-notebooks/README.md).

## Spark settings

`init()` sets these session settings. Only settings that change behaviour compared with the Runtime 2.0 defaults are
listed; everything else follows the platform.

<!-- generated:spark-settings:start -->
| Key | Value | Reason | Source |
| --- | --- | --- | --- |
| `spark.sql.session.timeZone` | `UTC` | All stored timestamps are UTC. | [docs](https://spark.apache.org/docs/latest/configuration.html) |
| `spark.sql.storeAssignmentPolicy` | `STRICT` | Fail on narrowing casts and silent truncation during INSERT/MERGE. | [docs](https://spark.apache.org/docs/latest/configuration.html) |
| `spark.sql.legacy.timeParserPolicy` | `CORRECTED` | Use the proleptic Gregorian parser without raising on legacy patterns. | [docs](https://spark.apache.org/docs/latest/configuration.html) |
| `spark.sql.parquet.datetimeRebaseModeInRead` | `CORRECTED` | No Julian rebase on read. | [docs](https://spark.apache.org/docs/latest/configuration.html) |
| `spark.sql.parquet.datetimeRebaseModeInWrite` | `CORRECTED` | No Julian rebase on write. | [docs](https://spark.apache.org/docs/latest/configuration.html) |
| `spark.sql.parquet.int96RebaseModeInRead` | `CORRECTED` | No Julian rebase on INT96 read. | [docs](https://spark.apache.org/docs/latest/configuration.html) |
| `spark.sql.parquet.int96RebaseModeInWrite` | `CORRECTED` | No Julian rebase on INT96 write. | [docs](https://spark.apache.org/docs/latest/configuration.html) |
| `spark.sql.parquet.outputTimestampType` | `TIMESTAMP_MICROS` | Microsecond timestamps are readable by every Fabric engine. | [docs](https://spark.apache.org/docs/latest/configuration.html) |
| `spark.sql.sources.partitionOverwriteMode` | `dynamic` | `mode('overwrite')` on a partitioned table replaces only partitions present in the DataFrame; others are kept. | [docs](https://spark.apache.org/docs/latest/configuration.html) |
| `spark.databricks.delta.autoCompact.enabled` | `true` | Compact small files after writes (compatible with liquid clustering on Runtime 2.0). | [docs](https://docs.delta.io/latest/delta-configuration.html) |
| `spark.databricks.delta.schema.autoMerge.enabled` | `false` | Pins the default so an Environment-level override cannot turn on silent schema evolution. | [docs](https://docs.delta.io/latest/delta-configuration.html) |
<!-- generated:spark-settings:end -->

To change one, pass `init(spark_overrides={'spark.sql.shuffle.partitions': 64})`. Overrides are applied after the
defaults. Two changes are the ones a beginner notices first:

- **`storeAssignmentPolicy=STRICT`.** An `INSERT` that narrows a type (for example `bigint` into `int`) fails instead
  of truncating silently. Cast explicitly: `F.col('amount').cast('int')`.
- **Dynamic partition overwrite.** `mode('overwrite')` on a partitioned table replaces only the partitions present in
  the DataFrame and keeps the others.

### V-Order

V-Order is a write-time Parquet optimization. Turn it on with `init(vorder=True)` for tables read by Power BI Direct
Lake or the SQL analytics endpoint. Leave it off for write-heavy tables that only Spark reads. Microsoft reports 15 to
33 percent slower Spark writes and 40 to 60 percent faster cold-cache Direct Lake queries (see
[Spark monitoring and performance optimization best practices](https://learn.microsoft.com/fabric/data-engineering/spark-monitoring-best-practices),
section "Delta table optimization"). Without `vorder=`, the workspace default applies, which is off for new workspaces.

## Configuration

Naming (column names, layer prefixes and hashing) lives in `MetadataConfig`
(`fabric_utils.metadata_conventions`). `inject(metadata_config=cfg)` makes `cfg` the default for every helper in the
Python process until changed; individual calls can still pass `config=` explicitly. The field reference is in
[specs/conventions.md](specs/conventions.md#field-reference).

The Direct Control interface reads `direct_control_*` settings from a **Variable Library** (default name
`variables`, override with `direct_control_variable_library`), falling back to upper-cased environment
variables (`DIRECT_CONTROL_SERVER`, ...):

| Variable | Purpose |
| --- | --- |
| `direct_control_server`, `direct_control_database` | SQL endpoint of the orchestration database |
| `direct_control_auth_mode` | Entra ID authentication mode |
| `direct_control_client_id`, `direct_control_tenant_id` | Service principal (when used) |
| `direct_control_login_timeout`, `direct_control_query_timeout`, `direct_control_retry_attempts` | Timeouts and retry |
| `key_vault_name` | Key Vault holding `direct-control-client-secret` |

See [`src/fabric_utils/direct_interface/readme.md`](src/fabric_utils/direct_interface/readme.md) for the full table.

## Requirements

- **Fabric Runtime 2.0 only** (Apache Spark 4.1.1, Delta Lake 4.2, Python 3.13, Java 21). Runtime 1.3 is not supported.
- Fabric Python notebooks (no Spark) can use the Spark-free core on Python 3.12; see
  [In a Fabric Python notebook](#in-a-fabric-python-notebook).
- Local development uses Python 3.13 to match the runtime; PySpark/Delta are provided by the Fabric runtime and are
  only installed locally through the `spark` extra.

## Install in Fabric

### Through the portal

1. Download `fabric_utils-X.Y.Z-py3-none-any.whl` from the [GitHub Releases](https://github.com/sjohansson/fabric-utils/releases) page.
2. In the workspace, open the **Environment** item, set the runtime to 2.0, and add the wheel under
   **Custom libraries**.
3. **Publish** the Environment and attach it to your notebooks (or make it the workspace default).

### From a local build

To test unreleased changes, build the wheel on Windows and upload it the same way:

```powershell
.\scripts\build.ps1               # gates, build, install check; wheel lands in dist\
.\scripts\build.ps1 -SkipTests    # skip lint/typecheck/tests (avoids the PySpark download for .venv)
```

The script installs anything missing (uv via winget, Python 3.13 via uv, a private build-tools venv) and only writes to
`dist\` once the wheel has passed its content checks and a clean-venv install. Off a release tag the version is
`X.Y.Z.devYYYYMMDDHHMMSS`, so every upload is distinguishable; `-Version` forces one. See `Get-Help .\scripts\build.ps1 -Full`.

### Through the deploy workflow

`.github/workflows/deploy.yml` is an example to use in your own copy of this repository; the fabric-utils project itself
deploys nowhere. It does the same through the Fabric REST API for the GitHub Environments
`dev`, `test` and `prod` (in that order) after every release when the repository variable `DEPLOY_ON_RELEASE` is
`true`; see [Release process](#release-process).
You can also start it manually (Actions, Deploy, *Run workflow*) with the tag of an existing release.

### Ad-hoc fallback

For a session that is not attached to an Environment, upload the wheel to the notebook's Resources pane
and install it for the session only:

```python
%pip install builtin/fabric_utils-X.Y.Z-py3-none-any.whl
```

### In a Fabric Python notebook

Python notebooks (no Spark) do not use Environments, and their kernels run Python 3.10, 3.11 or 3.12 (default 3.12).
The wheel needs Python 3.12 or newer. Upload it to the notebook's Resources pane and install it with `%pip` in the
first cell:

```python
%pip install builtin/fabric_utils-X.Y.Z-py3-none-any.whl
```

The Spark-free core works there: `Result`, `MetadataConfig` and the naming helpers, `nb_contract`, the Spark-free
helpers in `fabric_utils.utils` (printing, coercion, Key Vault), and `direct_interface`. `inject()` skips the Spark
names and lists them in `INJECTED.skipped`; do not call `init()`, which needs a Spark session. Lakehouse tables in
Runtime 2.0 have deletion vectors on, so do not write them from delta-rs, Polars or DuckDB in a Python notebook.

[`reference-notebooks/walkthrough-python.ipynb`](reference-notebooks/walkthrough-python.ipynb) installs the wheel,
checks the import and walks through these helpers in a Python notebook. The manual deploy scripts import it with the
Python kernel and copy the wheel to `Files/python` of the lakehouse, where the notebook finds it.

## Local development

The toolchain is Astral's: [uv](https://docs.astral.sh/uv/) for Python, the environment and the lock file, ruff for
linting and formatting, ty for type checking. Install uv; it installs the rest.

```sh
uv sync                                          # Python 3.13, .venv and the versions pinned in uv.lock
uv run nox                                       # lint, typecheck and the tests that need no JVM
MSYS_NO_PATHCONV=1 wsl -d Ubuntu -- bash /mnt/c/<path-to-repo>/scripts/spark-test.sh tests/unit/<file> -q   # Spark tests, from Windows
```

Sessions run in the project environment, so start them with `uv run nox` (or activate `.venv`). `uv run nox -l` lists
them. `uv.lock` is committed: run `uv lock` after changing a dependency in `pyproject.toml`, because CI installs with
`--locked` and fails on a stale lock. `uvx pre-commit install` runs ruff, ty and the lock check on every commit.
Spark-marked tests need Java 21 and Linux or WSL (Windows lacks winutils); `scripts/spark-test.sh` runs them inside
WSL and serialises concurrent runs. The first run downloads the Delta jars and takes minutes, so run specific files.
CI sets `FABRIC_UTILS_REQUIRE_SPARK=1` so a missing JVM fails instead of skipping.

| Session | What it does | When to run it |
| --- | --- | --- |
| `nox -s lint` | `ruff check` and `ruff format --check` on `src`, `tests`, `scripts`, `noxfile.py` | Before every commit (part of plain `nox`) |
| `nox -s format` | Applies formatting and auto-fixable lint rules | When `lint` reports formatting problems |
| `nox -s typecheck` | `ty check` on `src`, `scripts` and `noxfile.py` | Before every commit (part of plain `nox`) |
| `nox -s tests` | Unit tests that need no JVM (Spark and Fabric markers deselected) | Before every commit (part of plain `nox`) |
| `nox -s tests_spark` | Full suite including Spark tests; fails when no JVM is available | After changes under `patterns/`, `lakehouse/` or `utils/frames.py`; on Linux, macOS or WSL |
| `nox -s build` | Builds the wheel and `fabric_utils_tests.zip` into `dist/` | To test an install or upload by hand (`-- --version X.Y.Z` forces a version) |
| `nox -s deploy_env -- deploy ...` | Deploys a wheel to a Fabric Environment (see `scripts/deploy_environment.py --help`) | When you deploy from your machine instead of the workflow |
| `nox -s deploy_workspace -- --workspace NAME` | Creates the workspace, lakehouse and Environment when missing, then uploads the wheel and tests ZIP from `dist/` and imports the reference notebooks, through the Fabric CLI | To try a local build in Fabric; start it with `uv run --group deploy nox ...` (the group holds the Fabric CLI) after `fab auth login` (see [docs/delivery.md](docs/delivery.md)) |

Plain `nox` runs `lint`, `typecheck` and `tests`. After changing `autorun.FEATURES`, `spark_settings.SETTINGS` or
`MetadataConfig`, run `uv run python scripts/docs_tables.py --write README.md` (and `--write specs/conventions.md`); the
tests fail while the generated tables are stale. The Windows setup helper `scripts/setup.ps1` is described in
[docs/delivery.md](docs/delivery.md).

## Release process

Releases are made by [release-please](https://github.com/googleapis/release-please) from the
[Conventional Commit](AGENTS.md#commits-and-changelog) titles of the merged pull requests.

1. Merge pull requests to `main` with **Squash and merge**. `release-please.yml` keeps a pull request
   `chore(main): release X.Y.Z` open with the next version and its [`CHANGELOG.md`](CHANGELOG.md) section. The
   library stays on `0.y.z`: a `feat` or a breaking change bumps the minor part, anything else in the changelog the
   patch part. Nothing opens while only `chore`, `docs`, `test`, `ci`, `build` or `style` changes are waiting.
2. Merge that pull request when you want to release. `release-please.yml` creates the tag `vX.Y.Z` and a draft GitHub
   Release with the notes.
3. The tag starts `release.yml`. It runs `ci.yml` on the tagged commit, builds the wheel (version taken from the
   tag), installs it in a clean venv and asserts `fabric_utils.__version__` equals the tag, builds
   `fabric_utils_tests.zip`, attaches both with checksums to the draft and publishes it. When a step fails, the
   release stays a draft.
4. In your own copy, when the repository variable `DEPLOY_ON_RELEASE` is `true`, `deploy.yml` deploys to `dev`, `test`
   and `prod` in order. For each environment it downloads the release assets, signs in to Azure (OIDC), uploads the
   tests ZIP to OneLake, uploads the wheel, deletes stale staged wheels, publishes the Environment and waits for the
   operation, verifies the published wheel, and optionally runs the test notebook. A failing test run fails the deploy.

To use this in your own copy you need a GitHub App and two repository settings:
[docs/delivery.md](docs/delivery.md#set-up-releases-in-your-own-copy) has the steps.

The version is derived from git tags by setuptools-scm; never edit `_version.py`.

### GitHub Environments

For your own copy only. Create the environments `dev`, `test` and `prod` under *Settings, Environments*. **Add
required reviewers to `prod`** (and `test` if you want a gate) so the deploy pauses for approval. Do this before you
set `DEPLOY_ON_RELEASE`: GitHub creates a missing environment without any protection.

| Kind | Name | Purpose |
| --- | --- | --- |
| Variable | `FABRIC_WORKSPACE_ID` | workspace holding the Environment item |
| Variable | `FABRIC_ENVIRONMENT_ID` | Environment item that receives the wheel |
| Variable | `FABRIC_TESTS_LAKEHOUSE_PATH` | OneLake DFS folder for the tests ZIP, e.g. `https://onelake.dfs.fabric.microsoft.com/<workspaceId>/<lakehouseId>/Files/python` |
| Variable | `FABRIC_TEST_NOTEBOOK_ID` | optional: notebook run after publishing (`reference-notebooks/test-runner.ipynb`) |
| Secret | `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_SUBSCRIPTION_ID` | OIDC login; no client secret is stored. The deploy script also mints its Fabric API tokens from the GitHub OIDC token (`--token-from-github-oidc`) |

The test notebook must have a default lakehouse attached and be attached to the Environment it tests. Pytest is installed inline at the start of `test-runner`.

Add a federated credential to the app registration with subject `repo:<owner>/<repo>:environment:<name>` for
each environment (audience `api://AzureADTokenExchange`), and give the service principal the Contributor role on each Fabric workspace.

## Layout

```text
src/fabric_utils/     the package (autorun, patterns, lakehouse, direct_interface, nb_contract, utils;
                      see utils/readme.md for the utils helpers)
tests/unit/           unit tests (Spark-marked tests need a JVM)
tests/scripts/        tests for the delivery scripts
scripts/              build.ps1 (local wheel), setup.ps1 (dev setup),
                      build_tests_zip.py, changelog_section.py, deploy_environment.py, deploy_workspace.py and
                      manual_deploy.ps1 (manual deploy with the Fabric CLI), docs_tables.py (README and spec tables),
                      build_wiki.py (wiki pages),
                      spark-test.sh (WSL Spark runner)
.github/actions/      upload-to-onelake (composite action used by deploy.yml)
reference-notebooks/  setup, walkthroughs (core, metadata config, patterns, schema tools, lakehouse, notebook
                      contract, Key Vault, Direct interface, medallion, Python notebook)
                      and the in-Fabric test notebooks (test-setup, test-runner)
docs/                 home page of the wiki, glossary, concepts, maintenance, troubleshooting, delivery, result, verification
specs/                architecture, conventions, testing notes and the roadmap
.github/              CI, PR title, release-please, release and deploy (example) workflows
```

## Further reading

The [wiki](https://github.com/sjohansson/fabric-utils/wiki) has the pages in `docs/` and `specs/` with a sidebar.

- [docs/glossary.md](docs/glossary.md): terms used in the docs and the code
- [docs/concepts.md](docs/concepts.md): medallion layers, metadata columns and where each helper applies
- [docs/maintenance.md](docs/maintenance.md): Delta table maintenance
- [docs/troubleshooting.md](docs/troubleshooting.md): common errors and fixes
- [docs/delivery.md](docs/delivery.md): building, releasing and deploying the wheel
- [docs/result.md](docs/result.md): the `Result` envelope
- [docs/verification.md](docs/verification.md): what is tested, what has been verified in Fabric and what has not
- [Notebook contract readme](src/fabric_utils/nb_contract/readme.md) and [DIRECT interface readme](src/fabric_utils/direct_interface/readme.md)
- [utils readme](src/fabric_utils/utils/readme.md): every helper in the `utils` namespace, the Key Vault helpers and
  which overlapping helper to use
- [reference-notebooks/README.md](reference-notebooks/README.md): the supported example notebooks
- [CHANGELOG.md](CHANGELOG.md)
- [specs/architecture.md](specs/architecture.md), [specs/conventions.md](specs/conventions.md), [specs/testing.md](specs/testing.md)
- [specs/roadmap.md](specs/roadmap.md): known gaps and planned work
- [CONTRIBUTING.md](CONTRIBUTING.md) and [AGENTS.md](AGENTS.md) for contribution rules;
  [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) for community standards; [SECURITY.md](SECURITY.md) to report a vulnerability

# Testing

## Layout

```text
tests/
├── conftest.py            spark_session fixture, marker gating, Spark availability report
├── _fabric_test_runner.py in-notebook runner (pytest in-process, results to the lakehouse)
├── unit/test_<module>.py  one file per module; Spark-marked tests live beside non-Spark ones
└── scripts/               tests for the delivery scripts (deploy_environment, deploy_workspace, changelog_section)
```

## Markers

| Marker | Needs | Local behaviour | CI behaviour |
| --- | --- | --- | --- |
| (none) | nothing | runs everywhere (~5 s) | runs on 3.13 |
| `spark` | PySpark 4.1.1 + delta-spark 4.2.0 + Java 21 (Linux/WSL; Windows lacks winutils) | skipped with a reason line when unavailable | `FABRIC_UTILS_REQUIRE_SPARK=1` turns an unavailable JVM into a hard failure; the summary prints `<N> Spark-marked tests executed against a live session.` only when N > 0 Spark-marked tests ran their call phase, otherwise the reason none ran; a Java older than 17 counts as unavailable |
| `fabric` | real `notebookutils` | skipped | skipped (only the in-Fabric runner executes them) |

The `spark_session` fixture is session-scoped: `local[2]`, Delta extensions, temporary warehouse and Derby dirs, `spark.sql.ansi.enabled=false` and deletion vectors on (the Runtime 2.0 baseline), then `spark_settings.apply()`. Inside Fabric it yields the notebook's active session and never stops it.

## Running the Spark suite on Windows

Use WSL (Ubuntu) with JDK 21 and a Python 3.13 venv at `~/fu-venv` built from the lock (`UV_PROJECT_ENVIRONMENT=~/fu-venv uv sync --locked`); the `scripts/spark-test.sh` runner sets `JAVA_HOME` and execs pytest from that venv:

```sh
MSYS_NO_PATHCONV=1 wsl -d Ubuntu -- bash /mnt/c/<path-to-repo>/scripts/spark-test.sh tests/unit/test_patterns_hashing.py -q
```

Run specific files; the first run downloads Delta jars. The runner takes `flock` on `${FU_SPARK_LOCK:-/tmp/fabric-utils-spark.lock}`, so concurrent runs (several agents or terminals share one Derby metastore) queue instead of colliding; a waiting run is not hung. Never start two Spark runs at once yourself. Useful flags: `-q -p no:cacheprovider -o addopts=""`.

## Notable test files and patterns

- `tests/unit/test_patterns_hashing.py`, `test_patterns_transforms.py`, `test_spark_frames.py`, `test_utils_frames.py`: DataFrame transforms and hashing canonicalisation; `test_row_hash_pins_length_prefixed_input` (in `test_spark_frames.py`) pins the checksum input against `hashlib`.
- `tests/unit/test_conftest_guard.py`: proves `FABRIC_UTILS_REQUIRE_SPARK=1` fails Spark-marked tests instead of skipping them. `FABRIC_UTILS_SIMULATE_NO_SPARK=1` is a test-only switch that pretends the JVM is missing.
- `tests/unit/test_fabric_smoke.py`: `fabric`-marked smoke tests that run only in the in-Fabric runner (the runner does not deselect markers, so `tests/unit/` is picked up as is). They call the real `notebookutils` and a real lakehouse: runtime context keys, `get_lakehouse()`, `list_all_tables` through Spark and through the OneLake table API, storage and SQL tokens, `init()` settings and the Runtime 2.0 Delta defaults, and `OPTIMIZE ... FULL`, `VACUUM ... DRY RUN`, `REORG ... PURGE`, `create_psa_current_mlv` (both forms) and `refresh_mlv` in a scratch schema `fu_smoke_<hex>` that is dropped with `CASCADE`. They first passed in Fabric on 2026-12-19; [docs/verification.md](../docs/verification.md) records what has been verified there.
- `tests/unit/test_reference_notebooks.py`: parses every `reference-notebooks/*.ipynb` and checks imports, `utils`/`patterns`/`lakehouse`/`direct_interface`/`print_helpers` attributes and keyword arguments against the real API, so a renamed function breaks CI instead of the walkthrough.
- `tests/scripts/test_deploy_environment.py`, `test_delivery_contracts.py`: deploy script with a fake session and clock (OIDC token provider, proactive and 401 refresh) and workflow-contract assertions on the YAML.
- `tests/scripts/test_deploy_workspace.py`: the manual deploy script against a fake `fab` that models a workspace (exact command lines, order, idempotence, dry run, the staged Environment and notebook definitions). It cannot show that Fabric accepts them; `docs/verification.md` lists that as open.

## Strategy

- **Mock first.** Config parsing, spec grammars, SQL-text generation (assert the string passed to a `MagicMock().sql`), REST clients (`requests` mocked), token packing, retry policies and logging are all non-Spark tests.
- **Real Spark for semantics.** DataFrame transforms, hashing canonicalisation, Delta table probes, and maintenance commands run against the live session with small temporary tables.
- **Fabric-only table properties.** Open-source Delta rejects table properties it does not know, such as `delta.parquet.vorder.enabled` (`TablePolicy.gold()`). A Spark test that sets one turns on `spark.databricks.delta.allowArbitraryProperties.enabled` for its duration and unsets it afterwards (see `tests/unit/test_lakehouse_tables_spark.py`).
- **Walkthroughs that run.** `tests/unit/test_walkthrough_medallion_spark.py` executes the code cells of `walkthrough-medallion.ipynb` on the local session (with `inject` in place of `%run setup`, and without the exit cell), so the end-to-end example cannot drift from the library. `tests/unit/test_walkthrough_python.py` does the same for `walkthrough-python.ipynb` in a child process without a Spark session: with PySpark and Delta blocked, with only Delta blocked (PySpark installed and no Delta is what the Fabric Python kernel has), with neither blocked, and with the `# Fabric only:` cells against a fake `notebookutils`. It needs no JVM, so it also runs in the Python 3.12 job.
- **Every confirmed defect gets a named regression test** (for example `test_pack_access_token_exact_bytes` in `test_direct_interface_connection.py`, `test_first_value_as_json_concatenates_split_for_json_rows` in `test_direct_interface_utils.py`, `test_table_exists_uses_single_string_form` and the emptied-table probe in `test_spark_delta.py`, and the `REQUIRE_SPARK` guard in `test_conftest_guard.py`).
- **Spark-free import tests** spawn a subprocess with `sys.modules['pyspark'] = None` to prove the configuration layer imports without Spark.
- **No `pytest.raises(Exception)`**; assert the specific exception. No prints in tests either (ruff T20 is relaxed for `tests/` but keep output meaningful).

## In-Fabric runner

`tests/_fabric_test_runner.py` is executed by `reference-notebooks/test-runner.ipynb` after the deploy workflow uploads `fabric_utils_tests.zip` to OneLake. It runs pytest in-process against the installed wheel, reuses the notebook session, and writes JUnit XML and a summary to the lakehouse `Files/test-results/` area. `deploy_environment.py` reads `exitValue` from the Get Item Job Instance response and uses the `NotebookResultContract` to gate promotion; the notebook also raises when tests fail so the job status is Failed.

## Contributor notes

- **Spark-free import guarantee.** `test_module_import_is_spark_free` in `tests/unit/test_package_exports.py` starts a subprocess per module in `SPARK_FREE_MODULES`, imports it and asserts that none of `pyspark`, `delta`, `pyodbc`, `sqlalchemy` or `azure` ended up in `sys.modules`. To cover a new module, add its dotted name to `SPARK_FREE_MODULES`; if the test fails, move the offending import inside the function that needs it. Keep `__all__` sorted and equal to `_LAZY_ATTRS` (checked by `test_package_exports_match_lazy_attrs`).
- **Notebook check.** `tests/unit/test_reference_notebooks.py` runs on every notebook in `reference-notebooks/`. It checks imports, `utils`/`patterns`/`lakehouse`/`direct_interface`/`print_helpers` attributes and keyword arguments against the real signatures. Commented-out code (Fabric-only cells such as `# res = lakehouse.optimize_all_tables(...)`) is checked too, because the test also parses an uncommented variant of each cell. When you rename a parameter or function, fix the commented examples as well. Mark cells that need Fabric with a first-line `# Fabric only:` comment, and edit notebooks as JSON with a script (`json.dump(nb, f, indent=1, ensure_ascii=False)`, trailing newline, cleared outputs).
- **Doctests.** `tests/unit/test_doctests.py` runs `doctest.testmod` on the Spark-free modules that carry `Examples` sections (`utils.strings`, `utils.dates`, `utils.validation`, `metadata_conventions`, `result`, `lakehouse.tables`) and expects zero failures. Mark examples that need Spark with `# doctest: +SKIP`.
- **In-Fabric runner state.** The runner executes pytest in-process inside the notebook session, so imported modules persist between runs. The runner removes its extraction directory from `sys.path` and drops the test modules it loaded after each run, but if a run looks stale (old test names, old behaviour after a new wheel), restart the session.

## Coverage targets

CI publishes `pytest-cov` output. Review coverage for the touched package and behavior; Spark-dependent paths must be exercised in WSL or CI when they cannot run on Windows.

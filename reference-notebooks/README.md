# Reference notebooks

Notebooks that teach `fabric-utils` and notebooks the delivery pipeline runs. Import them into a Fabric workspace and
attach the Environment that holds the `fabric_utils` wheel, or let `scripts/deploy_workspace.py` import and attach
them all (see [docs/delivery.md](../docs/delivery.md)). `tests/unit/test_reference_notebooks.py` checks every code
cell (imports, attributes, keyword arguments, and commented-out code) against the real API.

Cells that need Fabric (a lakehouse, `notebookutils`, a vault) start with the comment `# Fabric only:`. All other
cells run on small `spark.createDataFrame` samples.

`walkthrough-python.ipynb` is the one **Python notebook** (no Spark). It carries the Python kernel in its metadata,
installs the wheel with `%pip` because that kernel cannot use an Environment, and asserts what it shows, so it also
serves as the check that the library runs there. `tests/unit/test_walkthrough_python.py` runs its cells in a process
without a Spark session, with and without PySpark installed.

## Tutorials

Every Spark notebook starts from the same bootstrap (`%run setup`). The notebooks are independent; the
order below is a suggested path from basics to a full run.

| Order | Notebook | Topic | Prerequisites |
| --- | --- | --- | --- |
| 1 | `walkthrough-core.ipynb` | `init`, `inject`, common imports, metadata conventions, `Result`, utilities | Environment attached |
| 2 | `walkthrough-metadata-config.ipynb` | `MetadataConfig`: naming and vocabulary, custom configs | Environment attached |
| 3 | `walkthrough-patterns.ipynb` | row hash, business and surrogate keys, `enrich`, `deduplicate`, watermarks, `flatten_json`, appends and merges | Environment attached; `enrich_raw` cell needs CSV files under `Files/raw/orders/` |
| 4 | `walkthrough-schema-tools.ipynb` | `compare_schemas`, `validate_schema`, `schema_check`, a schema gate | Environment attached |
| 5 | `walkthrough-lakehouse.ipynb` | lakehouse discovery, creating tables with a `TablePolicy`, single-table and workspace-wide Delta maintenance | Environment attached; default lakehouse with Delta tables |
| 6 | `walkthrough-notebook-contract.ipynb` | row counts, run timer, the pipeline exit contract | Environment attached |
| 7 | `walkthrough-keyvault.ipynb` | `get_secret`, `try_get_secret`, service principal, `SecretStr` | Environment attached; a Key Vault and read permission on its secrets |
| 8 | `walkthrough-direct-interface.ipynb` | the DIRECT orchestration database client: register a parent batch, a child batch and two modules, list what is expected to run next, run it and close it | Environment attached; DIRECT database and a Variable Library named `variables` with the `direct_control_*` entries; `scripts/manual_deploy_direct.ps1` creates both (see Key Vault above for the client secret of a service principal) |
| 9 | `walkthrough-medallion.ipynb` | one load from bronze to gold with library calls only: `ensure_table_for`, `append`, `WatermarkStore`, `scd2_merge`, `scd1_upsert`, the exit contract | Environment attached; default schema-enabled lakehouse for the `# Fabric only:` cells |
| 10 | `walkthrough-python.ipynb` | the library in a Python notebook, without Spark: `%pip install`, the import check, `inject()` without `init()`, naming, `Result`, utilities, the exit contract, table names, the lakehouse catalog, and what needs Spark | Python kernel 3.12; the wheel in the notebook's built-in resources or in `Files/python` of the default lakehouse (`scripts/deploy_workspace.py` and `scripts/manual_deploy.ps1` upload it there); a default schema-enabled lakehouse for the catalog cells; the DIRECT database only with `RUN_DIRECT = True` |

## Delivery notebooks

Not tutorials. Do not edit them unless you change the delivery process.

| Notebook | Used by |
| --- | --- |
| `setup.ipynb` | every other notebook, through `%run setup` (loads the library, applies Spark settings, injects the helpers) |
| `test-setup.ipynb` | `test-runner.ipynb`, through `%run test-setup` (extracts `fabric_utils_tests.zip` and imports the runner) |
| `test-runner.ipynb` | the deploy workflow, which runs it after each Environment publish to run the test suite inside Fabric |

## Editing notebooks

Notebooks are JSON. Change them with a script that loads the file with `json`, edits `cell['source']` and writes it
back with `json.dump(nb, f, indent=1, ensure_ascii=False)` plus a trailing newline. Give new cells fresh ids and leave
`outputs` empty. Run `python -m pytest tests/unit/test_reference_notebooks.py` afterwards, and
`tests/unit/test_walkthrough_python.py` after a change to the Python notebook.

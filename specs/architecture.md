# Architecture

## Purpose

`fabric_utils` provides shared helpers for Microsoft Fabric notebooks: metadata conventions, canonical DataFrame hashing, transformations, lakehouse catalog and maintenance operations, a notebook-to-pipeline result contract, and a Direct Control SQL client.

Target platform: **Fabric Runtime 2.0** (Apache Spark 4.1.1, Delta Lake 4.2, Python 3.13, Java 21). Local development uses the same Python 3.13. The Spark-free core (`requires-python >= 3.12`) also installs with `%pip` in Fabric Python notebooks, whose default kernel is Python 3.12.

## Deployment model

```text
release PR merged ──► tag vX.Y.Z ──► release.yml ──► wheel (GitHub Release)
                                      │
                                      ▼
                            deploy.yml (dev → test → prod; example, off by default)
                                      │
                                      ▼
                            Fabric Environment item
                                      │
                                      ▼
                 Notebook: from fabric_utils.autorun import init, inject
```

The wheel is installed in a Fabric Environment. The in-Fabric test runner receives `fabric_utils_tests.zip` separately because tests are not part of the wheel.

## Package layout

```text
/src/fabric_utils/
├── __init__.py             Spark-free root; lazy subpackage access; __version__
├── py.typed                PEP 561 marker: type checkers use the annotations
├── autorun.py              init() / inject() and the supported feature registry
├── common_imports.py       Notebook imports (F, T, W, DeltaTable, ...)
├── metadata_conventions.py MetadataConfig and naming/hash conventions
├── result.py               Result[T] failure envelope
├── spark_settings.py       Settings relative to the Runtime 2.0 baseline
├── nb_contract/            NotebookResultContract, COUNTS, RunTimer
├── patterns/               hashing, DataFrame transforms, Delta writes and merges, watermark stores, change data feed
├── lakehouse/              catalog discovery, table provisioning (tables.py) and Delta maintenance
├── direct_interface/       Direct Control config, auth, retries and procedures
└── utils/                  dates, strings, validation, print, schema helpers,
                            Delta probes/views and Key Vault
```

## Dependency direction

```text
autorun ──► supported packages (never imported by another package)
patterns ──► metadata_conventions, result, nb_contract (COUNTS), lakehouse.catalog, lakehouse.tables, utils._retry, utils._spark
lakehouse ──► metadata_conventions, result, utils._notebookutils_stub, utils._spark, utils.schema_validate (inside ensure_table_for)
utils ──► metadata_conventions, result, lakehouse.catalog (identifier and path helpers)
nb_contract ──► utils.dates, utils.print, utils._notebookutils_stub
direct_interface ──► result, utils.keyvault, utils._fabric_credential, utils._notebookutils_stub
```

`patterns.watermark.DirectWatermarkStore` takes a `DirectOrchestrator` as an argument and names it only for type
checking, so `patterns` does not import `direct_interface`.

No package imports `autorun`. The root package and package initializers stay Spark-free; Spark-dependent imports happen inside functions or lazy loaders.

## Dependency policy

`pyspark` and `delta-spark` are the `spark` extra only, pinned to Runtime 2.0, because the Fabric image already provides them. The core dependencies stay minimal and each one has a named consumer (comments beside each entry in `pyproject.toml`): `azure-identity` for Direct and Key Vault credentials, `pandas` and `python-dateutil` for the `common_imports` re-exports, `pyodbc` and `sqlalchemy` for Direct connections and pooling, and `requests` for the OneLake table API fallback. Most are imported lazily, so `import fabric_utils` stays cheap. They stay core, not extras, so a notebook that opts into `direct_interface` or `lakehouse` works without extra Environment steps; the Environment resolves them from PyPI at publish time. A version floor matches the minimum that PySpark 4.1 or the Runtime 2.0 image requires; raise it only for a feature or fix the library needs. Optional integrations are extras (Key Vault secrets).

Image check, 2026-11-14: the Runtime 2.0 Python inventory ([`Fabric-Python313-CPU.yml`](https://github.com/microsoft/synapse-spark-runtime/blob/main/Fabric/Runtime%202.0%20(Spark%204.1)/Fabric-Python313-CPU.yml) in `microsoft/synapse-spark-runtime`, last changed 2026-11-12) ships every core dependency at or above its floor, and the `keyvault` extra too:

| Package | Floor | In the Runtime 2.0 image |
| --- | --- | --- |
| `azure-identity` | 1.17 | 1.25.3 (pip) |
| `pandas` | 2.2.1 | 2.3.3 (conda) |
| `pyodbc` | 5.0 | 5.3.0 (conda) |
| `python-dateutil` | 2.8 | 2.9.0.post0 (conda) |
| `requests` | 2.31 | 2.34.2 (conda) |
| `sqlalchemy` | 2.0 | 2.0.51 (conda) |
| `azure-keyvault-secrets` (`keyvault` extra) | 4.8 | 4.11.0 (pip) |

So a publish normally resolves nothing new from PyPI. The ODBC driver that `pyodbc` loads is not in this inventory and still needs a check in a notebook (`pyodbc.drivers()`). A workspace with outbound access protection cannot reach PyPI at publish time; `docs/delivery.md` describes the offline install. Repeat the check when Microsoft publishes a new Runtime 2.0 inventory or a new runtime.

Development and CI test against the image versions in this table, not the newest releases: `tool.uv.constraint-dependencies` in `pyproject.toml` pins each one in `uv.lock`. The pins do not reach the wheel, which keeps the floors. Update them together with this table. The `pandas` floor is 2.2.1 because 2.2.0 emits a `DeprecationWarning` on import when `pyarrow` is absent.

## Notebook bootstrap

```python
from fabric_utils.autorun import init, inject
init(spark=spark)
manifest = inject(globals(), include={'patterns', 'lakehouse', 'direct_interface'})
```

The default features are `common`, `metadata`, `print_helpers`, `utils` and `contract`. Optional features are `patterns`, `lakehouse`, `direct_interface` and `keyvault`. `inject` binds selected modules and symbols, starts `RUN_TIMER`, resets `COUNTS`, and returns an `InjectManifest` bound as `INJECTED`.

## Direct Control interface

`direct_interface` connects to the orchestration SQL database over pyodbc using Entra access tokens (`SQL_COPT_SS_ACCESS_TOKEN`). Configuration comes from the Fabric Variable Library with environment-variable fallback. Connections are autocommit, because DIRECT's procedures manage their own transactions, and use login and statement timeouts with bounded retries for transient connection failures; `FOR JSON` result chunks are concatenated before parsing, and a missing success indicator is a failure.

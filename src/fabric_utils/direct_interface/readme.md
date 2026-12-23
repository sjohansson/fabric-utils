# Direct Interface

`fabric_utils.direct_interface` provides SQL orchestration for [DIRECT](https://github.com/data-engine-thinking/DIRECT). It calls the DIRECT orchestration database (an Azure SQL / Fabric SQL database) from Fabric notebooks over `pyodbc` + SQLAlchemy 2.x with Entra ID token authentication.

- **`DirectDatabaseClient`** — executes T-SQL and returns every result set (`DirectQueryResult`). Powers `run_direct_call` / `run_direct_query`.
- **`DirectOrchestrator`** — facade over the `omd` stored procedures (batch, module and event-log mixins). Every call returns a `Result`.
- **`DirectEngineFactory`** — process-wide cache of pooled SQLAlchemy engines keyed by every engine-shaping setting (server, database, auth mode, client and tenant id, authority host, interactive flag, timeouts, and retry attempts).
- **`Config`** — resolves settings from the Fabric Variable Library with environment-variable fallback; `Config.reconfigure(...)` swaps settings and rebuilds engines.
- **`DirectProcedure`**, **`RetryPolicy`**, **`is_transient_error`** — building blocks for custom procedures and retry behavior.

## What is DIRECT, and do I need it?

DIRECT is a metadata-driven orchestration framework that keeps its state in a SQL database. Use this package if your team already runs a DIRECT database and you want notebooks to report to it. If you do not use DIRECT, you do not need this package; the rest of the library works without it.

Five terms:

- A **batch** groups work that runs together, for example a nightly load.
- A **module** is one unit of work, for example one notebook.
- An **instance** is one run of a batch or a module. Each run gets its own instance id.
- The **event log** records what happened during a run.
- A **load window** is the range of source data an incremental load reads in one run.

Lifecycle of one run, with the `DirectOrchestrator` method for each step:

1. `create_batch_instance(batch_code)` starts a batch run and returns `metadata['BatchInstanceId']`.
2. `batch_evaluation(batch_instance_id)` asks DIRECT whether the batch may proceed. Check `metadata['can_proceed']`.
3. `create_module_instance(module_code, batch_instance_id)` starts a module run and returns `metadata['ModuleInstanceId']`.
4. `module_evaluation(module_instance_id)` asks whether the module may proceed. Check `metadata['can_proceed']`.
5. Do the work (and call `log_event` for anything worth recording).
6. `update_module_instance(module_instance_id, 'Success', ...)` records the outcome and row counts (use `'Failure'` on error).
7. `end_batch_instance(batch_instance_id, 'Success')` closes the batch. Always close it: an instance left `Executing` makes every later run of that batch `Abort`.

## Setup checklist

1. Deploy the DIRECT database (version 2.2.5) and register your batch and modules with `register_batch` and `register_module` (see [Registering batches and modules](#registering-batches-and-modules)). DIRECT also registers unknown codes itself, but only with default attributes (see [DIRECT compatibility](#direct-compatibility)).
2. Create a Fabric **Variable Library** item named `variables` (or set `direct_control_variable_library` to another name) with the exact variable names `direct_control_server` and `direct_control_database`. Add `direct_control_auth_mode` and the other `direct_control_*` names from the table below only when you need them.
3. Give the identity that runs the notebook (the workspace identity or the user) access to the database, with permission to execute the `omd` procedures.
4. Make sure the ODBC Driver 18 for SQL Server is installed (`ODBC Driver 18 for SQL Server` is the driver name the package requests). Check with `import pyodbc; pyodbc.drivers()` in a notebook: the driver is not part of the published Runtime 2.0 package list.
5. For a service principal, set `direct_control_auth_mode` to `service_principal`, set the client and tenant ids, and set `key_vault_name` to the vault that holds the secret `direct-control-client-secret`.
6. Smoke test from a notebook: `run_direct_query('SELECT 1')`. A result with no error means the configuration, the token and the network path all work.

## Usage

```python
# In the workspace setup notebook
from fabric_utils.autorun import init, inject

init(spark=spark)
inject(globals(), include={'direct_interface'})

orchestrator = DirectOrchestrator()
created = orchestrator.create_batch_instance('DAILY_LOAD')
if not created:
    raise RuntimeError(created.error_message)
batch_id = created.metadata['BatchInstanceId']

# Result.success only says the evaluation ran; DIRECT also succeeds when it decides Abort or Cancel
evaluated = orchestrator.batch_evaluation(batch_id)
if not evaluated.metadata['can_proceed']:
    raise RuntimeError(evaluated.metadata['InternalProcessingStatusCode'])

# Hold one pooled connection for a burst of calls
with DirectDatabaseClient() as client:
    rows = client.execute('SELECT TOP 10 * FROM omd.BATCH')
    payload = client.execute_json('SELECT BATCH_ID, BATCH_CODE FROM omd.BATCH FOR JSON PATH')
```

After `%run setup` the following are available in notebook globals: `DirectOrchestrator`, `DirectDatabaseClient`, `run_direct_call`, `run_direct_query` and the `direct_interface` module itself.

### Registering batches and modules

```python
orchestrator.register_batch('DAILY_LOAD', batch_type='Notebook', batch_description='Nightly load')
orchestrator.register_module(
    'LOAD_CUSTOMERS', 'STG', module_type='Notebook', module_target_data_object='[dbo].[customers]'
)
orchestrator.add_module_to_batch('LOAD_CUSTOMERS', 'DAILY_LOAD', sequence=10)
```

Each call returns a `Result`; the id is in `metadata['BatchId']` or `metadata['ModuleId']`. Calling again with the same code updates the attributes, with three rules that come from DIRECT:

- The active indicator is only used when the batch or module is new.
- An update replaces every other attribute, so pass them all: a module argument you leave out resets to its default.
- An existing batch is left unchanged, and the call still succeeds, when `batch_type` or `batch_description` is `None`.

## Configuration

Every setting is looked up in this order:

1. Overrides passed to `Config.reconfigure(**overrides)`
2. The **Fabric Variable Library** named by `direct_control_variable_library` (env `DIRECT_CONTROL_VARIABLE_LIBRARY`, default `variables`)
3. **Environment variables** (same names, upper-cased)
4. **Key Vault** — only for the service-principal client secret (`direct-control-client-secret` in the vault named by `key_vault_name`)

| Setting | Env var | Default | Notes |
| --- | --- | --- | --- |
| `direct_control_server` | `DIRECT_CONTROL_SERVER` | required | `host.database.windows.net` or Fabric SQL endpoint |
| `direct_control_database` | `DIRECT_CONTROL_DATABASE` | required | |
| `direct_control_auth_mode` | `DIRECT_CONTROL_AUTH_MODE` | `default` | `default`, `service_principal` |
| `direct_control_client_id` / `direct_control_tenant_id` | `DIRECT_CONTROL_CLIENT_ID` / `DIRECT_CONTROL_TENANT_ID` | — | required for `service_principal` |
| `direct_control_client_secret` | `DIRECT_CONTROL_CLIENT_SECRET` | Key Vault | never cached on `Config`; lives only inside the credential |
| `direct_control_authority_host` | `DIRECT_CONTROL_AUTHORITY_HOST` | — | sovereign clouds |
| `direct_control_login_timeout` | `DIRECT_CONTROL_LOGIN_TIMEOUT` | `30` | seconds, `pyodbc.connect(timeout=...)` |
| `direct_control_query_timeout` | `DIRECT_CONTROL_QUERY_TIMEOUT` | `300` | seconds, `connection.timeout`; `0` disables |
| `direct_control_retry_attempts` | `DIRECT_CONTROL_RETRY_ATTEMPTS` | `3` | total attempts for transient errors |
| `direct_control_allow_interactive` | `DIRECT_CONTROL_ALLOW_INTERACTIVE` | `false` | allow `DefaultAzureCredential` browser login (local dev only) |
| `direct_control_variable_library` | `DIRECT_CONTROL_VARIABLE_LIBRARY` | `variables` | Variable Library name |
| `key_vault_name` | `KEY_VAULT_NAME` | — | vault holding `direct-control-client-secret` |

### Authentication modes

- `default` — `FabricFirstCredential`: obtains the SQL token through `notebookutils.credentials.getToken('https://database.windows.net/')` (workspace identity or the notebook user) and falls back to `DefaultAzureCredential` outside Fabric. Interactive browser login is excluded unless `direct_control_allow_interactive` is set, so a headless Spark driver can never block on a browser prompt. The Fabric path is only disabled permanently when `notebookutils` is definitively absent; transient token failures fall back for that call and are retried next time. Tokens are cached per audience and refreshed 5 minutes before expiry.
- `service_principal` — `ClientSecretCredential` with the secret resolved from env/Key Vault at engine-build time.

Tokens are handed to the ODBC driver through the `SQL_COPT_SS_ACCESS_TOKEN` (1256) pre-connect attribute as an `ACCESSTOKEN` struct (4-byte little-endian length + UTF-16-LE bytes). The connection string deliberately contains no `Authentication`, `UID` or `PWD` keywords, as required by the driver when an access token is supplied.

## DIRECT compatibility

The procedure wrappers target DIRECT 2.2.5. Three properties of that database shape how this package uses it:

- **Connections are autocommit.** DIRECT's procedures manage their own transactions, and three wrappers end in `IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION` to clean up after a failure branch that leaves one open. Under the driver's default implicit transaction that rollback undoes the call's own work and fails with error 266, so an `engine` passed to `DirectDatabaseClient` must be autocommit too. A statement passed to `execute` that writes is therefore committed as it runs: use `BEGIN TRANSACTION` in the statement to make several writes atomic.
- **The default collation is case-sensitive** (`SQL_Latin1_General_CP1_CS_AS`). Object names, column names and event codes must match exactly: `omd.BATCH`, not `omd.Batch`; `Success`, not `success`.
- **Unknown codes are registered automatically.** `AUTO_REGISTER_BATCHES` and `AUTO_REGISTER_MODULES` are `Y` by default, so a mistyped code in `create_batch_instance` or `create_module_instance` creates a new batch or module instead of failing. An auto-registered module lands in area `MAINT` without an executable, source or target. Register with `register_batch` and `register_module` to set the attributes, and set both settings to `N` in `omd_metadata.FRAMEWORK_METADATA` to reject unknown codes. Before DIRECT 2.2.5 module auto-registration does not work, and an unknown module code always fails.

## Timeouts, retries and idempotency

- **Connection establishment** is always retried (bounded by `direct_control_retry_attempts`, exponential backoff with jitter) on transient SQLSTATEs `08001`, `08S01`, `HYT00`, `HYT01` and SQL Server error numbers 40613, 40197, 40501, 49918, 49919, 49920, 10928, 10929, 4060, 233, 64.
- **Statements are not retried by default.** Once a statement has started executing it is only re-run when the caller opts in (`execute(..., retryable=True)` or `DirectProcedure(retryable=True)`), which should only be done for procedures documented as idempotent. The built-in `omd` procedures are *not* marked retryable.
- **Why no built-in procedure is marked retryable.** Re-running a statement whose response was lost can do the work twice. For example, if the reply to `CreateBatchInstance` is lost and you call it again, DIRECT has already created the first instance and now creates a second. The first stays `Executing` with nobody to close it, so every later run of that batch gets `Abort`. If a call times out, look at the batch's state in the database before you repeat it, and close any stray instance with `end_batch_instance`.
- `DirectProcedure.timeout` / `execute(..., timeout=)` override the statement timeout per call.
- Pool health is handled by `pool_pre_ping` and the retry policy.

## Lifetimes

- **Configuration is read once per process.** The first call reads the settings and `Config` keeps them. Changing a Variable Library value or an environment variable afterwards has no effect until you call `Config.reconfigure()`.
- **Engines are cached by the settings key** (server, database, auth mode, client and tenant id, authority host, interactive flag, timeouts and retry attempts). Equal settings share one engine and one pool.
- **A service-principal secret is read when the engine is built**, and then lives only inside the credential. After you rotate the secret, call `Config.reconfigure()` (re-reads settings and disposes cached engines) or `DirectEngineFactory.reset()` (disposes engines); the next client builds an engine with the new secret.
- **`pool_pre_ping`** tests a pooled connection before it is handed out, so a connection the server or network dropped is replaced instead of failing your call. **`pool_recycle=2700`** closes any connection older than 45 minutes, so long-lived connections are replaced before they are likely to be cut.

## Result handling

- Large `FOR JSON` documents arrive from SQL Server split across multiple ~2033-character rows; `DirectQueryResult.first_value_as_json()` concatenates all rows before parsing.
- `DirectOrchestrator` treats a missing or empty success indicator as failure. Construct `DirectProcedure(..., success_field=None)` for procedures that have no indicator.
- The statement label (or the first 60 characters of the query) and exception text are logged; parameter values are not. Pass `label=` and use parameters rather than literals for sensitive values.

## Engine lifecycle

`DirectEngineFactory.shared()` returns one cached factory (and therefore one pool) per every setting that shapes the engine: server, database, auth mode, client and tenant id, authority host, interactive flag, timeouts, and retry attempts. `DirectDatabaseClient()` and `DirectOrchestrator()` reuse it, so constructing many clients does not create many pools.

- `factory.dispose()` — dispose one engine, drop it from the cache and close the factory. `get_engine()` on a disposed factory raises `RuntimeError`; call `DirectEngineFactory.shared()` for a fresh one. Leaving a `with DirectEngineFactory(...)` block also closes it.
- `DirectEngineFactory.reset()` — dispose everything
- `Config.reconfigure(direct_control_database='Other')` — reset config, apply overrides and dispose cached engines so the next client builds a fresh one

## Event type codes for `log_event`

`log_event` takes an `event_type_code` from the DIRECT table `omd_metadata.EVENT_TYPE`:

| Code | Meaning |
| --- | --- |
| `1` | Infrastructure error |
| `2` | Process error or system generated event (the default) |
| `3` | Custom exception handling (error bitmaps) |

There is no informational type. For progress messages use the default `'2'` and put a clear prefix in `event_detail`; reserve `'1'` for real infrastructure failures and `'3'` for events that carry an `error_bitmap`.

## Architecture

```text
direct_interface/
├── __init__.py              # Lazy-loaded public API (no pyodbc/sqlalchemy/azure import at package import)
├── config.py                # Config: Variable Library / env / Key Vault resolution, reconfigure()
├── connection.py            # DirectEngineFactory, ACCESSTOKEN packing, token-based pyodbc creator
├── retry.py                 # RetryPolicy, is_transient_error, retry_call
├── utils.py                 # DirectDatabaseClient, DirectQueryResult, run_direct_call/query
├── orchestrator.py          # DirectOrchestrator facade
├── procedure_models.py      # DirectProcedure + shared ProcedureInvoker protocol
├── batch_procedures.py      # omd batch stored procedures
├── module_procedures.py     # omd module stored procedures
└── event_log_procedures.py  # omd event-log stored procedure
```

Heavy dependencies (`pyodbc`, `sqlalchemy`, `azure-identity`) are imported lazily so that `Config`, `DirectProcedure` and `RetryPolicy` can be used (and tested) without a database driver. Target runtime is Microsoft Fabric Runtime 2.0 (SQLAlchemy >= 2.0, pyodbc >= 5).

# Result: the failure envelope

Most functions in fabric-utils that can fail do not raise an exception. They return a `Result`. This page explains
why, what is inside one, and how to use it in a notebook.

Source: `src/fabric_utils/result.py`. `Result` is Spark-free: `from fabric_utils.result import Result` does not
import PySpark.

## Why `Result` and not exceptions

A notebook that runs inside a pipeline has two bad outcomes. It can crash with a long traceback that a pipeline
operator cannot read. Or it can swallow the error and report success.

A `Result` makes the outcome a value you can inspect. You decide where a failure stops the run. The same shape is
used by maintenance, the DIRECT client and the helpers in `utils`, so you learn it once.

## The fields

| Field | Type | Meaning |
| --- | --- | --- |
| `success` | `bool` | `True` when the operation worked. Defaults to `True`. |
| `data` | `T \| None` | The payload. For example the SQL statement that ran, or a `TableHealth` object. |
| `error_message` | `str \| None` | A short reason, set when `success` is `False`. |
| `metadata` | `dict` | Extra facts about the call (operation name, row metrics, ids). |
| `messages` | `list[str]` | Free-text notes added with `add_message()`. |
| `exception` | `Exception \| None` | The original exception, when one was caught. |
| `duration_ms` | `float \| None` | Elapsed time. Set by `Result.wrap`, `wrap_async` and `wrap_spark_action`. |

Build one yourself with `Result.ok(data)`, `Result.failed('reason')` or `Result.from_exception(exc)`.

## Checking a result

A `Result` is truthy when `success` is `True`. This is the everyday check:

```python
from fabric_utils.result import Result

res = Result.ok(42)
if not res:
    print(res.error_message)

bad = Result.failed('disk full')
print(bool(bad))          # False
print(bad.error_message)  # disk full
```

### Get the data or raise

`unwrap()` returns `data` when the result succeeded. On failure it raises. `raise_for_error()` does the same thing;
`unwrap()` is an alias.

What it raises: the stored `exception` if there is one, otherwise `RuntimeError(error_message)`.

```python
Result.ok(42).unwrap()                      # 42
Result.failed('disk full').unwrap()         # RuntimeError: disk full
```

`unwrap_or(default)` returns `default` when the result failed or when `data` is `None`:

```python
Result.failed('x').unwrap_or(0)   # 0
```

### Transform and chain

`map(func)` applies `func` to `data` if the result succeeded. A failed result passes through unchanged. If `func`
itself raises, the exception is not caught.

`and_then(func)` calls `func(data)`, which must return a `Result`. A failed result skips the call.

```python
res = Result.ok('7').map(int).and_then(lambda n: Result.ok(n * 2) if n > 0 else Result.failed('not positive'))
print(res.data)  # 14
```

### Turn code that raises into a `Result`

`Result.wrap(func, *args, **kwargs)` calls `func`. If it raises, you get a failed `Result` that holds the exception.
If `func` returns a `Result`, that one is used. Anything else becomes `Result.ok(value)`. `duration_ms` is filled in.

```python
res = Result.wrap(int, 'abc')
print(res.success)        # False
print(type(res.exception))  # <class 'ValueError'>
```

`await Result.wrap_async(coro_func, ...)` does the same for async functions.

### Spark actions

`Result.wrap_spark_action(df, action=...)` runs one Spark action and records the DataFrame schema in
`metadata['spark_schema']` (and, with `capture_plan=True`, the formatted plan in `metadata['spark_plan']`). `df` can
be a DataFrame or a function that builds one.

```python
res = Result.wrap_spark_action(lambda: spark.range(10), action=lambda df: df.count(), action_name='count')
print(res.data)                   # 10
print(res.metadata['spark_action'])  # count
```

Schema capture reads metadata that is already on the DataFrame. It does not start an extra Spark job.

## What "success" means per API

`success` always answers one narrow question. Read this table before you rely on it.

| API | `success=True` means | What else to check |
| --- | --- | --- |
| Per-table maintenance (`optimize_table`, `vacuum_table`, ...) | The Spark statement ran without error. | `res.data` is the statement; `res.metadata['rows']` holds the metrics. |
| Workspace-wide maintenance (`optimize_all_tables`, `vacuum_all_tables`, `drop_tables_by_pattern`) | The run happened. Individual tables may still have failed, unless you pass `strict=True`: then any table error makes the `Result` failed, with the bulk result still in `res.data`. | Without `strict`: `res.data.has_errors` and `res.data.errors`. |
| DIRECT `batch_evaluation`, `module_evaluation` | The evaluation procedure ran. DIRECT also succeeds when it decides `Abort` or `Cancel`. | `res.metadata['can_proceed']`. |
| Other DIRECT calls | The stored procedure ran and returned a success indicator. | `res.metadata` for returned ids. |

Workspace-wide example:

```python
from fabric_utils.lakehouse import optimize_all_tables

res = optimize_all_tables(dry_run=False)
if not res:
    raise RuntimeError(res.error_message)       # the run could not start
if res.data.has_errors:                          # the run started but some tables failed
    raise RuntimeError(res.data.render())
```

With `strict=True` the second check is not needed. A failed `Result` carries `res.data` when the run started:

```python
res = optimize_all_tables(dry_run=False, strict=True)
if not res:
    raise RuntimeError(res.data.render() if res.data else res.error_message)
```

DIRECT example:

```python
evaluated = orchestrator.batch_evaluation(batch_id)
if not evaluated.metadata['can_proceed']:
    raise RuntimeError(evaluated.metadata['InternalProcessingStatusCode'])
```

## At the notebook boundary

A pipeline cannot read a Python object. It reads the notebook's exit value. fabric-utils defines
`NotebookResultContract` (package `fabric_utils.nb_contract`) for that: `success`, `counts` (input, inserted,
updated, deleted, discarded, rejected), `error`, `run` timing and an `extras` dictionary.

A `Result` does not convert to the contract by itself. You map it:

| `Result` | `NotebookResultContract` |
| --- | --- |
| `res.success` | `success` |
| `res.error_message` | `error` (the contract truncates long text) |
| `res.metadata`, `res.duration_ms` | `extras`, if you want them in the pipeline output |

```python
from fabric_utils.nb_contract import NotebookResultContract

res = optimize_all_tables(dry_run=False)
failed = (not res) or res.data.has_errors

if failed:
    error = res.error_message or res.data.render()
    contract = NotebookResultContract.fail(error)
else:
    contract = NotebookResultContract.ok()

contract.exit_base64()   # last line of the notebook
```

Two rules for the exit:

- Call `exit_base64()` last and not inside `try/except`. Microsoft documents that `notebookutils.notebook.exit` must not
  be wrapped in `try/except`
  (<https://learn.microsoft.com/fabric/data-engineering/notebookutils/notebookutils-notebook-run>).
- If you let an exception escape instead, the notebook shows as failed in the pipeline. If you exit with
  `success: false` the notebook itself shows as Succeeded, because it did exit normally. Check the contract in the
  pipeline if you need to stop on it.

See `src/fabric_utils/nb_contract/readme.md` for the contract fields in full.

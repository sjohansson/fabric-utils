# NotebookResultContract

`NotebookResultContract` packages notebook run metadata (success flag, row counts, timing, and extras) into a compact JSON payload that is Base64 encoded and returned via `notebookutils.notebook.exit(exitValue)`. Pipelines can decode the payload to make routing, logging, and monitoring decisions.

## Notebook usage

Most notebooks `%run setup` to import `RunTimer`, `NotebookRowCounts`, `COUNTS`, and `NotebookResultContract`. The typical pattern is:

```python
# After %run setup, these are available in globals:
# NotebookResultContract, COUNTS, RUN_TIMER, NotebookRowCounts, RunTimer, now_utc

FAIL_ACTIVITY_ON_ERROR = True
failure = None
try:
    # --- do some work ---
    COUNTS.update(inserted=42, rejected=1)
    contract = NotebookResultContract.ok(
        counts=COUNTS,  # optional, defaults to shared COUNTS
        start_utc=RUN_TIMER.started_utc,
        extras={'targetTable': 'dbo.FactsSales'},
        pretty_print=True,  # print JSON before exit
    )
except Exception as exc:
    failure = exc
    contract = NotebookResultContract.fail(
        exc,
        counts=COUNTS,
        start_utc=RUN_TIMER.started_utc,
        extras={'stage': 'load'},
        include_trace=False,
        pretty_print=True,
    )

# Keep both operations at notebook top level, outside the try/except.
if failure is not None and FAIL_ACTIVITY_ON_ERROR:
    raise failure
contract.exit_base64()
```

| You want | Do | Pipeline sees |
| --- | --- | --- |
| The activity to fail and retry | Raise the saved exception at top level | Activity status Failed, no exit value |
| A controlled business failure the pipeline branches on | Exit with `NotebookResultContract.fail(...).exit_base64()` | Activity Succeeded, exit value with `success: false` |
| Success | Exit with `NotebookResultContract.ok().exit_base64()` | Activity Succeeded, exit value with `success: true` |

### Pretty-print options

- Pass `pretty_print=True` to `.ok()`, `.fail()`, or the constructor to print formatted JSON before exiting.
- Override per call with `.exit_base64(pretty_print=False)` if needed.
- Set `FABRIC_UTILS_PRETTY_JSON=1` to enable printing when no explicit flag is supplied.
- Use `.inspect_json(print_to_console=True)` to inspect the payload without exiting a notebook.

### Convenience constructors

```python
# Explicit counts and timing
counts = NotebookRowCounts(inserted=120, updated=3)
NotebookResultContract.ok(
    counts=counts,
    start_utc=RUN_TIMER.started_utc,
    extras={'targetTable': 'dbo.Facts'},
).exit_base64()

# Minimal — uses shared COUNTS and module-level run start
NotebookResultContract.ok().exit_base64()
```

### Row counts

The six counts say what happened to the rows a notebook read. All are whole numbers of at least 0. The same names
exist as `ROWS_*` columns in the DIRECT logging tables, so a notebook can pass the same numbers to both.

| Count | Meaning | DIRECT column | Delta MERGE `operationMetrics` key |
| --- | --- | --- | --- |
| `input` | Rows read from the source | `ROWS_INPUT` | `numSourceRows` |
| `inserted` | New rows written to the target | `ROWS_INSERTED` | `numTargetRowsInserted` |
| `updated` | Existing target rows changed | `ROWS_UPDATED` | `numTargetRowsUpdated` |
| `deleted` | Target rows removed | `ROWS_DELETED` | `numTargetRowsDeleted` |
| `discarded` | Rows read but deliberately not processed (filtered out, existing rows skipped) | `ROWS_DISCARDED` | none |
| `rejected` | Rows that failed validation or processing | `ROWS_REJECTED` | none |

Worked example. After a MERGE, read the metrics of the last Delta operation and copy them into `COUNTS`:

```python
metrics = (
    DeltaTable.forName(spark, 'dbo.sales').history(1).select('operationMetrics').first()['operationMetrics']
)  # values are strings, so convert them
inserted = int(metrics['numTargetRowsInserted'])
updated = int(metrics['numTargetRowsUpdated'])
deleted = int(metrics['numTargetRowsDeleted'])
input_rows = int(metrics['numSourceRows'])
COUNTS.update(input=input_rows, inserted=inserted, updated=updated, deleted=deleted)
# rows read but not applied: neither merged nor rejected
COUNTS.discarded = max(input_rows - inserted - updated - deleted - COUNTS.rejected, 0)
```

With `numSourceRows=100`, `numTargetRowsInserted=60`, `numTargetRowsUpdated=30` and `numTargetRowsDeleted=0`, the
contract reports `input=100, inserted=60, updated=30, deleted=0, discarded=10, rejected=0`. `discarded` and
`rejected` have no Delta metric: your notebook decides what they mean and sets them.

### COUNTS proxy

`COUNTS` is a lightweight proxy to the module-level shared `NotebookRowCounts` instance. It supports:

- Direct attribute assignment: `COUNTS.inserted = 42`
- Batch update: `COUNTS.update(input=100, inserted=95, rejected=5)`
- Reset: `COUNTS.reset()`
- Dict conversion: `COUNTS.as_dict()`

Why `COUNTS` is global: a notebook is one run in one process, and several cells or helper functions add to the same
numbers. A shared object means they do not have to pass counts around, and `NotebookResultContract.ok()` and
`.fail()` pick it up when you omit `counts=`. The contract takes a copy when it is built, so changing `COUNTS`
afterwards does not alter an existing contract.

When it resets: `autorun.inject()` with the `contract` feature resets the counts and the run start time, so each
notebook run starts from zero (`reset_counts_on_inject=False` and `reset_run_start_on_inject=False` turn that off).
Nothing else resets them. If you import `COUNTS` without `inject()`, call `COUNTS.reset(reset_run_start=True)` at
the top of the notebook, because a long-lived session (for example `notebookutils.notebook.run` in one session)
would otherwise carry numbers over from the previous run.

## Pipeline usage

A pipeline's Notebook activity receives the string passed to `notebookutils.notebook.exit()`. This library passes
the contract as Base64-encoded JSON, so the pipeline must Base64-decode it and parse the JSON (the pipeline
expression functions are `base64ToString` and `json`).

Microsoft Learn does not document the exact expression that reads the exit value from the Notebook activity
output in a Fabric pipeline, so none is given here. Open a pipeline run in the Monitor view, inspect the
Notebook activity output, and use the property path you see there. Test it with a known contract: call
`NotebookResultContract.ok().inspect_json()` locally to see the payload before the Base64 step.

Reading the result in a pipeline: first branch on the activity status (Failed means the notebook raised), then
decode the exit value and branch on `success`. Use `counts` for logging and `error` for the failure text.

Sample decoded payload:

```json
{
  "success": true,
  "counts": {
    "input": 100,
    "inserted": 95,
    "updated": 3,
    "deleted": 0,
    "discarded": 2,
    "rejected": 0
  },
  "error": null,
  "run": {
    "startedAt": "2025-11-18T10:00:00.000000Z",
    "endedAt": "2025-11-18T10:00:12.345000Z",
    "durationSec": 12.345
  },
  "extras": {
    "targetTable": "dbo.FactsSales",
    "contractVersion": "1.0.0"
  }
}
```

Once the exit value is decoded and parsed, the fields are `success`, `counts.<name>`, `error`, `run.*` and
`extras.*`, as in the payload above.

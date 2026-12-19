# Concepts

This page explains the ideas behind fabric-utils: how data moves through layers, which metadata columns the library
adds, and how a key differs from a checksum. Read it once before you use the helpers. Unknown words are explained in the
[glossary](glossary.md).

All names below come from `MetadataConfig`, the single place that defines column names and vocabulary. The values shown
are the defaults.

## The medallion layers and where each helper applies

A *medallion* design stores data in layers. Each layer is cleaner than the one before. The library does not force a
layer layout. It gives you helpers that fit the steps below, and it knows the layer prefixes
(`lnd`, `stg`, `psa`, `brz`, `slv`, `gld`) so teams can name tables the same way.

```text
  source files / tables
          |
          |  patterns.enrich_raw         (adds __source_file_name, __source_file_metadata)
          |  patterns.flatten_json       (flattens nested structs)
          |  patterns.add_operational_metadata  (audit columns)
          |  patterns.append             (each batch once: idempotency_key + batch_id)
          v
     LANDING (lnd) / BRONZE (brz)  every row as it arrived
          |
          |  patterns.WatermarkStore     (next window to load; commit it after the write)
          |  patterns.filter_watermark   (load only new rows)
          |  utils.validate_schema       (check the schema before writing)
          |  patterns.deduplicate / patterns.top_one_with_ties
          v
     STAGING (stg)
          |
          |  patterns.with_business_key  -> __business_key
          |  patterns.with_row_hash      -> __row_checksum
          |  patterns.enrich             (audit columns, keys and checksum in one call)
          v
     PSA (psa)  persistent staging area: every version of every row
          |
          |  patterns.surrogate_key_expr -> __surrogate_key (one key per version)
          |  patterns.scd2_merge         (close the current version, insert the new one)
          |  utils.create_psa_current_mlv  (current rows only, as a materialized lake view)
          v
     SILVER (slv)
          |
          |  patterns.read_changes / apply_changes  (replay silver's changes; see below)
          |  patterns.scd1_upsert, merge_into, overwrite  (current values per key, or a replaced slice)
          |  utils.refresh_mlv           (refresh a materialized lake view)
          v
     GOLD (gld)

  Every table:     lakehouse.ensure_table_for / ensure_table with a TablePolicy  (created on the first load)
                   lakehouse.assert_fabric_compatible  (before Power BI or the SQL endpoint reads it)
  Every layer:     lakehouse.table_health, optimize_table, vacuum_table  (see maintenance.md)
  Every notebook:  NotebookResultContract, COUNTS  (tell the pipeline how the run went)
```

This is a typical mapping, not a rule the library checks. For example, you may skip landing or PSA and go from
bronze straight to silver, as
[`walkthrough-medallion.ipynb`](../reference-notebooks/walkthrough-medallion.ipynb) does. If you use Microsoft's
bronze/silver/gold names, see the
[medallion architecture guide](https://learn.microsoft.com/fabric/onelake/onelake-medallion-lakehouse-architecture).

`build_table_name('silver', 'sales', 'orders')` gives `slv_sales_orders`: the layer prefix from `MetadataConfig`,
then the parts joined with `object_name_concatenator`. `parse_table_name` splits it again.

## Creating tables

A first load needs a table to write into. `lakehouse.ensure_table_for(df, name, policy=...)` creates it from the
DataFrame you are about to write, and does nothing when the table exists. It checks the columns with
`validate_schema` first, so an unsafe column name stops the load before a table exists, and it adds the audit columns
the merge patterns fill: `__row_checksum`, and with `scd2=True` also `__is_current`, the effective window and
`__change_type`. It adds nothing else, because Delta's `UPDATE *` and `INSERT *` fail when the table has a column
the source lacks.

The `TablePolicy` presets match the layers:

| Preset | Sets | Why |
| --- | --- | --- |
| `TablePolicy.bronze()` | auto compaction | Many small appends; compaction runs after writes from any session |
| `TablePolicy.silver()` | auto compaction, change data feed | Later layers and materialized lake views can read only what changed |
| `TablePolicy.gold()` | auto compaction, change data feed, V-Order | Direct Lake reads V-Ordered files faster |

Pass `cluster_by=[...]` to a preset for liquid clustering. Auto compaction is set as a table property, so it does not
depend on the session that writes. `assert_fabric_compatible` fails for features the SQL analytics endpoint or
Direct Lake cannot read: `TIMESTAMP_NTZ`, `VARIANT`, collations, coordinated commits and column mapping by id.

## Library merges or materialized lake views?

Use the library's merges for bronze to silver, where history, deletes and watermarks matter: `scd2_merge`,
`merge_into`, `apply_changes` and the watermark stores decide what changed and keep the load repeatable. Use
materialized lake views for aggregations and current-state views on top of silver: Fabric refreshes them, and with
the change data feed on (the silver and gold presets turn it on) it can refresh them incrementally. Schedule their
refresh from the lakehouse lineage view, not from notebooks.

## Reading changes instead of snapshots

A Delta table can record what each commit inserted, updated and deleted: its *change data feed*. A later layer can
then read only those changes instead of comparing a full snapshot with `detect_changes`.

1. Turn the feed on once with `patterns.enable_cdf(spark, table)`. Only commits made after that are recorded, so
   reading from version 0 fails on a table whose feed was turned on later. `read_changes` without a start begins
   where the feed was turned on.
2. Keep the last version you processed in a watermark store. `patterns.version_window(spark, table, after=last)`
   returns the next `(start, end)` range, or `None` when nothing was committed since.
3. Read that range with `read_changes(..., from_version=start, to_version=end)`, write it with `apply_changes`, and
   commit `end` to the store only after the write succeeded.

`VACUUM` removes the change data files together with the data files. The table's deleted-file retention
(`delta.deletedFileRetentionDuration`, 7 days by default) therefore bounds how far back changes can be read. A load
that falls further behind fails when it reads, and must reload the table in full. When the feed was off for a while,
`version_window` fails rather than skip the changes in between.

## The metadata columns

The library uses double-underscore names so they never clash with source columns. The table says who writes each
column and whether it goes into the checksum.

"Library" means a helper in `fabric_utils.patterns` writes it. `enrich` calls `add_operational_metadata` and
`calculate_row_checksum`, so what they write counts for `enrich` too. "You" means your notebook or source system
must supply it; the library only reads it.

| Column | Meaning | Written by | In the checksum? |
| --- | --- | --- | --- |
| `__business_key` | Hash of the business key columns | Library: `with_business_key`, `enrich` | No |
| `__surrogate_key` | Hash of business key plus effective start | Library: `enrich` (needs `key_columns`); `scd2_merge` for each new version | No |
| `__row_checksum` | Hash of all business columns | Library: `with_row_hash`, `enrich`; `merge_into` and `scd2_merge` compute it when the source lacks it | No (it is the result) |
| `__inserted_ts` | When the row was first written | Library: `add_operational_metadata` (current timestamp) | No |
| `__updated_ts` | When the row was last changed | Library writes NULL; your merge sets it | No |
| `__inserted_run_id` | Run id of the insert (`operation_id`) | Library: `add_operational_metadata` | No |
| `__updated_run_id` | Run id of the last update | Library writes NULL; your merge sets it | No |
| `__effective_start_ts` | Start of the period the row is valid | Library, when you pass `effective_expr`; `scd2_merge` sets it from `effective_from` | No |
| `__effective_end_ts` | End of that period (`9999-12-31` while open) | Library, when you pass `effective_expr`; `scd2_merge` sets it when it closes a version | No |
| `__is_current` | `Y` for the current version, `N` otherwise | Library: `add_operational_metadata` writes `Y`; `scd2_merge` sets `N` on closed versions, `merge_into(when_not_matched_by_source='soft_delete')` on removed rows | No |
| `__last_seen_ts` | Last time a load saw the row | Library (current timestamp) | No |
| `__watermark` | How far a load has read in the source | You; `filter_watermark` reads it | No |
| `__change_type` | `I`, `U`, `D` or `N` for the change | Library: `detect_changes`, `read_changes`, `scd2_merge`, `merge_into(soft_delete)`; `apply_changes` and `create_psa_current_mlv` read it | No |
| `__source_file_name` | Path of the file a row came from | Library: `enrich_raw` | No |
| `__source_file_metadata` | The file's `_metadata` struct as JSON | Library: `enrich_raw` | No |

Two more columns exist. `__key_column` holds the readable key (the key values joined with `~`) and is written by
`add_operational_metadata` when you pass `key_columns`. `__iud_flag` is reserved and nothing writes it.

The checksum skips every name in `MetadataConfig.non_hash_columns()`: all the columns above plus the PSA and
integration names (`__audit_id`, `__record_source`, `__event_ts`, `__sequence_number` and so on). Any other column,
including one you name `__something`, is hashed.

The default timeline sentinels are `1900-01-01 00:00:00.000` (`start_of_time`) and `9999-12-31 00:00:00.000`
(`end_of_time`). A row that has no end yet carries `end_of_time` in `__effective_end_ts`.

## Business key, surrogate key and checksum

These three values answer three different questions.

| Value | Question it answers | Changes when |
| --- | --- | --- |
| Business key | Which real-world thing is this row about? | The key columns change (rarely) |
| Checksum | Did anything about this row change? | Any business column changes |
| Surrogate key | Which version of the thing is this row? | The business key or the effective start changes |

### Worked example

Customer 1, Ada, lives in Oslo from 2024-01-01. On 2024-06-01 she moves to Bergen. The business key is
`customer_id`.

The Spark code below builds the keys and the checksum for the Oslo row. Run it in a notebook after
`init(spark=spark)`, so the session time zone is UTC.

```python
from pyspark.sql import functions as F
from fabric_utils import patterns

df = spark.createDataFrame([(1, 'Ada', 'Oslo')], 'customer_id int, name string, city string')
df = patterns.with_business_key(df, ['customer_id'])
df = patterns.with_row_hash(df)
effective = F.lit('2024-01-01 00:00:00').cast('timestamp')
df = df.withColumn('__surrogate_key', patterns.surrogate_key_expr(F.col('__business_key'), effective))
df.select(
    F.substring('__business_key', 1, 12).alias('bk'),
    F.substring('__row_checksum', 1, 12).alias('checksum'),
    F.substring('__surrogate_key', 1, 12).alias('sk'),
).show()
```

Expected output (the first 12 characters of each 64-character hex digest):

```text
+------------+------------+------------+
|          bk|    checksum|          sk|
+------------+------------+------------+
|d6b5915c4605|ddeb1ac53133|ddf61524dfee|
+------------+------------+------------+
```

After the move, the same code run for the Bergen row (effective 2024-06-01) gives:

| Row | Business key | Checksum | Surrogate key |
| --- | --- | --- | --- |
| Oslo, from 2024-01-01 | `d6b5915c4605...` | `ddeb1ac53133...` | `ddf61524dfee...` |
| Bergen, from 2024-06-01 | `d6b5915c4605...` | `8092e0f3b92d...` | `5ecfd3a8b5e4...` |

Read the table from left to right. The business key is the same, so both rows belong to customer 1. The checksum
differs, so you know the row changed and a merge should write a new version. The surrogate key differs, so each
version has its own stable key. Re-running the load with the same input gives the same three values, which is why
the library does not use `uuid()`: Spark can give a different value on every action.

You can check these numbers without Spark. The helper below follows the rules in the next section with Python's
`hashlib`:

```python
import hashlib


def enc(value):
    return '-1:NVL' if value is None else f'{len(value)}:{value}'


def sha(text):
    return hashlib.sha256(text.encode()).hexdigest()


bk = sha('~'.join(enc(v) for v in ['1']))
columns = {'customer_id': '1', 'name': 'Ada', 'city': 'Oslo'}
checksum = sha('|'.join(enc(columns[name]) for name in sorted(columns)))
sk = sha(f'{bk}~2024-01-01 00:00:00.000000')
print(bk[:12], checksum[:12], sk[:12])
```

```text
d6b5915c4605 ddeb1ac53133 ddf61524dfee
```

## Why hashing is length-prefixed and column-order independent

All hashing lives in `fabric_utils.patterns.hashing`. No other module computes a digest, so every helper agrees.

**Length prefix.** Each value is written as `<length>:<text>` before the values are joined with `|`. Without it,
two different rows could join to the same text:

| Row | Without prefix | With prefix |
| --- | --- | --- |
| `a = 'a|b'`, `b = 'c'` | `a|b|c` | `3:a|b|1:c` |
| `a = 'a'`, `b = 'b|c'` | `a|b|c` | `1:a|3:b|c` |

The left column is identical, so the rows would collide. The right column is different. The length also separates NULL
from the text `NVL`: a NULL becomes `-1:NVL`, and the string `NVL` becomes `3:NVL`. NaN is treated as NULL on purpose.

**Column order.** Columns are sorted by name before they are joined. Reordering the columns of a table, or selecting
them in a different order, never changes the checksum. The business key is the exception: it uses the key columns in
the order you give them, because `['a', 'b']` and `['b', 'a']` are different keys.

**Stable text.** Timestamps are written as UTC with microseconds (`yyyy-MM-dd HH:mm:ss.SSSSSS`) whatever the session
time zone is. Dates are `yyyy-MM-dd`, binary is upper-case hex, and arrays, structs and maps become canonical JSON
with map entries sorted by key. `-0.0` becomes `0.0`. Other types are cast to string, so `DECIMAL(10,2)` keeps its
scale.

**Digest.** The default is SHA-256 (`hash_algorithm='sha2'`, `hash_bits=256`). `hash_bits` can be 224, 256, 384 or
512. The other choice is `xxhash64`, which ignores `hash_bits`.

## What changing MetadataConfig after data exists means

`MetadataConfig` is a frozen object. You change a setting by making a copy and activating it:

```python
from fabric_utils.autorun import inject
from fabric_utils.metadata_conventions import DEFAULT_CONFIG

config = DEFAULT_CONFIG.replace(row_checksum='__hash')
inject(globals(), include={'patterns'}, metadata_config=config)
```

`inject(metadata_config=...)` makes the config the default for every helper in the Python process until you change it
(`set_active_config(None)` restores the defaults). A helper's own `config=` argument wins over the process default.

The config only affects data written from now on. It does not rewrite tables. So:

- **Old rows keep their old names.** If you rename `__row_checksum` to `__hash`, existing tables still have the old
  column. New loads write the new column, and a merge that compares by name finds nothing to compare. Rename the column
  in the table, or rewrite the table, before you switch.
- **Recompute hashes when a hashing setting changes.** A new setting gives a new digest for the same row, so every old
  row looks changed. The checksum depends on `null_replacement`, `hash_separator`, `hash_bits` and `hash_algorithm`.
  The business key and the surrogate key depend on `string_concatenator`, `null_replacement`, `hash_bits` and
  `hash_algorithm`. Recompute the affected columns for the whole table before the next merge.
- **Sentinels and flags are stored values.** If you change `end_of_time` or `current_flag_true`, rows already written
  keep the old value, so filters on the new value miss them.
- **The PSA, integration and row groups are independent.** Several of them name the same logical column (for example
  `psa_checksum` and `row_checksum` are both `__row_checksum` by default). Overriding one does not change the others.
  Hashing and the transforms read the `row_*` group; the PSA helper `create_psa_current_mlv` reads `psa_*`.

When in doubt, keep the defaults. They are the shared contract between the notebooks of a team.

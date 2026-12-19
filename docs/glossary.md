# Glossary

Short definitions of the terms used in the fabric-utils documentation, in alphabetical order. Where Microsoft Learn
has a page on the term, the entry links to it. Terms that only exist in this library or in DIRECT have no Learn link.

- **ANSI mode** - A Spark setting (`spark.sql.ansi.enabled`) that makes invalid casts and overflows raise errors instead
  of returning NULL. Fabric Runtime 2.0 keeps it off, and this library does not change it; its helpers use `try_*`
  functions so they behave the same either way.
  [Runtime 2.0 migration guide](https://learn.microsoft.com/fabric/data-engineering/runtime-2-0-migration-guide)
- **Auto compaction** - Delta merges small files automatically after a write. `init()` turns it on
  (`spark.databricks.delta.autoCompact.enabled`).
  [Table compaction](https://learn.microsoft.com/fabric/data-engineering/table-compaction#auto-compaction)
- **Batch (DIRECT)** - A named group of modules that run together, for example `DAILY_LOAD`. Each run of a batch is a
  *batch instance* with its own id. See the DIRECT entry.
- **Business key** - The columns that identify a real-world thing, such as `customer_id`. The library hashes them into
  `__business_key`. See [concepts](concepts.md#business-key-surrogate-key-and-checksum).
- **Change data feed (CDF)** - A Delta table property that records row-level inserts, updates and deletes so a reader
  can fetch only what changed. It is off by default and does not backfill.
  [Change data feed](https://learn.microsoft.com/fabric/data-engineering/delta-lake-change-data-feed)
- **Change type (I/U/D/N)** - The vocabulary for how a row changed: `I` insert, `U` update, `D` delete, `N` unchanged.
  The letters come from `MetadataConfig.change_type_*`. Note that `N` is also the default value of the current flag
  when a row is not current (`current_flag_false`); the two live in different columns.
- **Checksum (row hash)** - A digest of all the business columns of a row, stored in `__row_checksum`. If any value
  changes, the checksum changes. It tells you that a row changed, not which row it is.
- **Deletion vector** - A small file that marks rows of a Parquet file as deleted, so a delete or update does not
  rewrite the whole file. `OPTIMIZE` and `REORG ... APPLY (PURGE)` clean them up.
  [Deletion vectors](https://learn.microsoft.com/fabric/data-engineering/delta-lake-deletion-vectors)
- **DIRECT** - An open-source orchestration framework that keeps batches, modules, run history and load windows in a
  SQL database (schema `omd`). `DirectOrchestrator` calls its stored procedures.
  [DIRECT on GitHub](https://github.com/data-engine-thinking/DIRECT)
- **Direct Lake** - A Power BI storage mode that reads Delta tables in OneLake directly, without importing a copy.
  [Direct Lake overview](https://learn.microsoft.com/fabric/fundamentals/direct-lake-overview)
- **Environment item** - A Fabric workspace item that holds Spark settings and libraries for notebooks. This library is
  delivered as a wheel installed into one.
  [Environment](https://learn.microsoft.com/fabric/data-engineering/create-and-use-environment)
- **Event log (DIRECT)** - The DIRECT table that records what happened during a run. `DirectOrchestrator` writes to it
  through `omd.InsertIntoEventLog`. See the DIRECT entry.
- **Exit value** - The string a notebook returns to its caller when it ends with `notebookutils.notebook.exit(...)`.
  `NotebookResultContract.exit_base64()` uses it to hand a Base64 JSON payload to a pipeline.
  [notebook.run and exit](https://learn.microsoft.com/fabric/data-engineering/notebookutils/notebookutils-notebook-run)
- **Lakehouse (flat and schema-enabled)** - A Fabric item that stores tables and files in OneLake. A *flat* lakehouse
  has tables named `table`; a *schema-enabled* one has `schema.table` (with `dbo` as the default schema).
  [Lakehouse schemas](https://learn.microsoft.com/fabric/data-engineering/lakehouse-schemas)
- **Landing (`lnd`)** - See the Medallion layers and prefixes entry.
- **Liquid clustering** - A Delta layout that groups rows with similar values of chosen columns so queries skip files.
  It replaces partitioning and Z-Order, and `OPTIMIZE` applies it. `set_liquid_clustering` sets the columns.
  [Liquid clustering](https://learn.microsoft.com/fabric/data-engineering/liquid-clustering)
- **Load window (DIRECT)** - The range of source data one incremental run reads. DIRECT stores it per module, and
  `create_load_window` records a new one. See the DIRECT entry.
- **Materialized lake view (MLV)** - A view defined in Spark SQL whose result is stored as a Delta table and refreshed
  by Fabric. The library can create a PSA current-state view with `create_psa_current_mlv`.
  [Materialized lake views](https://learn.microsoft.com/fabric/data-engineering/materialized-lake-views/overview-materialized-lake-view)
- **Medallion layers and prefixes** - A way to organise data by quality: raw, then cleaned, then curated. The library
  knows six prefixes: `lnd` landing, `stg` staging, `psa` persistent staging area, `brz` bronze, `slv` silver and
  `gld` gold (`MetadataConfig.layer_prefixes()`). `build_table_name` puts a prefix in front of a table name; the prefix does not decide where the table lives.
  [Medallion architecture](https://learn.microsoft.com/fabric/onelake/onelake-medallion-lakehouse-architecture)
- **Module (DIRECT)** - One unit of work in DIRECT, usually one notebook that loads one target. Each run is a *module
  instance*. See the DIRECT entry.
- **Native execution engine** - A Fabric engine that runs supported Spark operators in native C++ code. Switch it on
  with `spark.native.enabled` or in the Environment; unsupported operators fall back to normal Spark.
  [Native execution engine](https://learn.microsoft.com/fabric/data-engineering/native-execution-engine-overview)
- **Notebook contract** - The JSON payload `NotebookResultContract` builds: success flag, row counts, error text, run
  timing and extras. See the [nb_contract readme](../src/fabric_utils/nb_contract/readme.md).
- **notebookutils** - The Fabric built-in package for files, secrets, credentials, variable libraries and chaining
  notebooks. Outside Fabric the library falls back to a local stub.
  [NotebookUtils](https://learn.microsoft.com/fabric/data-engineering/notebook-utilities)
- **OneLake** - The single storage layer of a Fabric tenant. Lakehouse tables are Delta folders in it.
  [OneLake overview](https://learn.microsoft.com/fabric/onelake/onelake-overview)
- **OPTIMIZE** - A Delta command that compacts small files into larger ones. `optimize_table` runs it.
  [Table compaction](https://learn.microsoft.com/fabric/data-engineering/table-compaction#optimize-command)
- **Optimize write** - A Delta writer option that shuffles data before writing to produce fewer, larger files. Runtime
  2.0 leaves it unset, so the resource profile decides.
  [Tune file size](https://learn.microsoft.com/fabric/data-engineering/tune-file-size#optimize-write)
- **Persistent staging area (PSA)** - A table that keeps every version of every source row, with an effective window
  and a change type, so you can rebuild history. The library's `psa_*` column names describe it.
- **Resource profile** - A named bundle of Spark settings: `writeHeavy` (default), `readHeavyForSpark`,
  `readHeavyForPBI` and `custom`.
  [Resource profiles](https://learn.microsoft.com/fabric/data-engineering/resource-profiles-overview)
- **Result envelope** - The `Result[T]` object every failable library call returns: `success`, `data`,
  `error_message`, `metadata`, `messages`. See [result.md](result.md).
- **Runtime 2.0** - The Fabric Spark runtime this library targets: Spark 4.1, Delta Lake 4.2, Python 3.13, Java 21.
  [Runtime 2.0](https://learn.microsoft.com/fabric/data-engineering/runtime-2-0)
- **SCD type 2** - Slowly changing dimension type 2: when an attribute changes you keep the old row and add a new one,
  each with an effective start and end time and a current flag.
- **Shortcut** - A OneLake object that points to data in another place, so the data is not copied. Deleting a shortcut
  leaves the target alone.
  [OneLake shortcuts](https://learn.microsoft.com/fabric/onelake/onelake-shortcuts)
- **Spark Connect** - Spark's client-server mode, where your code talks to a remote Spark over gRPC. Code that uses
  `df.rdd` or `sparkContext` does not work there, so the library avoids them.
  [Spark Connect overview](https://spark.apache.org/docs/latest/spark-connect-overview.html)
- **SQL analytics endpoint** - A read-only T-SQL view over the Delta tables of a lakehouse.
  [SQL analytics endpoint](https://learn.microsoft.com/fabric/data-engineering/lakehouse-sql-analytics-endpoint)
- **Staging (`stg`)** - See the Medallion layers and prefixes entry.
- **Surrogate key** - A key made for one version of a row. The library builds it from the business key and the
  effective start time, so it is the same every time you re-run. Stored in `__surrogate_key`.
- **Variable Library** - A Fabric item that holds named configuration values per stage (dev, test, prod). `Config`
  reads DIRECT settings from it through `notebookutils.variableLibrary`.
  [Variable library](https://learn.microsoft.com/fabric/cicd/variable-library/variable-library-overview)
- **V-Order** - A write-time Parquet optimization that speeds up reads in Power BI and the SQL endpoint. It is off by
  default in new workspaces; `init(vorder=True)` turns it on for the session.
  [Delta optimization and V-Order](https://learn.microsoft.com/fabric/data-engineering/delta-optimization-and-v-order)
- **VACUUM retention** - How long Delta keeps files that are no longer part of the table. The default is 7 days (168
  hours). `VACUUM` deletes older files, which ends time travel to those versions.
  [VACUUM](https://learn.microsoft.com/fabric/data-engineering/delta-lake-vacuum)
- **Watermark** - A column (default `__watermark`) that says how far a load has read, such as a timestamp. A later
  load asks for rows at or after the last value; `filter_watermark` does the filtering.

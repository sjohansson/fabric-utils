# Metadata conventions

`fabric_utils.metadata_conventions.MetadataConfig` is the source of truth for column names, hashing parameters, and other shared conventions. Use `DEFAULT_CONFIG.replace(...)` to create a customized instance. Do not duplicate these values in utilities.

## Hashing

`fabric_utils.patterns.hashing` owns all checksum and key hashing.

1. Select columns from the DataFrame schema, excluding `MetadataConfig.non_hash_columns()` and caller-provided exclusions. Exclusion ignores letter case, so `__ROW_CHECKSUM` is excluded like `__row_checksum`.
2. Order selected columns by `(name.casefold(), name)` so schema reordering and a different spelling of the same names (`Amount` or `amount`) do not change the digest.
3. Canonicalize values: NaN becomes NULL; `-0.0` becomes `0.0`; timestamps use microsecond precision; dates use ISO format; binary values use uppercase hex; maps are sorted before JSON encoding; other values are cast to strings.
4. Encode each canonical value as `<length>:<text>`. NULL uses `-1:<null_replacement>`.
5. Join encoded values with `hash_separator` and apply the configured `sha2` or `xxhash64` digest.

`with_row_hash` and `with_business_key` use the same canonicalization. Business-key columns preserve the caller-provided order.

Timestamps are rendered in UTC regardless of `spark.sql.session.timeZone`. Struct, array and map values are canonicalised recursively (floats, timestamps and map ordering at every depth). `hash_bits` applies to the `sha2` algorithm only; `xxhash64` ignores it.

The business key joins its canonical parts with `string_concatenator`; the row hash joins its parts with `hash_separator`.

### Surrogate keys

`surrogate_key_expr(business_key, effective_from)` is a digest of the business key, `string_concatenator` and the UTC text of the effective start timestamp (a NULL business key becomes `-1:<null_replacement>`). It is deterministic, so re-running a load produces the same keys, unlike `uuid()`.

### Canonical text by Spark type

`canonical_text_expr(name, data_type)` renders one column to text; `canonical_column_expr` then prefixes it with the character length (`<length>:<text>`). The last column shows the encoded form for the example.

| Spark type | Canonical text rule | Example input | Canonical text | Encoded | Checked |
| --- | --- | --- | --- | --- | --- |
| `string` | as is | `'Ada'` | `Ada` | `3:Ada` | Spark test (`test_canonical_text_expr_is_bare_and_column_expr_is_length_prefixed`) |
| `int`, `bigint`, `smallint`, `tinyint` | cast to string | `42` | `42` | `2:42` | Code reading (generic `cast('string')` branch), not run locally |
| `decimal(10,2)` | cast to string, keeps the scale | `1.5` | `1.50` | `4:1.50` | Spark test (`test_canonical_text_for_dates_binary_and_decimal`) |
| `float` | NaN becomes NULL, `-0.0` becomes `0.0`, then cast to string | `-0.0` | `0.0` | `3:0.0` | Read from the code; no test pins it; Spark's exact text for very large or small values (exponent form) is not pinned |
| `double` | same as `float` | `2.5` | `2.5` | `3:2.5` | Read from the code; no test pins it; NaN hashing like NULL is covered by `test_nan_hashes_like_null` |
| `boolean` | cast to string | `true` | `true` | `4:true` | Read from the code; no test pins it |
| `date` | `yyyy-MM-dd` | `DATE '2024-02-29'` | `2024-02-29` | `10:2024-02-29` | Spark test (`test_canonical_text_for_dates_binary_and_decimal`) |
| `timestamp` | UTC text, `yyyy-MM-dd HH:mm:ss.SSSSSS`, whatever `spark.sql.session.timeZone` is | `TIMESTAMP '2024-01-01 12:00:00.5'` in a UTC session | `2024-01-01 12:00:00.500000` | `26:2024-01-01 12:00:00.500000` | Format pinned by `test_utc_timestamp_text_matches_date_format_at_boundaries`; the example is not run locally |
| `timestamp_ntz` | same format, no zone conversion | `TIMESTAMP_NTZ '2024-01-01 12:00:00.5'` | `2024-01-01 12:00:00.500000` | `26:2024-01-01 12:00:00.500000` | Read from the code; no test pins it |
| `binary` | upper-case hex | `X'0afe'` | `0AFE` | `4:0AFE` | Spark test (`test_canonical_text_for_dates_binary_and_decimal`) |
| `array<T>` | compact JSON, elements normalised like their type | `array(1, 2)` | `[1,2]` | `5:[1,2]` | Read from the code; no test pins it |
| `map<K,V>` | compact JSON with entries sorted by key; float or nested-map keys are rejected | `map('b', 2, 'a', 1)` | `{"a":1,"b":2}` | `13:{"a":1,"b":2}` | Read from the code; no test pins it (map key ordering has Spark tests in `test_patterns_hashing.py`) |
| `struct<...>` | compact JSON; NULL fields are omitted (`ignoreNullFields`) | `named_struct('a', 1, 'b', NULL)` | `{"a":1}` | `7:{"a":1}` | Read from the code; no test pins it |
| NULL (any type) | no text; the encoded form is `-1:<null_replacement>` | `NULL` | none | `-1:NVL` | Spark test (`test_canonical_text_expr_is_bare_and_column_expr_is_length_prefixed`) |

The encoded parts are joined with `hash_separator` (row checksum) or `string_concatenator` (business key) and digested. A column whose text is empty encodes as `0:`, which differs from NULL.

## Metadata Configuration

`MetadataConfig` also owns the PSA and row-audit names used by `utils.delta`, temporal bounds used by `timeline_expressions()`, and the display timezone used by notebook helpers. Column groups and their defaults are defined in the dataclass rather than duplicated in this document.

The PSA (`psa_*`), integration (`int_*`) and row (`row_*`) groups can name the same logical columns (`__row_checksum`, `__effective_start_ts`, `__change_type`, `__audit_id`). They are independent fields; overriding one does not change the others. Hashing, transforms, the merge patterns, change detection and the change data feed helpers read `row_*`; the MLV helper in `utils.delta` reads `psa_*` and the `change_type_delete` vocabulary, and `utils.frames.proper_order_columns` orders metadata columns by `psa_column_order()`. `build_table_name` and `parse_table_name` read the layer prefixes and `object_name_concatenator`.

Every field has a consumer or is a hashing exclusion (traced with `grep` over `src/` on 2026-11-16). A field that is excluded from hashing but read by no helper stays: removing it would change `non_hash_columns()` and so the checksum of any table that has such a column.

| MetadataConfig group | Consumer |
| --- | --- |
| `row_*` | Hashing, transforms, merge patterns, `detect_changes`, change data feed helpers, `ensure_table_for` |
| `psa_*` | Hashing exclusions, `utils.delta` MLV helper and the default metadata order of `utils.frames.proper_order_columns` |
| `change_type_*` | `detect_changes`, `read_changes` / `apply_changes`, `scd2_merge`; `change_type_delete` also supplies the `utils.delta` MLV delete marker |
| `current_flag_*` | Transforms (`__is_current`), `scd2_merge`, `merge_into(soft_delete)` |
| `int_*` | Hashing exclusions; `int_sequence_number` supplies default ordering in `deduplicate()` |
| `bp_*` | Hashing exclusions |
| Layer prefixes, `object_name_concatenator` | `build_table_name`, `parse_table_name` |

### Field reference

Generated from `dataclasses.fields(MetadataConfig)` by `python scripts/docs_tables.py --write specs/conventions.md`. The "Consumed by" column is hand-kept in `scripts/docs_tables.py`.

<!-- generated:metadata:start -->
| Field | Default | Group | Consumed by |
| --- | --- | --- | --- |
| `landing_prefix` | `lnd` | Layer prefixes | `build_table_name`, `parse_table_name` |
| `staging_prefix` | `stg` | Layer prefixes | `build_table_name`, `parse_table_name` |
| `psa_prefix` | `psa` | Layer prefixes | `build_table_name`, `parse_table_name` |
| `bronze_prefix` | `brz` | Layer prefixes | `build_table_name`, `parse_table_name` |
| `silver_prefix` | `slv` | Layer prefixes | `build_table_name`, `parse_table_name` |
| `gold_prefix` | `gld` | Layer prefixes | `build_table_name`, `parse_table_name` |
| `string_concatenator` | `~` | Naming tokens | `patterns.hashing` (business and surrogate keys), `patterns.transforms` |
| `object_name_concatenator` | `_` | Naming tokens | `build_table_name`, `parse_table_name` |
| `null_replacement` | `NVL` | Hashing | `patterns.hashing`, `patterns.transforms` |
| `hash_separator` | `\|` | Hashing | `patterns.hashing` (row checksum) |
| `hash_bits` | `256` | Hashing | `patterns.hashing` (`sha2` only) |
| `hash_algorithm` | `sha2` | Hashing | `patterns.hashing` |
| `start_of_time` | `1900-01-01 00:00:00.000` | Timeline sentinels | `patterns.transforms`, `timeline_expressions()` |
| `end_of_time` | `9999-12-31 00:00:00.000` | Timeline sentinels | `patterns.transforms`, `patterns.merge` (`scd2_merge`), `timeline_expressions()` |
| `current_flag_true` | `Y` | Flag and vocabulary tokens | `patterns.transforms`, `patterns.merge` |
| `current_flag_false` | `N` | Flag and vocabulary tokens | `patterns.merge` (`scd2_merge` closes, `soft_delete`) |
| `change_type_insert` | `I` | Flag and vocabulary tokens | `patterns.changes`, `patterns.cdc`, `patterns.merge` (`scd2_merge`) |
| `change_type_update` | `U` | Flag and vocabulary tokens | `patterns.changes`, `patterns.cdc`, `patterns.merge` (`scd2_merge`) |
| `change_type_delete` | `D` | Flag and vocabulary tokens | `patterns.changes`, `patterns.cdc`, `patterns.merge`, `utils.delta` (materialized lake view delete marker) |
| `change_type_unchanged` | `N` | Flag and vocabulary tokens | `patterns.changes`, `patterns.cdc` (skipped by `apply_changes`) |
| `psa_effective_from` | `__effective_start_ts` | PSA columns | Hashing exclusions, `utils.delta` (materialized lake view), `utils.frames.proper_order_columns` (default order) |
| `psa_effective_to` | `__effective_end_ts` | PSA columns | Hashing exclusions, `utils.frames.proper_order_columns` (default order) |
| `psa_audit_id` | `__audit_id` | PSA columns | Hashing exclusions, `utils.delta` (MLV tie-break), `utils.frames.proper_order_columns` (default order) |
| `psa_change_type` | `__change_type` | PSA columns | Hashing exclusions, `utils.delta` (materialized lake view), `utils.frames.proper_order_columns` (default order) |
| `psa_record_source` | `__record_source` | PSA columns | Hashing exclusions, `utils.frames.proper_order_columns` (default order) |
| `psa_checksum` | `__row_checksum` | PSA columns | Hashing exclusions, `utils.frames.proper_order_columns` (default order) |
| `int_source_system_code` | `__source_system_code` | Integration columns | Excluded from hashing (`non_hash_columns()`); no helper reads the name |
| `int_source_system_name` | `__source_system_name` | Integration columns | Excluded from hashing (`non_hash_columns()`); no helper reads the name |
| `int_source_system_instance` | `__source_system_instance` | Integration columns | Excluded from hashing (`non_hash_columns()`); no helper reads the name |
| `int_event_timestamp` | `__event_ts` | Integration columns | Excluded from hashing (`non_hash_columns()`); no helper reads the name |
| `int_effective_from` | `__effective_start_ts` | Integration columns | Excluded from hashing (`non_hash_columns()`); no helper reads the name |
| `int_effective_to` | `__effective_end_ts` | Integration columns | Excluded from hashing (`non_hash_columns()`); no helper reads the name |
| `int_effective_from_type` | `__effective_from_type` | Integration columns | Excluded from hashing (`non_hash_columns()`); no helper reads the name |
| `int_sequence_number` | `__sequence_number` | Integration columns | Hashing exclusions, `patterns.transforms` (`deduplicate` default ordering) |
| `int_change_type` | `__change_type` | Integration columns | Excluded from hashing (`non_hash_columns()`); no helper reads the name |
| `int_audit_id` | `__audit_id` | Integration columns | Excluded from hashing (`non_hash_columns()`); no helper reads the name |
| `int_audit_timestamp` | `__audit_ts` | Integration columns | Excluded from hashing (`non_hash_columns()`); no helper reads the name |
| `int_checksum` | `__row_checksum` | Integration columns | Excluded from hashing (`non_hash_columns()`); no helper reads the name |
| `bp_is_active` | `__is_active` | Business-process columns | Excluded from hashing (`non_hash_columns()`); no helper reads the name |
| `bp_is_adjusted` | `__is_adjusted` | Business-process columns | Excluded from hashing (`non_hash_columns()`); no helper reads the name |
| `bp_adjustment_reference` | `__adjustment_reference` | Business-process columns | Excluded from hashing (`non_hash_columns()`); no helper reads the name |
| `row_effective_end_ts` | `__effective_end_ts` | Row audit columns | `patterns.transforms`, `patterns.merge` (`scd2_merge`), `lakehouse.tables` (`ensure_table_for`) |
| `row_effective_start_ts` | `__effective_start_ts` | Row audit columns | `patterns.transforms`, `patterns.merge` (`scd2_merge`), `lakehouse.tables` (`ensure_table_for`) |
| `row_last_seen` | `__last_seen_ts` | Row audit columns | `patterns.transforms` |
| `row_inserted_ts` | `__inserted_ts` | Row audit columns | `patterns.transforms` |
| `row_updated_ts` | `__updated_ts` | Row audit columns | `patterns.transforms` |
| `row_inserted_run_id` | `__inserted_run_id` | Row audit columns | `patterns.transforms` |
| `row_updated_run_id` | `__updated_run_id` | Row audit columns | `patterns.transforms` |
| `row_is_current` | `__is_current` | Row audit columns | `patterns.transforms`, `patterns.merge`, `lakehouse.tables` (`ensure_table_for`) |
| `row_business_key` | `__business_key` | Row audit columns | `patterns.hashing`, `patterns.transforms`, `patterns.merge` (`scd2_merge`) |
| `row_surrogate_key` | `__surrogate_key` | Row audit columns | `patterns.transforms`, `patterns.merge` (`scd2_merge`) |
| `row_key_column` | `__key_column` | Row audit columns | `patterns.transforms` |
| `row_checksum` | `__row_checksum` | Row audit columns | `patterns.hashing`, `patterns.transforms`, `patterns.merge`, `patterns.changes`, `lakehouse.tables` (`ensure_table_for`) |
| `row_watermark` | `__watermark` | Row audit columns | `patterns.transforms` |
| `row_iud_flag` | `__iud_flag` | Row audit columns | Excluded from hashing (`non_hash_columns()`); no helper reads the name |
| `row_source_file_name` | `__source_file_name` | Row audit columns | `patterns.transforms` |
| `row_source_file_metadata` | `__source_file_metadata` | Row audit columns | `patterns.transforms` |
| `row_change_type` | `__change_type` | Row audit columns | `patterns.changes`, `patterns.cdc`, `patterns.merge`, `lakehouse.tables` (`ensure_table_for`) |
| `display_timezone` | `UTC` | Locale | `utils.print` (notebook output) |
| `control_schema` | `meta` | Control tables | `patterns.WatermarkStore` (default table `<control_schema>.watermarks`) |
<!-- generated:metadata:end -->

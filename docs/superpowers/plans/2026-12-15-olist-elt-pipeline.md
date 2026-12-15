# Olist ELT Pipeline (`dlt + dbt + DuckDB`) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a reproducible, idempotent ELT pipeline (`dlt` + `dbt` + DuckDB) over all 9 Olist CSV files fulfilling Tasks 1–5 of `LAB_07.pdf`, including native `dbt` profiling, quarantine tracking, batch 1/2 incremental loads, reconciliation tests, and submission documentation.

**Architecture:** `dlt` ingests all 9 raw Olist CSVs without business modifications into DuckDB schema `raw` (`merge` on primary key for 8 tables, `replace` for PK-less `geolocation`). `dbt-duckdb` profiles `raw` (`dbt_profiler` + `metaplane/dbt_expectations` with `severity: warn`), cleans/normalizes/validates rows in `transform`, and materializes 8 clean entity tables, 1 wide enriched table (`clean_order_items_enriched`), and 1 unified `quarantine_records` table in `clean`, guarded by `severity: error` data tests and reconciliation assertions.

**Tech Stack:** Python 3.12 (`uv`), `dlt[duckdb]>=1.33.0`, `dbt-duckdb>=1.12.0` (`dbt-core 1.12.x`), `duckdb>=2.0.1`, `pyarrow`, `pytest`, dbt packages `metaplane/dbt_expectations` (`>=0.10.0, <0.11.0`) and `data-mie/dbt_profiler` (`>=1.0.0, <2.0.0`).

**Spec:** [docs/SPEC.md](file:///Users/piotrhirkyj/Documents/Obsidian/Studia/Semestr%205/Systemy%20Business%20Intelligence/Laboratoria/Laboratorium%207/szesc-dbt-siedem-dlt/docs/SPEC.md)

## Global Constraints

- Main ELT tools must be `dlt` and `dbt`; DuckDB is strictly the target database (`data/olist.duckdb`), never a standalone ad-hoc ETL engine (`LAB_07.pdf` p. 1).
- `raw` tables must contain 100% of source rows without filtering or value mutation (`LAB_07.pdf` Task 1.1).
- No dimensional/star-schema modeling; `clean` contains normalized entities + `clean_order_items_enriched` + `quarantine_records` (`LAB_07.pdf` Task 2).
- Invalid records must never be silently dropped; every rejected row must land in `clean.quarantine_records` with `source_table`, `record_key`, `rejection_reason`, `raw_payload`, `loaded_at` (`LAB_07.pdf` Task 3.3).
- Batch cutoff is strictly `order_purchase_timestamp <= '2017-12-31 23:59:59'` (`batch_1`) and `>= '2018-01-01 00:00:00'` (`batch_2`) (`LAB_07.pdf` Task 4.1).
- No cleaned output datasets, raw CSVs, or `.duckdb` files may be committed to git (`LAB_07.pdf` p. 4; enforced by `.gitignore`).
- All dbt test declarations must use dbt Core 1.10+ syntax (`data_tests:` and `arguments:` blocks for `metaplane/dbt_expectations`).

## Review Focus

1. **UTF-8 BOM in `product_category_name_translation.csv`**: header starts with `\ufeffproduct_category_name` (and uses CRLF); naive CSV loading corrupts the column name and breaks `dlt` `primary_key` and `dbt` joins. -> Pinned in Task 1 (`test_load_strips_utf8_bom_on_category_translation`).
2. **Leading zeros in Brazilian ZIP prefixes (`*_zip_code_prefix`)**: values like `"01037"` become `1037` under numeric inference, corrupting `raw` and breaking geolocation joins. -> Pinned in Task 1 (`test_load_preserves_zip_code_leading_zeros`).
3. **Multiline quoted strings in `olist_order_reviews_dataset.csv`**: `review_comment_message` contains embedded newlines; `pyarrow.csv` fails unless `ParseOptions(newlines_in_values=True)` is set. -> Pinned in Task 1 (`test_load_handles_multiline_quoted_reviews`).
4. **1:N fan-out on `price` and `freight_value` in `clean_order_items_enriched`**: joining `order_payments` or `order_reviews` directly to `order_items` duplicates line-item monetary sums and breaks Task 3.5 financial reconciliation. -> Pinned in Task 4 (`test_enriched_preserves_item_sums_with_multi_payment_orders` + `assert_no_fanout_in_enriched.sql`).
5. **Idempotency drift on repeated `batch_2` execution**: re-running `batch_2` must leave row counts and sums unchanged across `raw`, `clean`, and `quarantine_records` (including PK-less `geolocation` loaded via `replace` and incremental `clean` models using `delete+insert`). -> Pinned in Task 5 (`test_batch2_rerun_is_strictly_idempotent`).

---

## File Map

- `pyproject.toml`, `uv.lock` — add `pyarrow` (runtime) and `pytest` (dev).
- `pipelines/__init__.py` — package marker.
- `pipelines/load_olist.py` — `dlt` pipeline loading all 9 CSVs into `raw.*` with BOM stripping, multiline parsing, ZIP string preservation, and `merge`/`replace` dispositions.
- `pipelines/split_batches.py` — splits `data/raw/` into `data/batches/batch_1/` and `data/batches/batch_2/` by `order_purchase_timestamp` with zero row loss.
- `pipelines/verify_pipeline.py` — reads DuckDB `raw`/`clean`/`quarantine_records` metrics, prints reconciliation tables, and asserts strict idempotency.
- `dbt_project/` — full `dbt-duckdb` project (`dbt_project.yml`, `profiles.yml`, `packages.yml`, `models/sources.yml`, `models/profiling/`, `models/transform/staging/`, `models/transform/intermediate/`, `models/clean/`, `tests/`, optional `macros/profile_table.sql` fallback).
- `Makefile` — single-command automation targets (`setup`, `load-full`, `profile`, `split-batches`, `run-batch1`, `run-batch2`, `test-idempotency`, `verify`, `demo-reset`).
- `tests/` — pytest suite (`test_load_olist.py`, `test_clean_reconciliation.py`, `test_batches_and_idempotency.py`).
- `docs/` — `01_profiling.md`, `02_design_and_rules.md`, `03_verification_and_batches.md`, `04_demo_runbook.md` + updated `README.md`.

---

### Task 1: `dlt` Raw Ingestion Pipeline (All 9 Olist CSVs)

**Files:**
- Modify: `pyproject.toml` (via `uv add pyarrow` and `uv add --dev pytest`)
- Create: `pipelines/__init__.py`
- Create: `pipelines/load_olist.py`
- Test: `tests/test_load_olist.py`

**Interfaces:**
- Consumes: 9 CSV files in a directory matching Olist filenames (`olist_orders_dataset.csv`, `olist_order_items_dataset.csv`, `olist_products_dataset.csv`, `olist_customers_dataset.csv`, `product_category_name_translation.csv`, `olist_geolocation_dataset.csv`, `olist_order_payments_dataset.csv`, `olist_order_reviews_dataset.csv`, `olist_sellers_dataset.csv`).
- Produces:
  - `TABLE_SPECS: dict[str, TableSpec]` mapping logical table name (`orders`, `order_items`, `products`, `customers`, `category_translation`, `geolocation`, `order_payments`, `order_reviews`, `sellers`) to `(filename, write_disposition, primary_key, string_columns)`.
  - `load_olist_raw(source_dir: Path, db_path: Path, tables: list[str] | None = None, pipeline_name: str = "olist_raw") -> dict[str, int]` returning `{table_name: row_count_in_raw}`.
  - CLI: `uv run python -m pipelines.load_olist --source-dir <dir> --db-path <duckdb_path> [--tables t1 t2]`.

- [ ] **Step 1: Add `pyarrow` and `pytest` dependencies via `uv`**

Run: `cd "Laboratoria/Laboratorium 7/szesc-dbt-siedem-dlt" && uv add pyarrow && uv add --dev pytest`
Expected: Exit code 0, `uv.lock` updated with `pyarrow` and `pytest`.

- [ ] **Step 2: Write failing tests in `tests/test_load_olist.py`**

Include tests using `tmp_path` fixtures covering all ingestion contracts and Review Focus items 1–3:
- `test_load_strips_utf8_bom_on_category_translation`: writes `product_category_name_translation.csv` prefixed with `\ufeff` and `\r\n`, calls `load_olist_raw(..., tables=["category_translation"])`, asserts DuckDB column name is `"product_category_name"` (no BOM) and row count matches.
- `test_load_preserves_zip_code_leading_zeros`: writes `olist_customers_dataset.csv`, `olist_sellers_dataset.csv`, and `olist_geolocation_dataset.csv` containing `"01037"`, calls `load_olist_raw(...)`, asserts stored values equal `"01037"` with `VARCHAR` type.
- `test_load_handles_multiline_quoted_reviews`: writes `olist_order_reviews_dataset.csv` with CRLF and a quoted `review_comment_message` containing `\n`, calls `load_olist_raw(..., tables=["order_reviews"])`, asserts exact row count and preserved newline in text.
- `test_load_merge_and_geolocation_replace_are_idempotent`: runs `load_olist_raw` twice on the same 9 synthetic CSVs (including duplicate rows in `geolocation`), asserts second run yields identical row counts in all 9 `raw.*` tables and preserves the duplicate rows in `raw.geolocation`.

- [ ] **Step 3: Run pytest to verify failure**

Run: `uv run pytest tests/test_load_olist.py -v`
Expected: FAIL (`ModuleNotFoundError: No module named 'pipelines'`).

- [ ] **Step 4: Implement `pipelines/__init__.py` and `pipelines/load_olist.py`**

Implement `TableSpec` dataclass, `TABLE_SPECS` for all 9 Olist tables (per `docs/SPEC.md` Section 3: `merge` with natural PK for 8 tables; `replace` for `geolocation`), and `load_olist_raw(...)`:
- Strip leading UTF-8 BOM (`b"\xef\xbb\xbf"`) before passing bytes/stream to `pyarrow.csv.read_csv`.
- Configure `pyarrow.csv.ParseOptions(newlines_in_values=True)` and `pyarrow.csv.ConvertOptions(column_types={col: pa.string() for col in spec.string_columns}, strings_can_be_null=True, null_values=[""])` so empty CSV fields become `NULL` while literal strings like `"NA"` are not silently destroyed, and ZIP prefixes keep leading zeros.
- Yield Arrow tables into `dlt.resource(name=..., write_disposition=..., primary_key=...)` targeting `dlt.destinations.duckdb(credentials=str(db_path))` with `dataset_name="raw"`.
- Query exact row counts in DuckDB `raw.*` after `pipeline.run(...)` and return `{table: count}`.
- Add `argparse` `if __name__ == "__main__":` CLI entrypoint.

- [ ] **Step 5: Run unit tests to verify pass**

Run: `uv run pytest tests/test_load_olist.py -v`
Expected: 4 PASSED.

- [ ] **Step 6: Run real load on `data/raw/` into `data/olist.duckdb` and verify row counts**

Run: `uv run python -m pipelines.load_olist --source-dir data/raw --db-path data/olist.duckdb`
Expected: All 9 tables loaded in `raw.*` with row counts matching exact CSV record counts 1:1 (confirming `dlt` `merge` on chosen PKs did not silently collapse any duplicate rows in `raw`; if any table has PK duplicates in raw CSV, switch its `dlt` `primary_key` or document and handle via `replace` before proceeding to Task 2).

- [ ] **Step 7: Commit**

```bash
git add pyproject.toml uv.lock pipelines/__init__.py pipelines/load_olist.py tests/test_load_olist.py
git commit -m "feat: add dlt raw ingestion pipeline for all 9 Olist CSVs"
```

---

### Task 2: `dbt` Project Setup, Native Profiling (`dbt_profiler` + `dbt_expectations`), and Task 1 Report

**Files:**
- Create: `dbt_project/dbt_project.yml`
- Create: `dbt_project/profiles.yml`
- Create: `dbt_project/packages.yml`
- Create: `dbt_project/models/sources.yml`
- Create: `dbt_project/models/profiling/prof_olist__*.sql` (9 profiling models, one per `raw` table)
- Create: `dbt_project/models/profiling/prof_olist__business_context.sql` (order_status vs missing delivery dates, `customer_unique_id` repeat rate, multi-payment orders, empty review comments, untranslated categories, duplicate `review_id` check)
- Create (conditional fallback if `dbt_profiler` fails on DuckDB): `dbt_project/macros/profile_relation.sql`
- Create: `docs/01_profiling.md`

**Interfaces:**
- Consumes: DuckDB `data/olist.duckdb` populated by `pipelines/load_olist.py` (`raw.*` tables).
- Produces:
  - Working `dbt` project runnable via `uv run dbt <cmd> --project-dir dbt_project --profiles-dir dbt_project`.
  - DuckDB `profiling.*` tables with per-column stats (row count, data type, `% not null`, distinct count, min/max/avg/median) and business-context diagnostics.
  - `docs/01_profiling.md` containing full Task 1 deliverables (table stats, PKs, >= 5 detected issues in exact `LAB_07.pdf` column format, business context analysis, and 2-minute Zajęcia 1 summary).

- [ ] **Step 1: Scaffold `dbt_project.yml`, `profiles.yml`, and `packages.yml`**

Configure:
- `dbt_project.yml`: `name: olist_elt`, `profile: olist_elt`, `vars: {'dbt_date:time_zone': 'UTC'}`, custom schema routing (`profiling` -> `profiling`, `transform/staging` -> `transform`, `transform/intermediate` -> `transform`, `clean` -> `clean`), plus `macros/generate_schema_name.sql` so schemas are named cleanly `profiling`, `transform`, `clean` (not `main_clean`).
- `profiles.yml`: target `dev` using `type: duckdb`, `path: "{{ env_var('OLIST_DB_PATH', '../data/olist.duckdb') }}"`, `threads: 4`.
- `packages.yml`: `metaplane/dbt_expectations` (`[">=0.10.0", "<0.11.0"]`) and `data-mie/dbt_profiler` (`[">=1.0.0", "<2.0.0"]`).

- [ ] **Step 2: Install dbt packages and verify connection**

Run: `uv run dbt deps --project-dir dbt_project --profiles-dir dbt_project && uv run dbt debug --project-dir dbt_project --profiles-dir dbt_project`
Expected: `All checks passed!`

- [ ] **Step 3: Define `models/sources.yml` with `severity: warn` diagnostic tests**

Declare all 9 `raw` tables under source `raw` with diagnostic `data_tests` (`config: {severity: warn}`) using dbt built-ins (`unique`, `not_null`, `relationships`) and `metaplane/dbt_expectations` (`expect_compound_columns_to_be_unique`, `expect_column_values_to_be_between`, `expect_column_pair_values_A_to_be_greater_than_B`, `expect_column_values_to_match_regex`) covering:
- PK uniqueness on all 8 keyed tables (explicitly testing both `review_id` alone and `(review_id, order_id)` on `raw.order_reviews`),
- FK integrity across all table links (`order_items -> orders/products/sellers`, `orders -> customers`, `payments/reviews -> orders`, `products -> category_translation`),
- numeric bounds (`price > 0`, `freight_value >= 0`, `product_weight_g > 0`, dimensions `> 0`, `payment_value > 0`, `review_score` in `1..5`, Brazil bounding box `lat` in `[-34.0, 5.5]`, `lng` in `[-74.0, -34.0]`),
- chronological order (`order_delivered_customer_date >= order_purchase_timestamp`, `order_delivered_customer_date >= order_delivered_carrier_date`, `review_answer_timestamp >= review_creation_date`).

- [ ] **Step 4: Create `models/profiling/` models and run profiling on `raw`**

Create 9 `prof_olist__<table>.sql` models calling `dbt_profiler.get_profile(relation=source('raw', '<table>'))` (if `dbt_profiler` raises a DuckDB dialect error on any table, implement ANSI/DuckDB macro `macros/profile_relation.sql` returning the identical column profile schema and document the adapter finding in `docs/01_profiling.md` as a real dbt+DuckDB limitation for Task 5), plus `prof_olist__business_context.sql` measuring:
- missing `order_delivered_customer_date` / `order_approved_at` / `order_delivered_carrier_date` grouped by `order_status`,
- exact full-row duplicate counts per table,
- `customer_unique_id` vs `customer_id` cardinality,
- untranslated `product_category_name` values,
- city spelling/diacritic variants per ZIP prefix,
- `order_reviews` duplicate `review_id` count vs `(review_id, order_id)` uniqueness.

Run: `uv run dbt run --select profiling --project-dir dbt_project --profiles-dir dbt_project`
And: `uv run dbt test --select source:raw --project-dir dbt_project --profiles-dir dbt_project`
Expected: `profiling` models materialize cleanly; `source:raw` tests complete with `WARN` counts exposing the real data quality issues (0 runtime errors).

- [ ] **Step 5: Write `docs/01_profiling.md` from actual `profiling.*` query results**

Populate `docs/01_profiling.md` with:
- Table overview (all 9 files: exact row count, column count, inferred types, candidate PK, duplicate check).
- Business-context section separating legitimate business NULLs/repeats from genuine defects.
- Required Task 1.4 summary table with exact columns (`Problem | Plik i kolumna | Liczba rekordów | Wpływ na dalszą analizę | Proponowane postępowanie`) listing 8–10 real, measured issues.
- Concise 2-minute Zajęcia 1 presentation script (chosen tool, top issues, next-step plan).

- [ ] **Step 6: Commit**

```bash
git add dbt_project/ docs/01_profiling.md
git commit -m "feat: add dbt project, raw profiling models, and Task 1 report"
```

> **Execution Checkpoint (between Task 2 and Task 3):** Report the exact measured anomalies from `docs/01_profiling.md` to the user (or verify against `docs/SPEC.md` Section 5) before finalizing which anomalies are repaired vs quarantined in Tasks 3–4.

---

### Task 3: `TRANSFORM` Layer (`staging` + `intermediate`) and Task 2 Design Documentation

**Files:**
- Create: `dbt_project/models/transform/staging/stg_olist__orders.sql`
- Create: `dbt_project/models/transform/staging/stg_olist__order_items.sql`
- Create: `dbt_project/models/transform/staging/stg_olist__products.sql`
- Create: `dbt_project/models/transform/staging/stg_olist__customers.sql`
- Create: `dbt_project/models/transform/staging/stg_olist__sellers.sql`
- Create: `dbt_project/models/transform/staging/stg_olist__category_translation.sql`
- Create: `dbt_project/models/transform/staging/stg_olist__geolocation.sql`
- Create: `dbt_project/models/transform/staging/stg_olist__order_payments.sql`
- Create: `dbt_project/models/transform/staging/stg_olist__order_reviews.sql`
- Create: `dbt_project/models/transform/intermediate/int_olist__geolocation_dedup.sql`
- Create: `dbt_project/models/transform/intermediate/int_olist__products_translated.sql`
- Create: `dbt_project/models/transform/intermediate/int_olist__order_payments_agg.sql`
- Create: `dbt_project/models/transform/intermediate/int_olist__order_reviews_agg.sql`
- Create: `dbt_project/tests/assert_staging_preserves_raw_row_counts.sql`
- Create: `docs/02_design_and_rules.md`

**Interfaces:**
- Consumes: `source('raw', *)` (9 tables in `raw`).
- Produces:
  - 9 `stg_olist__*` views/tables in schema `transform`: exact 1:1 row count with `raw.*`, standardized column names/types (including fixing `product_name_lenght` -> `product_name_length`, `product_description_lenght` -> `product_description_length`, `TRIM`/`UPPER` state, normalized lowercase ASCII city alongside raw city), plus boolean `is_valid` and nullable `rejection_reason` (`VARCHAR`, pipe-delimited codes when multiple rules fail) and `raw_payload` (`JSON`) for every row.
  - `int_olist__geolocation_dedup`: 1 deterministic row per valid `zip_code_prefix` (median `lat`/`lng`, mode normalized `city`/`state`, plus `source_row_count` for reconciliation).
  - `int_olist__products_translated`: joins valid `stg_olist__products` with `stg_olist__category_translation`, mapping missing categories to `'unknown'` and providing explicit fallback English translations for the untranslated Portuguese categories (`pc_gamer` -> `'pc_gamer'`, `portateis_cozinha_e_preparadores_de_alimentos_e_cafe` -> `'kitchen_and_food_processors'`) with boolean `is_fallback_translation`.
  - `int_olist__order_payments_agg` and `int_olist__order_reviews_agg`: strictly 1 row per `order_id` (aggregating `total_payment_value`, `payment_installments_max`, `payment_types_count`, `primary_payment_type`; and `avg_review_score`, `review_count`).

- [ ] **Step 1: Write failing singular test `dbt_project/tests/assert_staging_preserves_raw_row_counts.sql`**

Query `UNION ALL` comparing `COUNT(*)` of each `source('raw', t)` vs `ref('stg_olist__' ~ t)` and returning any table where counts differ.

- [ ] **Step 2: Run dbt test to verify it fails before models exist**

Run: `uv run dbt test --select assert_staging_preserves_raw_row_counts --project-dir dbt_project --profiles-dir dbt_project`
Expected: FAIL (missing `stg_olist__*` relations).

- [ ] **Step 3: Implement all 9 `stg_olist__*.sql` models**

Apply the exact rules derived from Task 2 profiling (`docs/01_profiling.md`):
- Cast timestamps/numerics cleanly (`DECIMAL(12,2)` for `price`, `freight_value`, `payment_value`).
- Respect business context: missing `order_delivered_customer_date` is valid when `order_status != 'delivered'`, and rejected (`DELIVERED_WITHOUT_DELIVERY_DATE`) when `order_status = 'delivered'`.
- Flag chronological anomalies (`DELIVERED_BEFORE_PURCHASE`, `DELIVERED_BEFORE_CARRIER` — decide per Task 2 findings whether flagged or quarantined consistently with `docs/02_design_and_rules.md`), non-positive weights/prices (`NON_POSITIVE_WEIGHT`, `INVALID_PRICE`, `NEGATIVE_FREIGHT`), invalid payment types/values (`NOT_DEFINED_PAYMENT`, `NON_POSITIVE_PAYMENT`), and geolocation outside Brazil bbox (`OUTSIDE_BRAZIL_BBOX`: `lat NOT BETWEEN -34.0 AND 5.5 OR lng NOT BETWEEN -74.0 AND -34.0`).
- Preserve `_dlt_load_id` on every staging model for incremental lineage.

- [ ] **Step 4: Implement all 4 `int_olist__*.sql` models**

Implement `int_olist__geolocation_dedup`, `int_olist__products_translated`, `int_olist__order_payments_agg`, and `int_olist__order_reviews_agg` per the Interfaces block (ensuring deterministic ordering/tie-breaking so repeated runs produce identical output).

- [ ] **Step 5: Run `transform` models and row-preservation test**

Run: `uv run dbt run --select transform --project-dir dbt_project --profiles-dir dbt_project && uv run dbt test --select assert_staging_preserves_raw_row_counts --project-dir dbt_project --profiles-dir dbt_project`
Expected: All 13 `transform` models succeed; `assert_staging_preserves_raw_row_counts` PASSES.

- [ ] **Step 6: Write `docs/02_design_and_rules.md`**

Document the 3-layer ELT architecture diagram (Mermaid), ELT vs ETL justification pointing to DuckDB as the transformation engine, and a 1:1 rule mapping table for every problem identified in `docs/01_profiling.md` (rule + business justification + repair vs quarantine classification).

- [ ] **Step 7: Commit**

```bash
git add dbt_project/models/transform/ dbt_project/tests/assert_staging_preserves_raw_row_counts.sql docs/02_design_and_rules.md
git commit -m "feat: implement dbt transform layer and Task 2 design docs"
```

---

### Task 4: `CLEAN` Layer (8 Entities + Enriched + Quarantine) and Quality Gate (`dbt test`)

**Files:**
- Create: `dbt_project/models/clean/clean_orders.sql`
- Create: `dbt_project/models/clean/clean_order_items.sql`
- Create: `dbt_project/models/clean/clean_products.sql`
- Create: `dbt_project/models/clean/clean_customers.sql`
- Create: `dbt_project/models/clean/clean_sellers.sql`
- Create: `dbt_project/models/clean/clean_order_payments.sql`
- Create: `dbt_project/models/clean/clean_order_reviews.sql`
- Create: `dbt_project/models/clean/clean_geolocation.sql`
- Create: `dbt_project/models/clean/clean_order_items_enriched.sql`
- Create: `dbt_project/models/clean/quarantine_records.sql`
- Create: `dbt_project/models/clean/schema.yml`
- Create: `dbt_project/tests/assert_row_count_reconciliation.sql`
- Create: `dbt_project/tests/assert_financial_sums_reconciliation.sql`
- Create: `dbt_project/tests/assert_no_fanout_in_enriched.sql`
- Test: `tests/test_clean_reconciliation.py`

**Interfaces:**
- Consumes: `stg_olist__*` and `int_olist__*` from Task 3.
- Produces:
  - 8 clean entity tables in schema `clean` (transactional models `clean_orders`, `clean_order_items`, `clean_order_payments`, `clean_order_reviews`, and `clean_order_items_enriched` configured as `materialized='incremental'`, `incremental_strategy='delete+insert'`, with explicit `unique_key`; reference models `clean_products`, `clean_customers`, `clean_sellers`, `clean_geolocation` as `table` or `incremental` `delete+insert`).
  - `clean.clean_order_items_enriched` at grain `(order_id, order_item_id)` joining `clean_order_items`, `clean_orders`, `clean_products`, `clean_customers`, `clean_sellers`, `clean_geolocation` (customer & seller coordinates), `int_olist__order_payments_agg`, and `int_olist__order_reviews_agg`.
  - `clean.quarantine_records` (materialized as `table` rebuilt deterministically from `stg_olist__*` + FK cascade checks, keyed by deterministic `quarantine_id`, columns: `quarantine_id`, `source_table`, `record_key`, `rejection_reason`, `raw_payload`, `loaded_at`) capturing every rejected row across all 9 sources (including FK cascade rejections — e.g., an `order_item` whose parent `order` was quarantined must itself be quarantined with `PARENT_ORDER_QUARANTINED` so `clean` FK relationships hold 100% AND reconciliation stays exact!).

- [ ] **Step 1: Write failing reconciliation tests (`dbt_project/tests/` + `tests/test_clean_reconciliation.py`)**

Create 3 dbt singular tests:
- `assert_row_count_reconciliation.sql`: verifies `count(raw) == count(clean) + count(quarantine)` for every non-deduplicated table, and `count(raw.geolocation) == sum(clean_geolocation.source_row_count) + count(quarantine where source_table='raw.geolocation')`.
- `assert_financial_sums_reconciliation.sql`: verifies `SUM(price)` and `SUM(freight_value)` in `raw.order_items` equals `clean_order_items` + quarantined `order_items`, and `SUM(payment_value)` in `raw.order_payments` equals `clean_order_payments` + quarantined `order_payments` (tolerance `0.00`).
- `assert_no_fanout_in_enriched.sql`: verifies `COUNT(*)` and `SUM(price)`, `SUM(freight_value)` of `clean_order_items_enriched` exactly equal `clean_order_items`.

Create `tests/test_clean_reconciliation.py` with Review Focus item 4 pinning test:
- `test_enriched_preserves_item_sums_with_multi_payment_orders`: loads a synthetic 1-order dataset with 2 `order_items`, 3 `order_payments` rows, and 2 `order_reviews` rows into a temp DuckDB via `load_olist_raw`, runs `dbt build` with `OLIST_DB_PATH=<tmp_db>`, and asserts `clean_order_items_enriched` has exactly 2 rows and exact `SUM(price)` / `SUM(freight_value)` matching `raw.order_items`.

- [ ] **Step 2: Run pytest to verify failure before `clean` models exist**

Run: `uv run pytest tests/test_clean_reconciliation.py -v`
Expected: FAIL (`clean_order_items_enriched` does not exist / dbt build fails).

- [ ] **Step 3: Implement all 10 models in `dbt_project/models/clean/` and `schema.yml`**

Implement:
- Incremental models (`delete+insert`) for transactional entities (`clean_orders`, `clean_order_items`, `clean_order_payments`, `clean_order_reviews`, `clean_order_items_enriched`) filtering `{% if is_incremental() %}` by `_dlt_load_id NOT IN (SELECT DISTINCT _dlt_load_id FROM {{ this }})` (or recomputing affected `order_id`s cleanly so partial updates never leave stale rows).
- Explicit FK cascade check: rows referencing a quarantined parent (`order_id`, `product_id`, `customer_id`, `seller_id`) are routed out of `clean` into `quarantine_records` with `PARENT_<ENTITY>_QUARANTINED`.
- `clean/schema.yml` with `severity: error` tests: `unique` + `not_null` on all PKs (compound PKs via `dbt_expectations.expect_compound_columns_to_be_unique`), `relationships` on all FKs, and `dbt_expectations` numeric/domain checks (`price > 0`, `freight_value >= 0`, `review_score` in `1..5`, Brazil bbox on `clean_geolocation`, no NULL `product_category_name_english`).

- [ ] **Step 4: Run `dbt build` on real `data/olist.duckdb` and pytest**

Run: `uv run dbt build --exclude source:raw --project-dir dbt_project --profiles-dir dbt_project && uv run pytest tests/test_clean_reconciliation.py -v`
Expected: All `transform`, `clean`, and reconciliation tests PASS with 0 errors; pytest PASSES.

- [ ] **Step 5: Commit**

```bash
git add dbt_project/models/clean/ dbt_project/tests/ tests/test_clean_reconciliation.py
git commit -m "feat: implement clean layer, quarantine table, and dbt quality gate"
```

---

### Task 5: Batch 1/2 Split, Idempotency Testing, Verification Reporter, and 1-Click `Makefile` (Task 4)

**Files:**
- Create: `pipelines/split_batches.py`
- Create: `pipelines/verify_pipeline.py`
- Create: `Makefile`
- Test: `tests/test_batches_and_idempotency.py`

**Interfaces:**
- Consumes: `data/raw/*.csv`, `pipelines/load_olist.py::load_olist_raw`, and `dbt_project/` (`OLIST_DB_PATH`).
- Produces:
  - `split_into_batches(raw_dir: Path, batches_dir: Path, cutoff_date: str = "2018-01-01") -> dict[str, dict[str, int]]` creating `batches_dir/batch_1/` (`order_purchase_timestamp < cutoff_date`) and `batches_dir/batch_2/` (`order_purchase_timestamp >= cutoff_date`) with matching `order_items`, `order_payments`, `order_reviews`, `customers` and copied/linked reference CSVs (`products`, `sellers`, `category_translation`, `geolocation`). Raises `ValueError` if any `orders` row has unparseable/NULL timestamp or if `batch_1 + batch_2 != raw` for any split table.
  - `collect_metrics(db_path: Path) -> dict[str, Any]` returning row counts for `raw.*`, `clean.*`, `clean.quarantine_records` (by `source_table` & `rejection_reason`), and exact decimal sums (`price`, `freight_value`, `payment_value`) across `raw`, `clean`, and `quarantine`.
  - `assert_idempotent(before: dict[str, Any], after: dict[str, Any]) -> None` raising `AssertionError` with exact diff if any metric changes.
  - CLI entrypoints: `python -m pipelines.split_batches`, `python -m pipelines.verify_pipeline [--db-path ...] [--compare-snapshot ...]`
  - `Makefile` targets: `setup`, `split-batches`, `load-full`, `profile`, `run-batch1`, `run-batch2`, `verify`, `test-idempotency`, `demo-reset`.

- [ ] **Step 1: Write failing tests in `tests/test_batches_and_idempotency.py`**

Write tests using `tmp_path` synthetic fixtures:
- `test_split_batches_partitions_by_cutoff_without_row_loss`: creates orders in 2017-12-31 23:59:59 and 2018-01-01 00:00:00 (boundary check!) with linked items/payments/reviews/customers, calls `split_into_batches`, asserts exact partitioning and `batch_1 + batch_2 == raw`.
- `test_batch2_rerun_is_strictly_idempotent` (Review Focus item 5): runs `load_olist_raw(batch_1)` + `dbt build` -> records `m1` -> runs `load_olist_raw(batch_2)` + `dbt build` -> records `m2` -> asserts `m2` contains combined data with no duplicates -> re-runs `load_olist_raw(batch_2)` + `dbt build` -> records `m3` -> calls `assert_idempotent(m2, m3)` and asserts `m2` equals a full single-shot load from `raw`.

- [ ] **Step 2: Run pytest to verify failure**

Run: `uv run pytest tests/test_batches_and_idempotency.py -v`
Expected: FAIL (`ModuleNotFoundError: No module named 'pipelines.split_batches'`).

- [ ] **Step 3: Implement `pipelines/split_batches.py`, `pipelines/verify_pipeline.py`, and `Makefile`**

Implement both Python modules with clean CLI flags (`argparse`) and `rich` table formatting in `verify_pipeline.py` (readable live during the 6-minute demo!), plus `Makefile` wrapping `uv run` commands so the entire pipeline and idempotency test run with single commands.

- [ ] **Step 4: Run unit tests to verify pass**

Run: `uv run pytest tests/test_batches_and_idempotency.py -v`
Expected: 2 PASSED.

- [ ] **Step 5: Run full real-data batch 1 -> batch 2 -> batch 2 idempotency verification**

Run: `make test-idempotency`
Expected: Splits real 9 Olist CSVs into `data/batches/batch_1` and `data/batches/batch_2`, runs `batch_1`, runs `batch_2`, runs `batch_2` again, passes all `dbt test` gates, and prints `IDEMPOTENCY CHECK: PASSED` with identical row counts and sums between run 2 and run 3 (and identical to full load).

- [ ] **Step 6: Commit**

```bash
git add pipelines/split_batches.py pipelines/verify_pipeline.py Makefile tests/test_batches_and_idempotency.py
git commit -m "feat: add batch splitting, idempotency tests, verifier, and Makefile"
```

---

### Task 6: Final Documentation, Live-Demo Runbook, and Submission Verification (Task 5 & ePortal)

**Files:**
- Create: `docs/03_verification_and_batches.md`
- Create: `docs/04_demo_runbook.md`
- Modify: `README.md`

**Interfaces:**
- Consumes: real outputs from `make verify`, `make test-idempotency`, `uv run dbt test`, and `docs/01_profiling.md` + `docs/02_design_and_rules.md`.
- Produces: complete submission-ready documentation in `docs/` and reproducible `README.md` matching every ePortal requirement in `LAB_07.pdf` p. 4.

- [ ] **Step 1: Write `docs/03_verification_and_batches.md`**

Include actual measured tables from Task 5 real-data runs:
- Before vs after row counts (`raw` vs `clean` vs `quarantine_records` vs `geolocation` deduplication reduction).
- Financial reconciliation (`SUM(price)`, `SUM(freight_value)`, `SUM(payment_value)` in `raw`, `clean`, `quarantine`).
- PK uniqueness and FK integrity test summary (`dbt test` pass counts).
- Batch 1 vs Batch 1+2 vs Batch 1+2+2 (re-run) comparison table.
- Technical explanation of how `dlt` (`write_disposition="merge"`, `_dlt_load_id`, state tracking, `replace` for PK-less `geolocation`) and `dbt` (`materialized='incremental'`, `unique_key`, `delete+insert`) guarantee incremental loading and idempotency.

- [ ] **Step 2: Write `docs/04_demo_runbook.md`**

Structure directly to the 15-minute schedule in `LAB_07.pdf` Task 5 (with suggested split for 3–4 teammates):
- 3 min: `dlt + dbt + DuckDB` overview, ELT vs ETL, 3-layer diagram.
- 4 min: top profiling issues + business context + repair vs quarantine rules.
- 6 min: exact live demo sequence (`make demo-reset` pre-loaded to `batch_1` before presentation -> show `make verify` -> run `make run-batch2` live -> run `make verify` showing combined counts/sums -> re-run `make run-batch2` proving idempotency -> inspect `clean.quarantine_records` and `dbt docs` lineage).
- 2 min: concrete pros and limitations of `dlt + dbt` observed during implementation (including `dbt_profiler`/DuckDB findings, schema evolution, testing ergonomics, lack of visual GUI vs git/CI advantages).

- [ ] **Step 3: Update `README.md` with complete quickstart and `Makefile` reference**

Ensure a reviewer/instructor cloning the repo and dropping the Olist CSVs into `data/raw/` can reproduce the entire project with `uv sync && make setup && make test-idempotency`.

- [ ] **Step 4: Run full clean-slate verification and git hygiene check**

Run: `uv run pytest -v && make test-idempotency && git status --ignored`
Expected:
- All pytest suites PASS.
- `make test-idempotency` PASSES end-to-end on real Olist data.
- `git status` shows zero tracked CSV, ZIP, Parquet, or `.duckdb` files.

- [ ] **Step 5: Commit**

```bash
git add docs/03_verification_and_batches.md docs/04_demo_runbook.md README.md
git commit -m "docs: add verification report, live demo runbook, and reproduction guide"
```

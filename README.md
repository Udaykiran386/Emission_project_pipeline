# Emissions ETL Pipeline (Databricks + PySpark)
 
One scenario, built from scratch: **20 industrial facilities report daily fuel use. Turn the messy readings into trusted CO2 emission tables.** No medallion layers - just plain folders: `raw -> staging -> output`.
 
## Project files
| File | Purpose |
|---|---|
| `01_generate_raw_data.py` | Creates the raw source files (dirty CSV, JSON, reference CSV) |
| `02_emissions_etl_pipeline.py` | The full ETL pipeline (Databricks notebook format) |
 
## Run it on Databricks
1. **Create a Volume** (SQL editor or a notebook cell):
```sql
CREATE VOLUME IF NOT EXISTS workspace.default.emissions_project;
```
   Path becomes `/Volumes/workspace/default/emissions_project`. If your catalog or schema is different, change `BASE_PATH` and `CATALOG_SCHEMA` in the config cell of notebook 2 (and `BASE_PATH` in notebook 1).
2. **Import both `.py` files** into your workspace (Workspace > Import). They open as notebooks because of the `# Databricks notebook source` header.
3. Run **notebook 1** once. It writes the raw files into `raw/`.
4. Run **notebook 2** top to bottom. Re-running is safe (`overwrite`).
5. Query the results:
```sql
SELECT * FROM workspace.default.emissions_monthly_facility ORDER BY facility_id, year_month;
```
 
## Folder layout created
```
emissions_project/
  raw/        emissions_readings.csv, facilities.json, emission_factors.csv   (source, never edited)
  staging/    readings/, facilities/, emission_factors/                        (same data as Parquet)
  rejected/   readings/                                                        (bad rows + reject_reason)
  output/     daily/, monthly_facility/, country_sector/, fuel_by_country/,
              facility_day_rolling/, export_monthly_facility_csv/
```
 
## The dirty data and how each problem is fixed
| Problem in raw data | Fix in the pipeline | PySpark tool |
|---|---|---|
| Duplicate records | keep one per `record_id` | `dropDuplicates` |
| `" fac_003 "`, `fac_003` | trim + upper | `trim`, `upper` |
| `Natural Gas`, `NATURAL_GAS`, `  natural gas ` | lower, trim, spaces -> `_` | `lower`, `regexp_replace` |
| 3 date formats | try each format, take first that works | `coalesce` + `try_to_timestamp` |
| `"1,234.5"`, `"N/A"`, `""` | strip commas, safe cast | `regexp_replace`, `try_cast` |
| `-999`, negative quantity | treat as missing | `when` |
| Missing quantity | impute with median per facility + fuel, flag `is_imputed` | `percentile_approx`, `coalesce` |
| Unknown facility id | send to `rejected/` with reason | left join + `when` |
 
## Everything the pipeline demonstrates
- **Read:** explicit schema, CSV, multiline JSON
- **Convert:** CSV -> Parquet, Delta, CSV export
- **Column ops:** `withColumn`, `select`, `drop`, `cast`, `when/otherwise`, string/date functions
- **Joins:** left join, `broadcast` for small tables
- **Aggregations:** `groupBy().agg()`, `countDistinct`, `pivot`
- **Window functions:** `lag`, running total, rolling 7-day average, `dense_rank`
- **UDF** (and the faster built-in alternative), **Spark SQL** on a temp view
- **Quality checks:** row-count reconciliation, null checks, negative checks, duplicate check
- **Write:** `partitionBy`, write modes, `saveAsTable`
## Concepts to learn from this project
- **ETL vs ELT:** this is ETL (transform in Spark, then load final tables). For ELT you would load raw data into a table first and do the transforms with SQL inside the warehouse.
- **Why Parquet/Delta over CSV:** typed, compressed, columnar. Delta adds transactions and time travel.
- **Why read as strings first:** bad values become visible nulls instead of crashing the job.
- **Why keep `rejected/`:** nothing disappears silently; you can fix the source and replay.
- **Idempotent:** running the job twice gives the same result, because the writes use `overwrite`.
## Next steps (once this makes sense)
1. Schedule notebook 2 as a **Databricks Job** (daily).
2. Switch `overwrite` to **incremental** loads with `MERGE INTO` on `record_id`.
3. Replace the Python UDF with the built-in `when` version and compare speed.
4. Add a dashboard on `emissions_monthly_facility` (Databricks SQL).
 

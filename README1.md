# DLT hands-on: sales pipeline on Databricks Free Edition

A complete, parameterized **Bronze → Silver → Gold** pipeline with CSV input, change data capture (CDC), data quality rules, and monitoring.

> **Name note:** Delta Live Tables (DLT) is now called **Lakeflow Spark Declarative Pipelines**. In the UI you will see *Pipelines* / *ETL pipeline*. The code here uses the current `from pyspark import pipelines as dp` (older code uses `import dlt`; it still works).

> **Honest status:** I checked the Python syntax, JSON/YAML, and worked out the expected results from the CSVs by hand. I could not run it on a live Databricks workspace from here, so if a menu name differs slightly on your screen, follow the intent of the step.

---

## 1. What you will build

```
CSV files in a Volume                 Pipeline (serverless)                         Tables (workspace.dlt_demo_dev)
-----------------------      ---------------------------------------      -----------------------------------------
orders/*.csv          ──►  orders_bronze ──► orders_silver ──┐              orders_bronze      (raw strings)
                                  └──────► orders_quarantine │              orders_silver      (typed, validated)
customers/*.csv       ──►  customers_bronze ► customers_changes (view)      orders_quarantine  (rejected rows)
 (INSERT/UPDATE/DELETE)                          └─ AUTO CDC ─► customers_silver   (current state)
                                                         │
                                     orders_silver + customers_silver ──► daily_sales_by_city_gold
                                                                     └──► top_customers_gold
```

| Layer | Table | Type | What it does |
|---|---|---|---|
| Bronze | `orders_bronze`, `customers_bronze` | streaming table | Auto Loader reads only **new** CSV files; no cleaning |
| Silver | `orders_silver` | streaming table | Casts types, applies quality rules |
| Silver | `orders_quarantine` | streaming table | Keeps rows that failed a DROP rule |
| Silver | `customers_changes` | temporary view | Cleans the CDC feed (not saved as a table) |
| Silver | `customers_silver` | streaming table | AUTO CDC (SCD type 1): latest row per customer, deletes applied |
| Gold | `daily_sales_by_city_gold`, `top_customers_gold` | materialized view | Business aggregates |

## 2. Project files

```
dlt_sales_demo/
├── README.md                          <- this guide
├── data/                              <- sample CSVs (the setup notebook already embeds them)
│   ├── orders/orders_2026-01-01.csv       batch 1 (6 rows: 1 bad quantity, 1 odd status)
│   ├── orders/orders_2026-01-02.csv       batch 2 (5 rows: 1 missing order_id, 1 cancelled)
│   ├── customers/customers_batch1.csv     5 INSERTs
│   └── customers/customers_batch2.csv     1 UPDATE, 1 DELETE, 1 INSERT
├── setup/
│   ├── 01_setup_and_sample_data.py    <- notebook: creates schema + volume, writes CSVs (batch 1 or 2)
│   └── 02_monitoring_queries.sql      <- event log queries for monitoring
├── pipeline/                          <- PIPELINE SOURCE CODE (Python)
│   ├── 01_bronze.py
│   ├── 02_silver.py
│   └── 03_gold.py
├── pipeline_sql/sales_pipeline.sql    <- optional: same pipeline in SQL
└── config/
    ├── pipeline_settings_dev.json     <- pipeline settings (what you type in the UI)
    ├── pipeline_settings_prod.json
    └── databricks.yml                 <- optional: deploy with Asset Bundles (CLI)
```

## 3. Parameters (pipeline Configuration)

Set these in the pipeline's **Settings → Configuration**. The code reads them with `spark.conf.get("key")` (Python) or `${key}` (SQL).

| Key | Example value | Used in | Effect |
|---|---|---|---|
| `demo.source_path` | `/Volumes/workspace/dlt_demo/landing` | `01_bronze.py` | Where the CSV folders `orders/` and `customers/` live |
| `demo.min_order_amount` | `0` | `02_silver.py` | Orders with `line_total` below this are **dropped** |
| `demo.top_n` | `3` | `03_gold.py` | Number of customers in `top_customers_gold` |

Two more things are parameters in the pipeline settings, not in the code: the **default catalog** and **default schema** (`workspace` / `dlt_demo_dev`). Code uses bare table names, so changing the schema moves all tables, which is how dev and prod differ.

---

## 4. Step by step

### Step 1: Get Databricks Free Edition
1. Sign up at **signup.databricks.com** (choose the Free Edition) and log in.
2. Free Edition is **serverless only** and allows **one active pipeline at a time**. Compute may stop for the day if you exceed the fair-use quota; your data stays.

### Step 2: Put the project in your workspace
1. Left sidebar → **Workspace** → your user folder → **Create → Folder** → name it `dlt_sales_demo`.
2. Inside it create folders `setup` and `pipeline`.
3. Upload files: in each folder use **⋮ / Create → Import** and upload:
   - `setup/01_setup_and_sample_data.py` (opens as a notebook)
   - `pipeline/01_bronze.py`, `02_silver.py`, `03_gold.py` (may show as files or notebooks; both work as pipeline source)
   
   *(Alternative: create new files/notebooks and paste the code.)*

### Step 3: Create the sample data (batch 1)
1. Open the **01_setup_and_sample_data** notebook, attach **Serverless** compute.
2. Leave the widgets at `catalog=workspace`, `schema=dlt_demo`, `volume=landing`, `batch=1`, `reset=no`.
   *(Check **Catalog** in the sidebar: if your default catalog is not `workspace`, type your catalog name.)*
3. **Run all**. It prints the landing path and lists `orders_2026-01-01.csv` and `customers_batch1.csv`.

### Step 4: Create the pipeline
1. Sidebar → **Jobs & Pipelines** → **Create → ETL pipeline**.
2. **Name:** `sales_dlt_dev`. **Default catalog:** `workspace`. **Default schema:** `dlt_demo_dev` (create it if the dialog offers; otherwise the pipeline creates tables in the schema you can pick).
3. Choose **Add existing assets**: set the **pipeline root folder** and **source code** to your `dlt_sales_demo/pipeline` folder (all 3 `.py` files).
4. Open **Settings** (gear) and check:
   - Compute: **Serverless**
   - Pipeline mode: **Triggered**
   - **Configuration → Add configuration**: add the three keys from section 3.
   *(`config/pipeline_settings_dev.json` shows the same settings in JSON form; use it as a checklist.)*
5. **Save**.

### Step 5: Validate, then run
1. Click **Dry run**. It checks the code and dependency graph without touching data. Fix any errors it shows.
2. Click **Run pipeline**. The graph appears; each table turns green when done.

**Expected after the first run (batch 1):**

| Table | Rows | Why |
|---|---|---|
| `orders_bronze` | 6 | all raw lines |
| `orders_silver` | 5 | order 5005 has quantity −1, so it is dropped |
| `orders_quarantine` | 1 | order 5005 |
| `customers_silver` | 5 | customers 1001 to 1005 |
| `daily_sales_by_city_gold` | 4 | Pune 67,999 (2 orders), Mumbai 998, Bengaluru 1,499, Chennai 5,397 |
| `top_customers_gold` | 3 | Asha 67,999, Meera 5,397, Sneha 1,499 |

In the pipeline's bottom panel open **Tables → orders_silver** to see the expectation `valid_status`: 1 record failed (order 5006 has status `LOST`). It is a warning, so the row is still kept.

### Step 6: Query the results
In a notebook or SQL editor:
```sql
SELECT * FROM workspace.dlt_demo_dev.orders_silver ORDER BY order_id;
SELECT * FROM workspace.dlt_demo_dev.orders_quarantine;
SELECT * FROM workspace.dlt_demo_dev.customers_silver ORDER BY customer_id;
SELECT * FROM workspace.dlt_demo_dev.daily_sales_by_city_gold ORDER BY order_date, city;
```

### Step 7: Simulate new data (batch 2) and re-run
1. In the setup notebook change the widget **batch = 2** and run all. Batch 1 files stay; two new files arrive.
2. Back in the pipeline click **Run pipeline** again.

**Expected after the second run:**

| Table | Rows | What you should notice |
|---|---|---|
| `orders_bronze` | 11 | only the 5 **new** rows were read (Auto Loader is incremental) |
| `orders_silver` | 9 | the row with a missing `order_id` was dropped |
| `orders_quarantine` | 2 | orders 5005 and the one without an id |
| `customers_silver` | 5 | 1002 moved to **Pune** (UPDATE), 1005 **removed** (DELETE), 1006 added |
| `daily_sales_by_city_gold` | 4 | Bengaluru 1/1 (1 order, 1,499); Pune 1/1 (3 orders, 68,997); Bengaluru 1/2 (1 order, 1,996); Pune 1/2 (2 orders, 59,499) |
| `top_customers_gold` | 3 | Asha 69,498; Rahul 58,998; Sneha 3,495 |

Mumbai and Chennai disappear from Gold because the CDC feed changed the customer's city and deleted another customer. The materialized view recomputes correctly.

### Step 8: Experiments (each teaches one concept)

| Experiment | How | What you learn |
|---|---|---|
| **Change a parameter** | Settings → Configuration → `demo.top_n` = `2`, run | Gold changes without any code edit |
| **Raise the minimum order** | Set `demo.min_order_amount` = `2000`. Streaming tables only process *new* data, so in the graph select `orders_silver` and `orders_quarantine` and choose **Run with full refresh** | Parameters feed expectations; full refresh recomputes from Bronze |
| **Make a rule fail the update** | In `02_silver.py` change `@dp.expect_all_or_drop(DROP_RULES)` to `@dp.expect_all_or_fail(DROP_RULES)` and run | The update stops; see the error in the **Issues** pane. Revert afterwards |
| **Idempotency** | Run again with no new files | Zero new rows; nothing duplicates |
| **SQL version** | Create a second pipeline using `pipeline_sql/sales_pipeline.sql` instead of the Python files | Same result, declarative SQL. Free Edition allows one active pipeline, so delete or stop the first |

### Step 9: Monitor
1. **UI:** *Jobs & Pipelines → sales_dlt_dev*. The page shows the graph, run history, and per table the rows written and expectation results. If something fails, open the **Issues** pane and use **View logs**.
2. **Event log with SQL:** copy your **pipeline ID** from the pipeline settings/URL, paste it into `setup/02_monitoring_queries.sql` and run the queries: update history, rows per table, passed/failed per expectation, errors.
3. **Notifications:** in Settings add an email for failures (see `notifications` in the JSON files).

### Step 10: Schedule (optional)
In the pipeline editor click **Schedule** → set a daily time. This creates a Lakeflow Job with a pipeline task. (Scheduling limits on Free Edition may apply. If unavailable, continue running manually.)

### Step 11: Dev vs prod (concept)
`pipeline_settings_prod.json` differs from dev only in **schema** (`dlt_demo_prod`), **development: false**, stricter parameters (`min_order_amount` 100, `top_n` 10) and more alerts. Same code, different configuration. With one active pipeline on Free Edition, treat it as reference.

### Step 12: Deploy with code (optional)
`config/databricks.yml` is an Asset Bundle that defines the same pipeline plus a scheduled job with dev/prod targets. Requires the Databricks CLI configured for your workspace. I could not confirm bundle support on Free Edition, so treat this as optional.

### Step 13: Clean up
Delete the pipeline (Jobs & Pipelines → ⋮ → Delete), then use the commented clean-up cell at the bottom of the setup notebook.

---

## 5. How the code maps to concepts

| Concept | Where |
|---|---|
| Incremental file ingestion (Auto Loader) | `01_bronze.py` → `format("cloudFiles")` |
| Streaming table | `@dp.table` + `readStream` |
| Materialized view | `@dp.materialized_view` + `spark.read` (`03_gold.py`) |
| Expectations: drop / warn / fail | `@dp.expect_all_or_drop`, `@dp.expect_all`, `@dp.expect_all_or_fail` |
| Quarantine pattern | `orders_quarantine` selects rows that fail the DROP rules |
| CDC / SCD type 1 | `dp.create_auto_cdc_flow(...)`; set `stored_as_scd_type=2` to keep history |
| Temporary view | `@dp.temporary_view` (`customers_changes`) |
| Parameters | `spark.conf.get("demo.…")` |

> **SCD type 2 tip:** if you switch to `stored_as_scd_type=2`, `customers_silver` gets `__START_AT` and `__END_AT` columns, and Gold should join only current rows (`WHERE __END_AT IS NULL`).

## 6. Troubleshooting

| Symptom | Likely cause and fix |
|---|---|
| `Spark config … demo.source_path not found` | Add the configuration key in pipeline settings (section 3) |
| `Path does not exist: /Volumes/...` | Setup notebook not run with batch 1, or catalog/schema/volume names differ from `demo.source_path` |
| Table defined twice error | Python files and the SQL file are both in the pipeline source. Use one set |
| `cannot import name 'pipelines'` | Runtime too old: use `import dlt` and `@dlt.table` instead, or use serverless |
| Second run shows no new rows | No new files. Auto Loader only reads files it has not seen. Run the setup notebook with batch 2 |
| Cannot start a second pipeline | Free Edition allows one active pipeline. Stop or delete the other |
| `event_log()` permission error | Only the pipeline owner can query it by default |
| Compute unavailable | Free Edition daily fair-use quota reached. Try later; data is kept |

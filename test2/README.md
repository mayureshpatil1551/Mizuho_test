# Retail DLT pipeline: Landing → Bronze → Silver → Gold (3 CSV sources)

Pipeline name: `retail_dlt_dev`. Works on Databricks Free Edition (serverless).

> DLT (Delta Live Tables) is now called **Lakeflow Spark Declarative Pipelines**. The UI says *ETL pipeline*; the code uses `from pyspark import pipelines as dp`.
>
> **Honest status:** the Python compiles, the CSVs match the setup notebook, and every expected number below comes from a simulation of the logic. It has not been run on a live workspace by me, so read any error message you get and send it to me.

---

## 1. The big picture

```
LANDING (Volume)              BRONZE (raw)          SILVER (clean)                 GOLD (business)
workspace.retail_raw.landing
 ├─ customers/customers_001.csv ─► customers_bronze ─► customers_clean (view) ─AUTO CDC─► customers_silver ─┐
 ├─ products/products_001.csv   ─► products_bronze  ─► products_silver ─────────────────────────────────────┤
 └─ orders/orders_001.csv       ─► orders_bronze    ─► orders_silver ───────────────────────────────────────┤
                                                    └► orders_quarantine (rejected rows)                    │
                                                                                                            ▼
                                                      order_details_gold (orders + customer + product, net_amount)
                                                         ├─► daily_sales_by_category_gold
                                                         ├─► product_performance_gold
                                                         └─► top_customers_gold
```

| Layer | Meaning here | Tables |
|---|---|---|
| **Landing** | Raw files exactly as delivered, in a Unity Catalog Volume. Not a table | 3 CSV folders |
| **Bronze** | Same data as a table: all text, plus source file and load time | `customers_bronze`, `products_bronze`, `orders_bronze` |
| **Silver** | Correct types, tidy text, bad rows dropped or flagged, duplicates resolved | `customers_silver`, `products_silver`, `orders_silver`, `orders_quarantine` |
| **Gold** | Joined and aggregated for reports | `order_details_gold` + 3 summary tables |

## 2. The 3 source files (batch 1)

| File | Rows | Deliberate problems (so you can see the pipeline cope) |
|---|---|---|
| `customers/customers_001.csv` | 7 | `asha patil` lowercase, email with capitals and a trailing space; customer 2003 appears **twice** (Bengaluru, then Hyderabad with a later `updated_at`); one row with **no customer_id** |
| `products/products_001.csv` | 6 | Webcam `P105` has price **0.00** |
| `orders/orders_001.csv` | 11 | 9005 quantity **-1**; 9008 discount **150%**; one row with **no order_id**; 9007 product `P999` does **not exist**; 9010 status `shipped` in lowercase; 9011 status `LOST` (not a valid status) |

Batch 2 (optional, later): `customers_002.csv` (Rahul moves to Pune, new customer Karan) and `orders_002.csv` (3 new orders).

## 3. Parameters (Pipeline settings → Configuration)

| Key | Value to use | Read in | Effect |
|---|---|---|---|
| `retail.source_path` | `/Volumes/workspace/retail_raw/landing` | `01_bronze.py` | Where the 3 folders live |
| `retail.min_quantity` | `1` | `02_silver.py` | Orders with quantity below this are dropped |
| `retail.top_n` | `3` | `03_gold.py` | Rows in `top_customers_gold` |

## 4. Step by step

### Step 1: Create the landing zone and the 3 files (once)
1. **Workspace → Create → Notebook**. Name it `01_setup_and_sample_data`. Attach **Serverless**.
2. Open `setup/01_setup_and_sample_data.py` from the zip in a text editor, copy everything, paste into the notebook's first cell. (Or use **Import** on the file; it contains `# Databricks notebook source`, so it opens as a notebook with separate cells.)
3. Widgets: `catalog=workspace`, `schema=retail_raw`, `volume=landing`, **`batch=1`**, `reset=no`. If your default catalog is not `workspace` (check **Catalog**), type yours.
4. **Run all**. You should see 3 files written. It also creates the schema `retail_dlt` where the pipeline will write its tables.

*Prefer to create the files yourself?* In **Catalog → workspace → retail_raw → landing** create folders `customers`, `products`, `orders` and upload each CSV into its folder. The setup notebook still creates the schemas and volume for you, so run it anyway.

### Step 2: Create the pipeline
1. Sidebar **Jobs & Pipelines → Create → ETL pipeline**.
2. Name **`retail_dlt_dev`**, default catalog **`workspace`**, default schema **`retail_dlt`**.
3. Choose to start with an empty/Python project. The editor opens with a `transformations` folder holding an empty `my_transformation.py`.

> Free Edition allows one active pipeline. If it refuses to start because your older `sales_dlt_dev` pipeline exists, stop or delete that one first.

### Step 3: Paste the 3 code files
In the left file tree, inside **`transformations`**:
1. Click the empty `my_transformation.py`, paste the contents of `transformations/01_bronze.py`, then rename the file to `01_bronze.py` (⋮ next to the file → **Rename**).
2. ⋮ on the `transformations` folder → **Create → Python file** → `02_silver.py` → paste `02_silver.py`.
3. Same for `03_gold.py`.

The tree must end up as `transformations/01_bronze.py, 02_silver.py, 03_gold.py` (ignore the `tests` folder).

### Step 4: Add the parameters
Gear icon (top right) → **Settings** → **Configuration** → add the 3 keys from section 3. Confirm **Serverless** compute and **Triggered** mode. Save.

### Step 5: Dry run, then run
1. **Dry run** checks the code and dependency graph without loading data. Fix any red errors.
2. **Run pipeline**. Watch the graph: bronze → silver → gold tables turn green.

### Step 6: Check the results of batch 1

| Table | Expected rows | Why |
|---|---|---|
| `customers_bronze` / `products_bronze` / `orders_bronze` | 7 / 6 / 11 | every raw line |
| `customers_silver` | 5 | blank id skipped; 2003 appears once (**Hyderabad**, the later update) |
| `products_silver` | 5 | Webcam dropped (price 0) |
| `orders_silver` | 8 | 3 rows dropped |
| `orders_quarantine` | 3 | orders 9005, 9008 and the one with no order_id |
| `order_details_gold` | 7 | order 9007 disappears (unknown product `P999`) |
| `daily_sales_by_category_gold` | 5 | see below |
| `product_performance_gold` | 5 | one row per product sold |
| `top_customers_gold` | 3 | `retail.top_n` = 3 |

In the pipeline's bottom panel open **Tables → orders_silver → Data quality**: expectation `valid_status` shows **1 failed** (order 9011, `LOST`). It is a warning, so the row stays.

Values you can verify (`net_amount` = quantity × unit_price × (1 − discount%)):

| order_date | category | orders | units | revenue |
|---|---|---|---|---|
| 2026-01-01 | Accessories | 2 | 3 | 2,422.05 |
| 2026-01-01 | Electronics | 1 | 1 | 49,500.00 |
| 2026-01-02 | Electronics | 1 | 1 | 12,999.00 |
| 2026-01-03 | Accessories | 1 | 1 | 2,999.00 |
| 2026-01-03 | Electronics | 1 | 2 | 23,398.20 |

`top_customers_gold`: Asha Patil (Pune) 62,499.00 · Vikram Singh (Delhi) 23,398.20 · Meera Nair (Chennai) 2,999.00.
Order 9006 is CANCELLED, so it is excluded from all summaries.

Query them in a notebook or SQL editor:
```sql
SELECT * FROM workspace.retail_dlt.orders_quarantine;
SELECT * FROM workspace.retail_dlt.order_details_gold ORDER BY order_id;
SELECT * FROM workspace.retail_dlt.daily_sales_by_category_gold ORDER BY order_date, category;
```

### Step 7: Batch 2 (shows incremental loading and CDC)
1. Re-run the setup notebook with **`batch=2`** (2 new files appear in `customers/` and `orders/`).
2. **Run pipeline** again.

| Table | Expected | Notice |
|---|---|---|
| `customers_bronze` | 9 | only the 2 new rows were read |
| `orders_bronze` | 14 | only the 3 new rows were read |
| `customers_silver` | 6 | Rahul is now **Pune**; Karan added |
| `orders_silver` | 11 | 3 new valid orders |
| `order_details_gold` | 10 | |
| `daily_sales_by_category_gold` | 8 | new dates 2026-01-04 and 2026-01-05 |

`top_customers_gold` becomes: Asha Patil 64,744.50 · Karan Shah (Ahmedabad) 55,000.00 · Vikram Singh 23,398.20.
Run again with no new files: nothing changes (no duplicates).

### Step 8: Experiments

| Try this | How | You learn |
|---|---|---|
| Change a parameter | Set `retail.top_n` = `5`, run | Gold changes without code edits |
| Stricter rule | Set `retail.min_quantity` = `2`. Streaming tables only process new data, so select `orders_silver` and `orders_quarantine` in the graph and choose **Run with full refresh** (expect 3 rows in silver, 8 in quarantine on batch 1 only) | Parameters feed expectations; full refresh recomputes from Bronze |
| Fail on bad data | In `02_silver.py` change `@dp.expect_all_or_drop(ORDER_DROP_RULES)` to `@dp.expect_all_or_fail(ORDER_DROP_RULES)`, run | The update stops; the **Issues** panel explains. Change it back |
| See lineage | Click a table in the graph, or Catalog → table → Lineage | Which sources feed each Gold table |

### Step 9: Monitor
- **UI:** *Jobs & Pipelines → retail_dlt_dev*: run history, graph, rows written, data-quality counts. Use **Issues** and **View logs** on failures.
- **SQL event log:** put your pipeline ID (from the settings/URL) into `setup/02_monitoring_queries.sql` and run it: update history, rows per table, passed/failed per expectation, errors.

### Step 10: Schedule (optional)
Click **Schedule** in the editor and pick a daily time. Free Edition may limit scheduling; if so, run manually.

### Step 11: Clean up
Delete the pipeline, then use the commented clean-up cell at the bottom of the setup notebook.

---

## 5. What each code file does

| File | Key ideas |
|---|---|
| `01_bronze.py` | Auto Loader (`cloudFiles`) reads only new files; adds `_source_file` and `_ingest_ts`; one table per source |
| `02_silver.py` | `try_cast` for safe typing; `customers_clean` temporary view + `create_auto_cdc_flow` (latest `updated_at` wins, SCD type 1); expectations (`expect_or_drop`, `expect_all_or_drop`, `expect_all`); quarantine table |
| `03_gold.py` | Materialized views; joins; `net_amount`; aggregates; `top_n` from a parameter |

`config/pipeline_settings_dev.json` and `..._prod.json` show the same settings as JSON (reference; you set them in the UI). Prod differs only in schema, development flag, `top_n` and alerts.

## 6. Troubleshooting

| Symptom | Fix |
|---|---|
| Config key `retail.source_path` not found | Add it under Settings → Configuration (Step 4) |
| `Path does not exist: /Volumes/...` | Setup notebook not run with `batch=1`, or catalog/schema/volume differs from `retail.source_path` |
| `cannot import name 'pipelines'` | Use `import dlt` and `@dlt.table`, or use serverless compute |
| Table defined twice | A leftover file (for example `my_transformation.py`) defines the same table. Rename or delete it |
| No new rows on re-run | No new files. Auto Loader only reads files it has not seen. Run setup with `batch=2` |
| Gold row counts lower than expected | Joins drop orders with unknown customer or product (order 9007). That is intended |
| Cannot start pipeline | Free Edition: one active pipeline. Stop or delete the other |
| Event log permission error | Only the pipeline owner can query it by default |

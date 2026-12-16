# DLT presentation: speaker script

## Slide 1: Delta Live Tables (DLT)

Hello everyone. Today we will understand Delta Live Tables, or DLT, in Databricks. We will start with what it is and why we use it, then look at the architecture and the Bronze, Silver and Gold layers. After that we will build the same pipeline in Python and in SQL, and finish with how to create, run and monitor it. By the end, you should be able to read a DLT pipeline and build a simple one yourself.

## Slide 2: Agenda

Here is the plan. First, what DLT is and why it exists. Second, the architecture and the medallion layers. Third and fourth, one complete example pipeline for sales orders and customers, first in Python and then in SQL, so you can compare them line by line. Finally, the practical side: creating the pipeline in the workspace, running it, and checking that it is healthy.

## Slide 3: What is DLT?

DLT is a declarative way to build data pipelines. In a normal PySpark job, you write every step: read the data, transform it, write it, manage the checkpoint, and decide which job runs first. In DLT you only describe the result. For example, you say: this table is the cleaned version of that table. Databricks reads all your definitions, understands the dependencies, and runs them in the right order. One important point: Databricks has renamed DLT to Lakeflow Spark Declarative Pipelines. People still say DLT in projects and interviews, so I will use both. Old code with import dlt still works.

## Slide 4: Why DLT, and why in Databricks?

Why do we need it? In traditional pipelines a lot of code is not business logic. It is plumbing: ordering the jobs, tracking what was already loaded, writing MERGE statements for changes, checking data quality and logging. DLT gives these as built-in features. Why is it usually seen in Databricks? Because Databricks built it, and the managed service is tightly connected with Delta Lake, Auto Loader, Unity Catalog and serverless compute. The basic declarative pipeline idea has also been contributed to open-source Apache Spark, but features like AUTO CDC with the create_auto_cdc_flow API and expectations are Databricks extensions.

## Slide 5: DLT architecture

This is the big picture. On the left are sources such as files in cloud storage, Kafka or existing Delta tables. Data flows through Bronze, Silver and Gold, and then to reports, machine learning or applications. In the middle is the pipeline engine. When you start an update, it first reads all your source files and builds a graph of which table depends on which. Then it starts compute and runs the flows in that order, running independent tables in parallel. Underneath, Delta Lake stores the data, Unity Catalog governs it and tracks lineage, and the event log records everything that happened.

## Slide 6: Building blocks

These are the words you must know. A streaming table reads only new data, so it suits ingestion and large append-only sources. A materialized view holds the result of a query and stays consistent with its inputs, so it suits joins and aggregations. A temporary view is just a helper step and is not saved in the catalog. A flow is the actual movement of data into a table. An expectation is a quality rule. And the pipeline is the container that holds all of these. A simple way to remember: streaming table for new rows, materialized view for correct totals.

## Slide 7: Bronze, Silver and Gold

The medallion architecture improves data quality step by step. Bronze is the raw copy. We keep it close to the source so that if our logic has a bug, we can rebuild from it. Silver is the trusted layer: types are correct, invalid records are handled, and inserts, updates and deletes are applied. Gold is shaped for the business, for example revenue per city per day. In our demo, orders and customer changes land in Bronze, get cleaned in Silver, and are joined into one Gold table.

## Slide 8: Python: orders, Bronze to Silver

Now the Python version. We import pipelines as dp. In older code you will see import dlt and @dlt.table, which is the same idea. The function returns a DataFrame, and DLT creates the table from it. We never call write or start a stream ourselves. On the left, Bronze uses Auto Loader, the cloudFiles format, to pick up only new JSON files, and adds the file path and load time for traceability. On the right, Silver reads Bronze as a stream, casts the types, and applies three rules: fail the update if the order ID is missing, drop rows with a non-positive amount, and only record a warning if the customer ID is missing.

## Slide 9: Python: customer CDC and Gold

Customer data arrives as change records: insert, update and delete, each with a sequence number. Instead of writing a MERGE, we create an empty streaming table and attach an AUTO CDC flow. We tell it the key, the column that gives the correct order, and which rows mean delete. It also handles out-of-order records using the sequence number. SCD type 1 keeps only the latest value; changing it to 2 keeps history. In older code this was called apply_changes. Finally, Gold is a materialized view that joins the two Silver tables and calculates revenue and order count per city per day. Notice it uses spark.read, not readStream.

## Slide 10: SQL: orders, Bronze to Silver

This is the same pipeline in SQL. CREATE OR REFRESH STREAMING TABLE is the SQL version of dp.table with a streaming read. read_files with the STREAM keyword uses Auto Loader. In Silver, expectations are written as constraints inside the table definition. ON VIOLATION FAIL UPDATE stops the run, ON VIOLATION DROP ROW removes the record, and if we write no action, the row is kept and only counted. The STREAM keyword before orders_bronze means: process only the new rows. Use either the Python files or the SQL files in one pipeline for these tables, not both, because each table can be defined only once.

## Slide 11: SQL: customer CDC and Gold

For customer changes, SQL uses CREATE FLOW with AUTO CDC INTO. Read it like a sentence: apply changes into customers_silver from the Bronze stream, match on customer ID, treat DELETE as a delete, order by sequence number, drop the technical columns and store as SCD type 1. In older code this was APPLY CHANGES INTO. The Gold table is a normal aggregate query written as a materialized view. So which should you choose? SQL is shorter and easier for analysts. Python is better when you need loops, reusable functions or complex logic. A pipeline can contain both SQL and Python files.

## Slide 12: Data quality with expectations

Expectations are one of the most useful features. Each rule has a name and a boolean condition. There are three actions. Warn keeps the row and counts it. Drop removes it. Fail stops the update, which you use when continuing would damage downstream data. The pass and fail counts appear in the pipeline screen and in the event log. Remember that dropped rows are not stored anywhere automatically. If the business wants to see rejected records, build a quarantine table.

## Slide 13: Create a pipeline

To create a pipeline, click New and then ETL pipeline. Give it a name and pick the default catalog and schema; all tables will be created there unless you specify otherwise. Add your source files. This code is not run cell by cell like a notebook, the pipeline reads the whole set of files together. In the settings choose compute. Serverless is the easiest because there is no cluster to size. Then do a dry run. It catches syntax errors, missing tables and dependency problems before any data is processed.

## Slide 14: Run a pipeline

Once the dry run passes, click Run pipeline. You can also run a single file or table while developing. Be careful with full refresh: it rebuilds tables from the source, so if old files or Kafka messages are no longer available, you can lose history. Triggered mode is like a batch job: it processes what is new and shuts down. Continuous mode runs all the time and costs more, so use it only when the business needs very fresh data. For production, schedule it through a job and keep the code in Git.

## Slide 15: Monitor a pipeline

Monitoring has two levels. In the UI, open Jobs and Pipelines and select your pipeline. The graph shows which table is running, finished or failed, and each table shows row counts and quality results. If something fails, start with the Issues pane and open the logs. For deeper analysis, query the event log with SQL. This query shows passed and failed records for every expectation. By default only the pipeline's run-as user can query it. Teams often build a dashboard or alerts on top of this.

## Slide 16: Key takeaways

To summarise: in DLT we declare what we want and the engine does the orchestration. Streaming tables process new data and materialized views keep results correct. The medallion layers improve quality step by step. AUTO CDC handles inserts, updates and deletes, and expectations protect data quality. Always dry run first, then run and monitor. A good use case is a repeatable ingestion and transformation pipeline. If you need very custom control, such as arbitrary writes to external systems, a regular Spark job may still be a better choice. Thank you, I am happy to take questions.

# Databricks notebook source
# MAGIC %run ../setup/data_generator

# COMMAND ----------

# MAGIC %run ../setup/bootstrap_helpers

# COMMAND ----------

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs
from pyspark.sql.functions import col, row_number
from pyspark.sql import Window

catalog = helios_identity()
username = spark.sql("SELECT current_user()").first()[0]
w = WorkspaceClient()

_ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
tasks_dir = _ctx.notebookPath().get().rsplit("/", 1)[0]
job_name = f"helios_medallion_{catalog}"


def nb_task(key, notebook, deps=None):
    return jobs.Task(
        task_key=key,
        notebook_task=jobs.NotebookTask(notebook_path=f"{tasks_dir}/{notebook}", source=jobs.Source.WORKSPACE),
        depends_on=[jobs.TaskDependency(task_key=d) for d in (deps or [])],
        max_retries=2, min_retry_interval_millis=30_000,
    )


tasks = [nb_task("task_bronze", "Bronze"),
         nb_task("task_silver", "Silver", ["task_bronze"]),
         nb_task("task_scd", "SCD", ["task_bronze"]),
         nb_task("task_gold", "GOLD", ["task_silver", "task_scd"])]

for existing in w.jobs.list(name=job_name): # replace any existing Job of this name
    w.jobs.delete(job_id=existing.job_id)
job_id = w.jobs.create(
    name=job_name, tasks=tasks, max_concurrent_runs=1,
    schedule=jobs.CronSchedule(quartz_cron_expression="0 0 6 * * ?", timezone_id="UTC",
                               pause_status=jobs.PauseStatus.PAUSED),
    email_notifications=jobs.JobEmailNotifications(on_failure=[username]),
).job_id
print(f"Job {job_id} created at required state: {job_name}")
# Land the source for the Job to process (the Job tasks are pure ETL and do not land anything themselves).
# for layer in ["helios_bronze", "helios_silver", "helios_gold"]:
#     reset_schema(catalog, layer)
# clear_landing(catalog)
# ensure_landing(catalog, up_to_batch=3)

# # Resolve the workspace folder of this notebook so the Job can point at the sibling job_tasks notebooks.
# _ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
# print(f"{_ctx}")
# res = _ctx.notebookPath().get().rsplit("/", 1)[0]
# print(f"{res}")
# tasks_dir = _ctx.notebookPath().get().rsplit("/", 1)[0]
# job_name = f"helios_medallion_{catalog}"


# def find_job():
#     """Look the Job up by name, so the self checks pass whether you built it with the SDK or in the UI."""
#     return next(iter(w.jobs.list(name=job_name)), None)

# COMMAND ----------

clear_landing(catalog)
for layer in ["helios_bronze", "helios_silver", "helios_gold"]:
    reset_schema(catalog, layer)
print("Landing cleared and medallion schemas reset. Starting from an empty slate.")

# COMMAND ----------

def check_medallion(catalog, b):
    """Reconcile the medallion against the landed source after batch b, and assert the invariants."""
    silver = f"{catalog}.helios_silver"
    gold   = f"{catalog}.helios_gold"
    root   = f"/Volumes/{catalog}/helios_raw/helios_landing"

    landed = (
        spark.read.option("recursiveFileLookup", "true").json(f"{root}/order_lines")
        .select(col("order_line_id").cast("string").alias("order_line_id"),
                col("line_ts").cast("timestamp").alias("line_ts"),
                col("quantity").cast("int").alias("quantity"),
                col("product_id").cast("string").alias("product_id"))
    )
    latest = Window.partitionBy("order_line_id").orderBy(col("line_ts").desc_nulls_last())
    deduped = landed.withColumn("_rn", row_number().over(latest)).filter("_rn = 1").drop("_rn")
    expected_clean = deduped.filter("quantity IS NOT NULL AND quantity > 0 AND product_id IS NOT NULL").count()

    lines = spark.table(f"{silver}.silver_order_lines")
    fact  = spark.table(f"{gold}.fact_order_lines")
    price = spark.table(f"{silver}.silver_price_scd")

    check(f"[batch {b}] silver_order_lines matches the clean source", expected_clean, lines.count())
    check(f"[batch {b}] no duplicate order_line_id in silver", lines.count(), lines.select("order_line_id").distinct().count())
    check(f"[batch {b}] fact matches the clean line count", expected_clean, fact.count())
    check(f"[batch {b}] fact did not fan out", fact.count(), fact.select("order_line_id").distinct().count())
    check(f"[batch {b}] every line is priced", 0, fact.filter("price_sk IS NULL").count())
    check(f"[batch {b}] one current price per product", 0,
          price.filter("is_current").groupBy("product_id").count().filter("count <> 1").count())

# COMMAND ----------

gold = f"{catalog}.helios_gold"

# A plain reporting query (a display, not pipeline logic): revenue and margin by date.
summary = f"""
    SELECT d.date,
           ROUND(SUM(f.gross_amount), 0) AS revenue,
           ROUND(SUM(f.margin), 0)       AS margin
    FROM {gold}.fact_order_lines f
    JOIN {gold}.dim_date d ON f.date_key = d.date_key
    GROUP BY d.date
    ORDER BY d.date
"""

for b in range(1, 6):
    print(f"\n===== batch {b} =====")
    generate_batch(catalog, batch=b)                  # the source drops batch b
    run = w.jobs.run_now(job_id=job_id).result()      # run the orchestrated Job, wait for it
    check_true(f"[batch {b}] the Job run finished SUCCESS",
               run.state.result_state == jobs.RunResultState.SUCCESS)
    if b != 1:
        check_medallion(catalog, b)                        # reconcile the medallion to the source
        display(spark.sql(summary))
    else:
        print("No silver or gold tables yet, so no silver/gold check or summary")  
    

# COMMAND ----------


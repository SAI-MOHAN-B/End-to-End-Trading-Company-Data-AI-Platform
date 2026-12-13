# Databricks notebook source
# MAGIC %run ../setup/data_generator

# COMMAND ----------

# MAGIC %run ../setup/bootstrap_helpers

# COMMAND ----------

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import pipelines
from pyspark.sql.functions import col
import time

catalog = helios_identity()
w = WorkspaceClient()

# Clean slate, then land batches one to three (the full data every layer needs: CDC history, the price
# incident, tier promotions and returns). One pipeline builds all three layers, and Gold goes to the one
# canonical helios_gold schema, the same target the Section 3 Jobs build writes, so reset all three.
for layer in ["helios_bronze", "helios_silver"]:
    reset_schema(catalog, layer)
spark.sql(f"DROP SCHEMA IF EXISTS {catalog}.helios_gold CASCADE")
spark.sql(f"CREATE SCHEMA {catalog}.helios_gold")
clear_landing(catalog)
ensure_landing(catalog, up_to_batch=3)

# This lab's pipeline source notebooks (earlier layers provided complete; this layer is your worksheet).
_ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
_dir = _ctx.notebookPath().get().rsplit("/", 1)[0]
src_dir = f"{_dir}/4_6_pipeline_source"
source_notebooks = ["4_6_bronze", "4_6_silver"]
pipeline_name = f"helios_lsdp_{catalog}"


def find_pipeline():
    matches = w.pipelines.list_pipelines(filter=f"name LIKE '{pipeline_name}'")
    return next((p for p in matches if p.name == pipeline_name), None)


def run_pipeline():
    """Trigger an update on the pipeline and wait for it to finish. Returns the terminal state."""
    pid = find_pipeline().pipeline_id
    update_id = w.pipelines.start_update(pipeline_id=pid).update_id
    terminal = {"COMPLETED", "FAILED", "CANCELED"}
    while True:
        update = w.pipelines.get_update(pipeline_id=pid, update_id=update_id).update
        state = update.state.value if update.state else "PENDING"
        if state in terminal:
            return state
        time.sleep(15)


# One pipeline per type on Free Edition, so replace any existing pipeline of this name, then create one
# pointing at this lab's source notebooks (the engine parses them together and wires the graph by name).
existing = find_pipeline()
if existing:
    w.pipelines.delete(pipeline_id=existing.pipeline_id)
libraries = [pipelines.PipelineLibrary(notebook=pipelines.NotebookLibrary(path=f"{src_dir}/{nb}"))
             for nb in source_notebooks]
pipeline_id = w.pipelines.create(
    name=pipeline_name, serverless=True, continuous=False,
    catalog=catalog, schema="helios_bronze",
    configuration={"helios.catalog": catalog},
    libraries=libraries,
).pipeline_id
print(f"Created pipeline {pipeline_id}: {pipeline_name}, pointing at {len(source_notebooks)} source notebook(s)")

# COMMAND ----------

print("Pipeline run:", run_pipeline())

# COMMAND ----------

from pyspark.sql.functions import explode, from_json, expr, sum as sum_
from pyspark.sql.types import ArrayType, StructType, StructField, StringType, IntegerType
silver = f"{catalog}.helios_silver"
lines = spark.table(f"{silver}.silver_order_lines")
check("silver_order_lines has no duplicate order_line_id",
      lines.count(), lines.select("order_line_id").distinct().count())
rule = "quantity IS NULL OR quantity <= 0 OR product_id IS NULL"
check("no dirty rows survive in silver_order_lines", 0, lines.filter(rule).count())
q = spark.table(f"{silver}.silver_order_lines_quarantine")
check("the quarantine holds only dirty rows", 0, q.filter(f"NOT ({rule})").count())
check_true("the quarantine captured some dirty rows", q.count() > 0)

# Event log: the two drop expectations dropped exactly the rows now in the quarantine table.
pid = find_pipeline().pipeline_id
events = spark.sql(f"SELECT * FROM event_log('{pid}')")
latest = (events.filter("event_type = 'create_update'")
          .orderBy(col("timestamp").desc()).select(col("origin.update_id").alias("uid")).first())
uid = latest["uid"] if latest else None
exp_schema = ArrayType(StructType([
    StructField("name", StringType()),
    StructField("dataset", StringType()),
    StructField("passed_records", IntegerType()),
    StructField("failed_records", IntegerType()),
]))
dropped = (events.filter((col("event_type") == "flow_progress") & (col("origin.update_id") == uid))
           .select(explode(from_json(expr("details:flow_progress:data_quality:expectations"), exp_schema)).alias("e"))
           .filter("e.name IN ('positive_quantity','product_present')")
           .agg(sum_("e.failed_records").alias("f")).first()["f"]) or 0
check("the event log drop count equals the quarantine table count", q.count(), int(dropped))

returns = spark.table(f"{silver}.silver_returns")
check("every silver return points at a real order line", 0,
      returns.select("order_line_id").join(lines.select("order_line_id"), "order_line_id", "left_anti").count())
check_true("the reference dimensions and inventory exist",
           all(spark.catalog.tableExists(f"{silver}.{t}") for t in
               ["silver_products", "silver_categories", "silver_suppliers", "silver_warehouses", "silver_inventory"]))

# COMMAND ----------


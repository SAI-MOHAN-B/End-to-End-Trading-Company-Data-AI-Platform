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
src_dir = f"{_dir}/4_8_pipeline_source"
source_notebooks = ["4_8_bronze", "4_8_silver", "4_8_scd", "4_8_gold"]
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

silver = f"{catalog}.helios_silver"
gold = f"{catalog}.helios_gold"
lines = spark.table(f"{silver}.silver_order_lines")
fol = spark.table(f"{gold}.fact_order_lines")
check("fact_order_lines is one row per line (no fan out)",
      fol.count(), fol.select("order_line_id").distinct().count())
check("fact_order_lines matches the clean silver lines", lines.count(), fol.count())
check("every line is priced by the point in time join", 0, fol.filter("price_sk IS NULL").count())
ol = fol.filter("order_line_id = 'OL-1-000001'").first()
check("OL-1-000001 is priced point in time at 10184.99", "10184.99", str(ol["unit_price"]))
check("OL-1-000001 uses the 2257-03-01 price version", "PRD-017_22570301", ol["price_sk"])
check("order_status is null or a valid lifecycle status", 0,
      fol.filter("order_status IS NOT NULL AND order_status NOT IN "
                 "('PLACED','PAID','PICKED','SHIPPED','DELIVERED','BACKORDERED','CANCELLED','RETURNED')").count())

fr = spark.table(f"{gold}.fact_returns")
check("fact_returns is one row per return", fr.count(), fr.select("return_id").distinct().count())
check("every return has a refund amount", 0, fr.filter("refund_amount IS NULL").count())
check_true("the conformed and SCD Type 2 dimensions exist",
           all(spark.catalog.tableExists(f"{gold}.{t}") for t in
               ["dim_product", "dim_supplier", "dim_warehouse", "dim_category", "dim_date",
                "dim_customer"]))

# COMMAND ----------


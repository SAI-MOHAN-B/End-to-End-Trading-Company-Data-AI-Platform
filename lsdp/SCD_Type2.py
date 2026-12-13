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
src_dir = f"{_dir}/4_7_pipeline_source"
source_notebooks = ["4_7_bronze", "4_7_silver", "4_7_scd"]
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

catalog = helios_identity()

# COMMAND ----------

from pyspark.sql.functions import row_number
from pyspark.sql import Window
silver = f"{catalog}.helios_silver"
bronze = f"{catalog}.helios_bronze"

orders = spark.table(f"{silver}.silver_orders")
check("silver_orders is one row per order_id", orders.count(), orders.select("order_id").distinct().count())
check_true("the CDC op flag is not in silver_orders", "op" not in orders.columns)
oid = "ORD-000001"
s_status = orders.filter(f"order_id = '{oid}'").first()["status"]
b_latest = (spark.table(f"{bronze}.bronze_orders").filter(f"order_id = '{oid}'")
            .orderBy(col("change_seq").cast("long").desc()).first())
check(f"{oid} reflects its latest CDC status", b_latest["status"], s_status)
latest_change = (spark.table(f"{bronze}.bronze_orders")
                 .withColumn("_rn", row_number().over(
                     Window.partitionBy("order_id").orderBy(col("change_seq").cast("long").desc())))
                 .filter("_rn = 1"))
deleted = latest_change.filter("op = 'DELETE'").select("order_id")
check("no soft deleted order survives in silver_orders", 0,
      orders.select("order_id").join(deleted, "order_id", "inner").count())

# Price SCD Type 2 conformed in Silver: silver_price_versions carries the engine's __START_AT/__END_AT, and the
# silver_price_scd MV maps them to the contract columns (effective_from/effective_to, is_current) with a price_sk.
price = spark.table(f"{silver}.silver_price_scd")
check_true("silver_price_scd carries the conformed contract columns",
           {"price_sk", "effective_from", "effective_to", "is_current"}.issubset(set(price.columns)))
check("exactly one current price version per product", 0,
      price.filter("is_current").groupBy("product_id").count().filter("count > 1").count())
prd7 = price.filter("product_id = 'PRD-007'")
check("PRD-007 has two price versions by batch three", 2, prd7.count())
check("PRD-007 current price is the incident mispricing 3435.30", 3435.30,
      float(prd7.filter("is_current").first()["unit_price"]))

# Customer tier SCD Type 2.
cust = spark.table(f"{silver}.silver_customer_scd")
check("exactly one open version per customer", 0,
      cust.filter("__END_AT IS NULL").groupBy("customer_id").count().filter("count <> 1").count())
c33 = cust.filter("customer_id = 'CUST-0033'")
check("CUST-0033 has two tier versions", 2, c33.count())
check("CUST-0033 current tier is TRADE", "TRADE", c33.filter("__END_AT IS NULL").first()["tier"])

# COMMAND ----------


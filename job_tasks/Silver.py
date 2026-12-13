# Databricks notebook source
# MAGIC %skip
# MAGIC %run ./setup/data_generator

# COMMAND ----------

# MAGIC %run ../setup/bootstrap_helpers

# COMMAND ----------

import pyspark
from pyspark.sql.functions import col,row_number
from pyspark.sql import Window
from delta.tables import DeltaTable


# COMMAND ----------

# MAGIC %run ./Bronze

# COMMAND ----------

def upsert(source, table, keys):
    """Create the target if needed, then MERGE the source into it on the key(s). Idempotent and incremental."""
    keys = [keys] if isinstance(keys, str) else keys
    source.limit(0).write.format("delta").mode("ignore").saveAsTable(table)
    condition = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (DeltaTable.forName(spark, table).alias("t")
        .merge(source.alias("s"), condition)
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())

# COMMAND ----------

catalog = "labs_bmohan048"
bronze = f"{catalog}.helios_bronze"
silver = f"{catalog}.helios_silver"
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.helios_silver.checkpoints")
checkpoints = f"/Volumes/{catalog}/helios_silver/checkpoints"

def to_silver_order_lines(micro_batch,_batch_id):
    # keep one row per order line the most recent by timestamp
    latest_per_line = Window.partitionBy("order_line_id").orderBy(col("line_ts").desc_nulls_last())
    deduped = (
        micro_batch
        .withColumn("_rn",row_number().over(latest_per_line))
        .filter(col("_rn") == 1)
        .drop("_rn")
    )
    breaks_contract = col("quantity").isNull() | (col("quantity") <= 0) | col("product_id").isNull()
    clean = deduped.filter(~breaks_contract)
    quarantine = deduped.filter(breaks_contract)
    upsert(clean,f"{silver}.silver_order_lines","order_line_id")
    upsert(quarantine,f"{silver}.quarantine_order_lines","order_line_id")

#Type every column explicily as we need the raw stream (JSON delivered them all as strings
typed_stream = (
    spark.readStream.table(f"{bronze}.bronze_order_lines")
    .select(col("order_line_id").cast("string").alias("order_line_id"),
            col("order_id").cast("string").alias("order_id"),
            col("product_id").cast("string").alias("product_id"),
            col("customer_id").cast("string").alias("customer_id"),
             col("warehouse_id").cast("string").alias("warehouse_id"),
            col("quantity").cast("int").alias("quantity"),
            col("line_ts").cast("timestamp").alias("line_ts")
           
        )
            
            )
(
    typed_stream.writeStream
    .foreachBatch(to_silver_order_lines)
    .option("checkpointLocation",f"{checkpoints}/silver_order_lines")
    .trigger(availableNow=True)
    .start()
    .awaitTermination()
)


# COMMAND ----------

catalog = "labs_bmohan048"
silver = f"{catalog}.helios_silver"
lines = spark.table(f"{silver}.silver_order_lines")
quarantine = spark.table(f"{silver}.quarantine_order_lines")

rule = "quantity IS NULL OR quantity <= 0 OR product_id IS NULL"

check("one row per order_line_id (no duplicates)", lines.count(), lines.select("order_line_id").distinct().count())
check("quantity is typed as an int", "int", dict(lines.dtypes)["quantity"])
check("line_ts is typed as a timestamp", "timestamp", dict(lines.dtypes)["line_ts"])
check("no clean row breaks the quantity or product rule", 0, lines.filter(rule).count())
check("every quarantined row really breaks a rule", 0, quarantine.filter(f"NOT ({rule})").count())

# COMMAND ----------

# Silver Order Reduce:reduce the CDC feed to the Current State
bronze = f"{catalog}.helios_bronze"
silver = f"{catalog}.helios_silver"
latest_per_order = Window.partitionBy("order_id").orderBy(col("change_seq").desc())
latest_change = (
    spark.read.table(f"{bronze}.bronze_orders")
    .select(col("order_id").cast("string").alias("order_id"),
            col("customer_id").cast("string").alias("customer_id"),
            col("warehouse_id").cast("string").alias("warehouse_id"),
            col("channel").cast("string").alias("channel"),
            col("order_ts").cast("timestamp").alias("order_ts"),
            col("status").cast("string").alias("status"),
            col("op").cast("string").alias("op"),
            col("change_seq").cast("long").alias("change_seq"),
            col("change_ts").cast("timestamp").alias("change_ts")          
        )
    .withColumn("_rn",row_number().over(latest_per_order))
    .filter(col("_rn") == 1)
    .drop("_rn")
            
            
            )
# silver holds everything expect theh CDC
silver_cols = ["order_id","customer_id","warehouse_id","channel","order_ts","status","change_seq","change_ts"]
# A latest change of DELETE means the order was cancelled and purged ; everything else is a live order
to_remove = latest_change.filter(col("status") == "DELETE").select("order_id")
to_upsert = latest_change.filter(col("status") != "DELETE").select(*silver_cols)
upsert(to_upsert,f"{silver}.silver_orders","order_id")
(
    DeltaTable.forName(spark,f"{silver}.silver_orders").alias("t")
    .merge(to_remove.alias("s"),"t.order_id = s.order_id")
    .whenMatchedDelete()
    .execute()
)

# COMMAND ----------

# MAGIC %skip
# MAGIC silver = f"{catalog}.helios_silver"
# MAGIC bronze = f"{catalog}.helios_bronze"
# MAGIC orders = spark.table(f"{silver}.silver_orders")
# MAGIC
# MAGIC check("one row per order_id", orders.count(), orders.select("order_id").distinct().count())
# MAGIC check_true("the CDC op flag was not carried into Silver", "op" not in orders.columns)
# MAGIC check("change_seq is typed as bigint", "bigint", dict(orders.dtypes)["change_seq"])
# MAGIC
# MAGIC # Prove "latest change wins" without pinning a status: Silver's change_seq for a known order equals the
# MAGIC # maximum change_seq for that order in Bronze (cast, since Bronze is still string typed).
# MAGIC from pyspark.sql.functions import max as max_
# MAGIC oid = "ORD-000001"
# MAGIC silver_seq = orders.filter(f"order_id = '{oid}'").first()["change_seq"]
# MAGIC bronze_seq = (spark.table(f"{bronze}.bronze_orders")
# MAGIC               .filter(f"order_id = '{oid}'")
# MAGIC               .agg(max_(col("change_seq").cast("long"))).first()[0])
# MAGIC check(f"{oid} reflects its latest change_seq", bronze_seq, silver_seq)

# COMMAND ----------

# MAGIC %skip
# MAGIC silver = f"{catalog}.helios_silver"
# MAGIC returns = spark.table(f"{silver}.silver_returns")
# MAGIC lines = spark.table(f"{silver}.silver_order_lines")
# MAGIC
# MAGIC check("return_ts is typed as a timestamp", "timestamp", dict(returns.dtypes)["return_ts"])
# MAGIC check("every return points at a real order line", 0,
# MAGIC       returns.select("order_line_id").join(lines.select("order_line_id"), "order_line_id", "left_anti").count())
# MAGIC joined = returns.alias("r").join(lines.alias("l"), col("r.order_line_id") == col("l.order_line_id"))
# MAGIC check("every return is dated after its line", 0, joined.filter("r.return_ts <= l.line_ts").count())

# COMMAND ----------

table_name = "labs_bmohan048.helios_bronze.bronze_returns"

if not spark.catalog.tableExists(table_name):
    print(f"Table {table_name} does not exist. Skipping this cell.")

else:
    ref = spark.sql(f"""
        SELECT COUNT(*) 
        FROM {table_name}
    """).first()[0]

    if ref > 0:
        print("Returns data already exists. Skipping this cell.")
    else:
        print("Returns table is empty. Proceeding...")

        # Place your remaining code here

# COMMAND ----------

import pyspark
from pyspark.sql.functions import col,to_timestamp,lit
from pyspark.sql.functions import col,row_number
from delta.tables import DeltaTable
catalog = "labs_bmohan048"
silver = f"{catalog}.helios_silver"
bronze = f"{catalog}.helios_bronze"
# The lines a return can legally point at, with their timestamps
line_ref = spark.read.table(f"{silver}.silver_order_lines").select(col("order_line_id").alias("_ol"),col("line_ts").alias("_line_ts"))
table_name = "labs_bmohan048.helios_bronze.bronze_returns"
if not spark.catalog.tableExists(table_name):
    print(f"Table {table_name} does not exist. Skipping this cell.")

else:
    ref = spark.sql(f"""
        SELECT COUNT(*) 
        FROM {table_name}
    """).first()[0]

    if ref > 0:
        print("Returns data already exists. Skipping this cell.")
        returns = (spark.read.table(f"{bronze}.bronze_returns").select(
        col("return_id").cast("string").alias("return_id"),
        col("order_line_id").cast("string").alias("order_line_id"),
        col("return_ts").cast("timestamp").alias("return_ts"),
        col("quantity").cast("int").alias("quantity"),
        col("reason").cast("string").alias("reason")
    ).join(line_ref,col("order_line_id") == col("_ol"),"left"))
# Valid: Points at a real line and is dated after it.Everything else is quarntined
        keep = col("_line_ts").isNotNull() & (col("return_ts") > col("_line_ts"))
        cols = ["return_id","order_line_id","return_ts","quantity","reason"]
        upsert(returns.filter(keep).select(*cols),f"{silver}.silver_returns","return_id")
        upsert(returns.filter(~keep).select(*cols),f"{silver}.silver_returns_quarantine","return_id")
    else:
        print("Returns table is empty. Proceeding...")

# COMMAND ----------

bronze = f"{catalog}.helios_bronze"
silver = f"{catalog}.helios_silver"


def overwrite(df, table):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)


# products: reference data, one row per product_id, typed.
overwrite(
    spark.read.table(f"{bronze}.bronze_products").select(
        col("product_id").cast("string").alias("product_id"),
        col("sku").cast("string").alias("sku"),
        col("product_name").cast("string").alias("product_name"),
        col("category_id").cast("string").alias("category_id"),
        col("supplier_id").cast("string").alias("supplier_id"),
        col("mass_kg").cast("double").alias("mass_kg"),
        col("hazard_class").cast("string").alias("hazard_class"),
        col("active").cast("boolean").alias("active"),
    ).dropDuplicates(["product_id"]),
    f"{silver}.silver_products")

overwrite(
    spark.read.table(f"{bronze}.bronze_categories").select(
        col("category_id").cast("string").alias("category_id"),
        col("category_name").cast("string").alias("category_name"),
        col("department").cast("string").alias("department"),
    ).dropDuplicates(["category_id"]),
    f"{silver}.silver_categories")

overwrite(
    spark.read.table(f"{bronze}.bronze_suppliers").select(
        col("supplier_id").cast("string").alias("supplier_id"),
        col("supplier_name").cast("string").alias("supplier_name"),
        col("home_region").cast("string").alias("home_region"),
        col("active").cast("boolean").alias("active"),
    ).dropDuplicates(["supplier_id"]),
    f"{silver}.silver_suppliers")

overwrite(
    spark.read.table(f"{bronze}.bronze_warehouses").select(
        col("warehouse_id").cast("string").alias("warehouse_id"),
        col("warehouse_name").cast("string").alias("warehouse_name"),
        col("body").cast("string").alias("body"),
        col("region").cast("string").alias("region"),
        col("uplink_reliability").cast("double").alias("uplink_reliability"),
    ).dropDuplicates(["warehouse_id"]),
    f"{silver}.silver_warehouses")

# inventory: append movement log, upserted on its composite business key.
inventory = (
    spark.read.table(f"{bronze}.bronze_inventory")
    .select(
        col("warehouse_id").cast("string").alias("warehouse_id"),
        col("product_id").cast("string").alias("product_id"),
        col("movement_ts").cast("timestamp").alias("movement_ts"),
        col("delta").cast("int").alias("delta"),
        col("on_hand").cast("int").alias("on_hand"),
    )
    .dropDuplicates(["warehouse_id", "product_id", "movement_ts"])
)
upsert(inventory, f"{silver}.silver_inventory", ["warehouse_id", "product_id", "movement_ts"])

# COMMAND ----------


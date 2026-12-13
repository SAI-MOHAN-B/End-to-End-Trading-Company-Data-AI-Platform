# Databricks notebook source
# MAGIC %skip
# MAGIC %run ./setup/data_generator

# COMMAND ----------

# MAGIC %run ../setup/bootstrap_helpers

# COMMAND ----------

from pyspark.sql.functions import col, concat_ws, date_format, lag, lead
from pyspark.sql import Window
from delta.tables import DeltaTable

# Clean slate: reset Bronze (rebuilt below) and Silver (where the SCD2 dimensions you build live), and re-land
# batches one to three, so price and tier changes are present.
# catalog = helios_identity()
# for layer in ["helios_bronze", "helios_silver"]:
#     reset_schema(catalog, layer)
# clear_landing(catalog)
# ensure_landing(catalog, up_to_batch=3)

# COMMAND ----------

# MAGIC %skip
# MAGIC %run ./Bronze

# COMMAND ----------

catalog = "labs_bmohan048"

# COMMAND ----------

bronze = f"{catalog}.helios_bronze"
silver = f"{catalog}.helios_silver"

# Step 1: build the full price history with a window. Reduce Bronze to the distinct versions, then for each
# product set effective_to to the next version's start (lead) and mark the open one current. Give each a key.
by_product = Window.partitionBy("product_id").orderBy("effective_from")
price_versions = (
    spark.read.table(f"{bronze}.bronze_price_list")
    .select("product_id", "supplier_id",
            col("unit_price").cast("decimal(12,2)").alias("unit_price"),
            col("unit_cost").cast("decimal(12,2)").alias("unit_cost"),
            "currency",
            col("effective_from").cast("date").alias("effective_from"))
    .dropDuplicates(["product_id", "effective_from"])
    .withColumn("effective_to", lead("effective_from").over(by_product))
    .withColumn("is_current", col("effective_to").isNull())
    .withColumn("price_sk", concat_ws("_", col("product_id"), date_format("effective_from", "yyyyMMdd")))
)

# Step 2: create the SCD Type 2 table if it does not exist yet.
price_versions.limit(0).write.format("delta").mode("ignore").saveAsTable(f"{silver}.silver_price_scd")

# Step 3: MERGE the versions in on price_sk: update the ones already there (so a newly closed range is
# refreshed), insert the new ones. One merge, idempotent, touching only what changed.
(DeltaTable.forName(spark, f"{silver}.silver_price_scd").alias("target")
    .merge(price_versions.alias("source"), "target.price_sk = source.price_sk")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute())

# COMMAND ----------

silver = f"{catalog}.helios_silver"
price = spark.table(f"{silver}.silver_price_scd")

check("price_sk is unique", price.count(), price.select("price_sk").distinct().count())
check("exactly one current row per product", 0,
      price.filter("is_current").groupBy("product_id").count().filter("count <> 1").count())
ranges = price.withColumn(
    "next_from", lead("effective_from").over(Window.partitionBy("product_id").orderBy("effective_from")))
check("effective ranges are contiguous and non overlapping", 0,
      ranges.filter("next_from IS NOT NULL AND (effective_to IS NULL OR effective_to <> next_from)").count())
check("PRD-001 has two versions after its price change", 2, price.filter("product_id = 'PRD-001'").count())
from pyspark.sql.functions import min as min_
starts = price.groupBy("product_id").agg(min_("effective_from").alias("first"))
check("every product is priced from the base date", 0, starts.filter("first <> DATE'2257-03-01'").count())

# COMMAND ----------

# Task 2: silver_customer_scd: build the customer dimension as SCD Type 2 (solution)
# EXPAND FOR SOLUTION CODE
# Copy to clipboard
bronze = f"{catalog}.helios_bronze"
silver = f"{catalog}.helios_silver"

# Step 1: build the tier history with a window. A new version starts when a customer's tier differs from the
# previous snapshot (lag); effective_to is the next version's start (lead); the open one is current.
by_customer = Window.partitionBy("customer_id").orderBy("snapshot_date")
customer_versions = (
    spark.read.table(f"{bronze}.bronze_customers")
    .select("customer_id", "customer_name", "customer_type", "tier", "home_warehouse_id",
            col("signup_date").cast("date").alias("signup_date"),
            col("snapshot_date").cast("date").alias("snapshot_date"))
    .dropDuplicates(["customer_id", "snapshot_date"])
    .withColumn("prev_tier", lag("tier").over(by_customer))
    .filter(col("prev_tier").isNull() | (col("tier") != col("prev_tier")))   # keep only the version starts
    .withColumn("effective_to", lead("snapshot_date").over(by_customer))
    .withColumn("is_current", col("effective_to").isNull())
    .withColumn("customer_sk", concat_ws("_", col("customer_id"), date_format("snapshot_date", "yyyyMMdd")))
    .withColumnRenamed("snapshot_date", "effective_from")
    .select("customer_sk", "customer_id", "customer_name", "customer_type", "tier", "home_warehouse_id",
            "signup_date", "effective_from", "effective_to", "is_current")
)

# Step 2: create the SCD Type 2 table if it does not exist yet.
customer_versions.limit(0).write.format("delta").mode("ignore").saveAsTable(f"{silver}.silver_customer_scd")

# Step 3: MERGE the versions in on customer_sk: update existing, insert new. One merge, idempotent.
(DeltaTable.forName(spark, f"{silver}.silver_customer_scd").alias("target")
    .merge(customer_versions.alias("source"), "target.customer_sk = source.customer_sk")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute())

# COMMAND ----------

silver = f"{catalog}.helios_silver"
customer = spark.table(f"{silver}.silver_customer_scd")

check("customer_sk is unique", customer.count(), customer.select("customer_sk").distinct().count())
check("exactly one current row per customer", 0,
      customer.filter("is_current").groupBy("customer_id").count().filter("count <> 1").count())
check("the dimension carries the full customer attributes", True,
      {"customer_name", "customer_type", "home_warehouse_id", "signup_date"}.issubset(set(customer.columns)))
check("CUST-0033 has two versions (DRIFTER then TRADE)", 2,
      customer.filter("customer_id = 'CUST-0033'").count())
ranges = customer.withColumn(
    "next_from", lead("effective_from").over(Window.partitionBy("customer_id").orderBy("effective_from")))
check("effective ranges are contiguous and non overlapping", 0,
      ranges.filter("next_from IS NOT NULL AND (effective_to IS NULL OR effective_to <> next_from)").count())

# COMMAND ----------


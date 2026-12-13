# Databricks notebook source
! pwd

# COMMAND ----------

# MAGIC %run ./00_setup/bootstrap_helpers

# COMMAND ----------

import re

# 1. Get the current logged-in user's email/username
raw_user = spark.sql("SELECT current_user()").collect()[0][0]
print(raw_user)
# # 2. Extract the prefix before '@' and replace non-alphanumeric characters with '_'
username_prefix = raw_user.split("@")[0]
sanitized_name = re.sub(r'[^a-zA-Z0-9_]', '_', username_prefix).lower()
print(sanitized_name)
# # Optional: Add a prefix/suffix (e.g., 'dev_john_doe')
catalog_name = f"user_{sanitized_name}"

# # 3. Create the catalog (and optionally set it as active)
spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog_name}")
spark.sql(f"USE CATALOG {catalog_name}")

print(f"Active catalog set to: {catalog_name}")

# COMMAND ----------

# create once schema per mediallion layer
res = ["helios_raw", "helios_bronze", "helios_silver", "helios_gold", "helios_semantic"]
for r in res:
  spark.sql(f"CREATE SCHEMA IF NOT EXISTS {r}")
  print(f"Schema created:{r}")
#   spark.sql(f"USE SCHEMA {r}")
#   print(f"Active schema set to: {r}")


# COMMAND ----------

expected_schemas = {"helios_raw, helios_bronze, helios_silver, helios_gold, helios_semantic"}
current_catalog = spark.sql("select current_catalog()").first()[0]
actual_schemas = {
    r.schema_name
    for r in spark.sql(f"select schema_name from {current_catalog}.information_schema.schemata").collect()
}
print(f"{actual_schemas}")
check("catalog follows the labs_<user> convention", True, current_catalog.startswith("user_"))
check("catalog is in use", catalog_name, current_catalog)
check("all five medallion schemas exist", expected_schemas, expected_schemas & actual_schemas)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create an external volume on the specified location with comment
# MAGIC  CREATE  VOLUME user_bmohan048.helios_raw.helios_landing

# COMMAND ----------

volumes = {
    r.volume_name
    for r in spark.sql(
        f"SELECT volume_name FROM {catalog_name}.information_schema.volumes "
        f"WHERE volume_schema = 'helios_raw'"
    ).collect()
}
check_true("landing Volume helios_landing exists", "helios_landing" in volumes)

# COMMAND ----------

# MAGIC %run ./setup/data_generator
# MAGIC

# COMMAND ----------

# clear_landing(catalog_name)
generate_batch(catalog_name,batch=1)
generate_batch(catalog_name,batch=2)

# COMMAND ----------

root = f"/Volumes/{catalog_name}/helios_raw/helios_landing"

# Batch one lands these row counts (see the ticket). recursiveFileLookup descends into each feed's per-batch
# subfolder; because Task 3 cleared the zone first, only batch one is present, so the counts match exactly.
expected = {"order_lines": 50626, "orders": 45628, "inventory": 46575, "price_list": 150,
            "customers": 300, "products": 150, "categories": 7, "suppliers": 80, "warehouses": 6}

def read(feed, fmt):
    reader = spark.read.option("recursiveFileLookup", "true")
    if fmt == "csv":
        reader = reader.option("header", "true")
    return reader.format(fmt).load(f"{root}/{feed}").count()

formats = {"order_lines": "json", "orders": "json", "inventory": "json", "price_list": "csv",
           "customers": "parquet", "products": "parquet", "categories": "parquet",
           "suppliers": "json", "warehouses": "json"}
landed = {feed: read(feed, fmt) for feed, fmt in formats.items()}

for feed, count in expected.items():
    check(f"{feed} landed and reads back", count, landed[feed])

# COMMAND ----------

import pyspark
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("test").getOrCreate()

# COMMAND ----------

df = spark.read.format("parquet").load("/Volumes/user_bmohan048/helios_raw/helios_landing/categories/batch_1/part-00000-tid-6457804593196003773-a78834b3-20fd-48b5-86e0-787b8ca7f615-165-1.c000.snappy.parquet")

# COMMAND ----------

df.show()


# COMMAND ----------

df.printSchema()

# COMMAND ----------

root = f"/Volumes/{catalog_name}/helios_raw/helios_landing"
order_lines = spark.read.option("recursiveFileLookup","true").json(f"{root}/order_lines")
display(order_lines)

# COMMAND ----------

price_list = spark.read.option("recursiveFileLookup","true").option("header","True").csv(f"/Volumes/{catalog_name}/helios_raw/helios_landing")
display(price_list)
print(price_list.show())

# COMMAND ----------


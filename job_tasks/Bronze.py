# Databricks notebook source
# MAGIC %skip
# MAGIC %run ./setup/data_generator

# COMMAND ----------

# MAGIC %skip
# MAGIC %run ./setup/bootstrap_helpers

# COMMAND ----------

# DBTITLE 1,Cell 3
# MAGIC %skip
# MAGIC import pyspark
# MAGIC import pyspark.sql.functions as F
# MAGIC catalog = helios_identity()
# MAGIC reset_schema(catalog,"helios_bronze")
# MAGIC clear_landing(catalog)
# MAGIC ensure_landing(catalog, up_to_batch=1)

# COMMAND ----------

catalog = "labs_bmohan048"

# COMMAND ----------

batch = 1

# COMMAND ----------

import pyspark
import pyspark.sql.functions as F
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.helios_bronze.checkpoints")
chk = f"/Volumes/{catalog}/helios_bronze/checkpoints"
root = f"/Volumes/{catalog}/helios_raw/helios_landing"


def autoload(name, fmt):
    """Ingest one feed into bronze_<name> with the same Auto Loader pattern as the order lines."""
    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", fmt)
        .option("cloudFiles.schemaLocation", f"{chk}/{name}/schema")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("rescuedDataColumn", "_rescued_data")
    )
    if fmt == "csv":
        reader = reader.option("header", "true")
    query = (
        reader.load(f"{root}/{name}")
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .writeStream
        .option("checkpointLocation", f"{chk}/{name}/chk")
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(f"{catalog}.helios_bronze.bronze_{name}")
    )
    query.awaitTermination()


feeds = [
    ("orders", "json"),
    ("inventory", "json"),
    ("price_list", "csv"),
    ("customers", "parquet"),
    ("products", "parquet"),
    ("categories", "parquet"),
    ("suppliers", "json"),
    ("warehouses", "json"),
    ("order_lines", "json"),
]

# Returns data is available only from batch 2 onwards
if batch != 1:
    feeds.append(("returns", "json"))

for name, fmt in feeds:
    autoload(name, fmt)


# COMMAND ----------

# MAGIC %skip
# MAGIC catalog = "labs_bmohan048"
# MAGIC bronze = f"{catalog}.helios_bronze"
# MAGIC root = f"/Volumes/{catalog}/helios_raw/helios_landing"
# MAGIC
# MAGIC
# MAGIC def landed_count(feed, fmt):
# MAGIC     """Rows currently sitting in a feed's landing folder, across whatever batches have landed."""
# MAGIC     reader = spark.read.option("recursiveFileLookup", "true")
# MAGIC     if fmt == "csv":
# MAGIC         reader = reader.option("header", "true")
# MAGIC     return reader.format(fmt).load(f"{root}/{feed}").count()
# MAGIC
# MAGIC
# MAGIC bronze_lines = spark.table(f"{bronze}.bronze_order_lines")
# MAGIC # Bronze's job is to mirror the source: ingest every landed row, drop or duplicate none. Comparing to the
# MAGIC # landing folder holds however many batches have landed, where a hardcoded 50,626 would break on batch two.
# MAGIC check("bronze_order_lines ingested every landed row", landed_count("order_lines", "json"), bronze_lines.count())
# MAGIC check_true("ingest metadata columns were added",
# MAGIC            {"_rescued_data", "_ingest_ts", "_source_file"}.issubset(set(bronze_lines.columns)))
# MAGIC check("every row is traceable to a source file", 0, bronze_lines.filter("_source_file IS NULL").count())
# MAGIC check("nothing landed in the rescued-data column", 0, bronze_lines.filter("_rescued_data IS NOT NULL").count())

# COMMAND ----------

# def generate_returns_only(catalog, batch):
#     returns_rows = gen_returns(batch)

#     if not returns_rows:
#         print(f"No returns for batch {batch}")
#         return 0

#     root = landing_root(catalog)
#     print(f"{root}")

#     count = _write(
#         returns_rows,
#         RETURNS_SCHEMA,
#         "json",
#         f"{root}/returns/batch_{batch}"
#     )

#     print(f"Generated and landed {count} returns")
#     return count

# COMMAND ----------

# catalog = "labs_bmohan048"
# generate_returns_only(catalog, 2)

# COMMAND ----------


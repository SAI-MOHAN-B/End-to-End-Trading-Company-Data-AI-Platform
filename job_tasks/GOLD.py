# Databricks notebook source
# MAGIC %run ../setup/data_generator

# COMMAND ----------

# MAGIC %run ../setup/bootstrap_helpers

# COMMAND ----------

catalog = "labs_bmohan048"

# COMMAND ----------

from pyspark.sql.functions import (
    col, to_date, date_format, lit, year, month, dayofmonth, dayofweek, explode, sequence, expr,
    coalesce, min as min_, max as max_,
)
from delta.tables import DeltaTable

# Clean slate: reset Bronze and Silver (rebuilt below) and Gold (where you build the star schema), and re-land
# batches one to three, so the lab is deterministic on every run.
# catalog = helios_identity()
# for layer in ["helios_bronze", "helios_silver", "helios_gold"]:
#     reset_schema(catalog, layer)
# clear_landing(catalog)
# ensure_landing(catalog, up_to_batch=3)

# COMMAND ----------

# %run ./Bronze

# COMMAND ----------

# MAGIC %skip
# MAGIC %run ./Silver

# COMMAND ----------

# %run ./SCD

# COMMAND ----------

catalog = "labs_bmohan048"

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

# Task 1: Build the conformed dimensions and dim_date (solution)
# EXPAND FOR SOLUTION CODE
# Copy to clipboard
silver = f"{catalog}.helios_silver"
gold = f"{catalog}.helios_gold"

# Each dimension is a typed projection of its Silver table, overwritten so a re-run reproduces it exactly.
dimensions = [
    ("silver_products", "dim_product",
     ["product_id", "sku", "product_name", "category_id", "supplier_id", "mass_kg", "hazard_class", "active"]),
    ("silver_customer_scd", "dim_customer",
     ["customer_sk", "customer_id", "customer_name", "customer_type", "tier", "home_warehouse_id",
      "signup_date", "effective_from", "effective_to", "is_current"]),
    ("silver_suppliers", "dim_supplier", ["supplier_id", "supplier_name", "home_region", "active"]),
    ("silver_warehouses", "dim_warehouse",
     ["warehouse_id", "warehouse_name", "body", "region", "uplink_reliability"]),
    ("silver_categories", "dim_category", ["category_id", "category_name", "department"]),
]
for src, dst, cols in dimensions:
    (spark.read.table(f"{silver}.{src}").select(*cols)
        .write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{gold}.{dst}"))

# dim_date: one row per day across the order line and stock movement date range, with a YYYYMMDD integer key.
dates = (
    spark.read.table(f"{silver}.silver_order_lines").select(to_date("line_ts").alias("d"))
    .union(spark.read.table(f"{silver}.silver_inventory").select(to_date("movement_ts").alias("d")))
)
span = dates.select(min_("d").alias("from_date"), max_("d").alias("to_date"))
dim_date = (
    span.select(explode(sequence(col("from_date"), col("to_date"), expr("INTERVAL 1 DAY"))).alias("date"))
    .select(date_format("date", "yyyyMMdd").cast("int").alias("date_key"), col("date"),
            year("date").alias("year"), month("date").alias("month"), dayofmonth("date").alias("day"),
            date_format("date", "EEEE").alias("day_name"), dayofweek("date").isin(1, 7).alias("is_weekend")))
dim_date.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{gold}.dim_date")

# COMMAND ----------

gold = f"{catalog}.helios_gold"
silver = f"{catalog}.helios_silver"

# Invariants, not magic counts, so a later batch never makes a correct dimension fail.
for dim, src, key in [("dim_product", "silver_products", "product_id"),
                      ("dim_supplier", "silver_suppliers", "supplier_id"),
                      ("dim_warehouse", "silver_warehouses", "warehouse_id"),
                      ("dim_category", "silver_categories", "category_id")]:
    dimension = spark.table(f"{gold}.{dim}")
    check(f"{dim} has one row per {key}", dimension.count(), dimension.select(key).distinct().count())
    check(f"{dim} matches its Silver source", spark.table(f"{silver}.{src}").count(), dimension.count())

check("silver_price_scd has one current row per product", 0,
      spark.table(f"{silver}.silver_price_scd").filter("is_current").groupBy("product_id").count().filter("count <> 1").count())
check("dim_customer has one current row per customer (SCD Type 2)", 0,
      spark.table(f"{gold}.dim_customer").filter("is_current").groupBy("customer_id").count().filter("count <> 1").count())

dim_date = spark.table(f"{gold}.dim_date")
check("dim_date has one row per date_key", dim_date.count(), dim_date.select("date_key").distinct().count())
check("date_key is typed as an int", "int", dict(dim_date.dtypes)["date_key"])

# COMMAND ----------

from pyspark.sql.functions import (
    col, to_date, date_format, lit, year, month, dayofmonth, dayofweek, explode, sequence, expr,
    coalesce, min as min_, max as max_,
)
from delta.tables import DeltaTable

# COMMAND ----------

catalog = "labs_bmohan048"
gold = f"{catalog}.helios_gold"
silver = f"{catalog}.helios_silver"
lines = spark.read.table(f"{silver}.silver_order_lines").alias("l")
prices = spark.read.table(f"{silver}.silver_price_scd").alias("p")
# order_status: the order's current lifecycle status (a degenerate attribute), from the current-state
# silver_orders, left joined on order_id (one row per order there, so no fan out). NULL when the order has no
# current record: its CDC change has not arrived yet, or it was a purged (soft deleted) cancellation.
orders = spark.read.table(f"{silver}.silver_orders").select(
    col("order_id").alias("_ord_id"), col("status").alias("order_status"))

fact = (
    lines.join(
        prices,
        (col("l.product_id") == col("p.product_id"))
        & (to_date(col("l.line_ts")) >= col("p.effective_from"))
        & (col("p.effective_to").isNull() | (to_date(col("l.line_ts")) < col("p.effective_to"))),
        "left")
    .join(orders, col("l.order_id") == col("_ord_id"), "left")
    .select(col("l.order_line_id"), col("l.order_id"), col("l.product_id"), col("l.customer_id"),
            col("l.warehouse_id"), col("p.supplier_id"),
            date_format(col("l.line_ts"), "yyyyMMdd").cast("int").alias("date_key"),
            col("p.price_sk"), col("l.quantity"), col("p.unit_price"), col("p.unit_cost"),
            (col("l.quantity") * col("p.unit_price")).cast("decimal(14,2)").alias("gross_amount"),
            (col("l.quantity") * (col("p.unit_price") - col("p.unit_cost"))).cast("decimal(14,2)").alias("margin"),
            col("order_status"))
)

# is_returned: the line appears in silver_returns.
table_name = "labs_bmohan048.helios_silver.silver_returns"
if not spark.catalog.tableExists(table_name):
    print(f"Table {table_name} does not exist. Skipping this cell.")

else:
    ref = spark.sql(f"""
        SELECT COUNT(*) 
        FROM {table_name}
    """).first()[0]
    if ref > 0:
     returned = spark.read.table(f"{silver}.silver_returns").select("order_line_id").distinct().withColumn("_ret", lit(True))
     fact = fact.join(returned, "order_line_id", "left").withColumn("is_returned", coalesce(col("_ret"), lit(False))).drop("_ret")
     upsert(fact, f"{gold}.fact_order_lines", "order_line_id")
    else:
       print("No Silver table for returns in batch 1")

# COMMAND ----------

# MAGIC %run ../setup/data_generator

# COMMAND ----------

def check(label: str, expected, actual, hard: bool = False) -> bool:
    """Print expected vs actual with a PASS/FAIL. Optionally raise on failure."""
    ok = expected == actual
    mark = "✅ PASS" if ok else "⛔ FAIL"
    print(f"{mark} {label}\n        expected: {expected!r}\n        actual:   {actual!r}")
    if not ok and hard:
        raise AssertionError(f"Check failed: {label} (expected {expected!r}, got {actual!r})")
    return ok


def check_true(label: str, actual: bool, hard: bool = False) -> bool:
    """Shorthand for a boolean acceptance criterion."""
    return check(label, True, bool(actual), hard=hard)

# COMMAND ----------

table_name = "labs_bmohan048.helios_silver.silver_returns"
if not spark.catalog.tableExists(table_name):
    print(f"Table {table_name} does not exist.")
else:
    catalog = "labs_bmohan048"
    gold = f"{catalog}.helios_gold"
    silver = f"{catalog}.helios_silver"
    fact = spark.table(f"{gold}.fact_order_lines")
    lines = spark.table(f"{silver}.silver_order_lines")
    # fact_returns: refund at the ORIGINAL paid price (point in time at the line).
    spark.read.table(f"{silver}.silver_returns").alias("r")
    line2 = spark.read.table(f"{silver}.silver_order_lines").alias("l")
    price2 = spark.read.table(f"{silver}.silver_price_scd").alias("p")
    fact_r = (
        rets.join(line2, col("r.order_line_id") == col("l.order_line_id"), "inner")
    .join(price2,
          (col("l.product_id") == col("p.product_id"))
          & (to_date(col("l.line_ts")) >= col("p.effective_from"))
          & (col("p.effective_to").isNull() | (to_date(col("l.line_ts")) < col("p.effective_to"))),
          "left")
    .select(col("r.return_id"), col("r.order_line_id"), col("l.product_id"), col("l.customer_id"),
            col("l.warehouse_id"),
            date_format(col("r.return_ts"), "yyyyMMdd").cast("int").alias("date_key"),
            col("r.quantity").alias("quantity_returned"),
            (col("r.quantity") * col("p.unit_price")).cast("decimal(14,2)").alias("refund_amount")))
    upsert(fact_r, f"{gold}.fact_returns", "return_id")
    # fact_inventory: stock movements at the (warehouse, product, movement_ts) grain.
    movements = spark.read.table(f"{silver}.silver_inventory").select(
    "warehouse_id", "product_id", "movement_ts",date_format("movement_ts", "yyyyMMdd").cast("int").alias("date_key"), "delta", "on_hand")
    upsert(movements, f"{gold}.fact_inventory", ["warehouse_id", "product_id", "movement_ts"])

# COMMAND ----------

silver = f"{catalog}.helios_silver"
gold = f"{catalog}.helios_gold"
fact = spark.table(f"{gold}.fact_order_lines")
lines = spark.table(f"{silver}.silver_order_lines")
table_name = "labs_bmohan048.helios_gold.fact_order_lines"
if not spark.catalog.tableExists(table_name):
    print(f"Table {table_name} does not exist.")
else:
    check("fact has one row per clean line", lines.count(), fact.count())
    check("the point in time join did not fan out", fact.count(), fact.select("order_line_id").distinct().count())
    check("every line is priced", 0, fact.filter("price_sk IS NULL").count())
    check("gross_amount equals quantity times unit_price", 0,
      fact.filter("gross_amount <> quantity * unit_price").count())
    check("margin equals gross_amount minus quantity times unit_cost", 0,
      fact.filter("margin <> gross_amount - quantity * unit_cost").count())
    check("order_status is null or a valid lifecycle status", 0,
      fact.filter("order_status IS NOT NULL AND order_status NOT IN "
                 "('PLACED','PAID','PICKED','SHIPPED','DELIVERED','BACKORDERED','CANCELLED','RETURNED')").count())

# COMMAND ----------

silver = f"{catalog}.helios_silver"
table_name = "labs_bmohan048.helios_gold.fact_returns"
if not spark.catalog.tableExists(table_name):
    print(f"Table {table_name} does not exist.")
else:
    fact_r = spark.table(f"{gold}.fact_returns")
    fact_i = spark.table(f"{gold}.fact_inventory")
    lines = spark.table(f"{silver}.silver_order_lines")
    check("fact_returns has one row per return_id", fact_r.count(), fact_r.select("return_id").distinct().count())
    check("every return points at a real order line", 0,
      fact_r.select("order_line_id").join(lines.select("order_line_id"), "order_line_id", "left_anti").count())
    check("every return has a refund amount", 0, fact_r.filter("refund_amount IS NULL").count())
    check("fact_inventory has one row per movement key", 0,
      fact_i.groupBy("warehouse_id", "product_id", "movement_ts").count().filter("count > 1").count())
    check("every inventory movement has a date_key", 0, fact_i.filter("date_key IS NULL").count())

# COMMAND ----------


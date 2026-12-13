# Databricks notebook source
# MAGIC %run ../setup/genie_bootstrap

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   `Depot`,
# MAGIC   MEASURE(`Revenue`) AS `Total Revenue`
# MAGIC FROM
# MAGIC   `labs_bmohan048`.`helios_semantic`.`sales_mv`
# MAGIC GROUP BY
# MAGIC   ALL
# MAGIC ORDER BY
# MAGIC   `Total Revenue` DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   MEASURE(`Revenue`) AS `Total Revenue`
# MAGIC FROM
# MAGIC   `labs_bmohan048`.`helios_semantic`.`sales_mv`
# MAGIC GROUP BY
# MAGIC   ALL

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   `Depot`,
# MAGIC   `Depot Region`,
# MAGIC   MEASURE(`Revenue`) AS `Revenue`,
# MAGIC   MEASURE(`Units Sold`) AS `Units Sold`,
# MAGIC   MEASURE(`Orders`) AS `Orders`,
# MAGIC   MEASURE(`Gross Margin`) AS `Gross Margin`,
# MAGIC   MEASURE(`Gross Margin Rate`) AS `Gross Margin Rate`
# MAGIC FROM
# MAGIC   `labs_bmohan048`.`helios_semantic`.`sales_mv`
# MAGIC WHERE
# MAGIC   `Product ID` = 'PRD-098'
# MAGIC GROUP BY
# MAGIC   ALL
# MAGIC ORDER BY
# MAGIC   `Revenue` DESC

# COMMAND ----------


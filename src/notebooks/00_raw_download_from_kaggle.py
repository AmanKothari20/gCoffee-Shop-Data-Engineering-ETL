# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "2"
# dependencies = [
#   "kagglehub",
# ]
# ///
# MAGIC %md
# MAGIC Notebook Purpose: Raw data copy from Kaggle to Volumes
# MAGIC
# MAGIC Created On: 4th April, 2026
# MAGIC
# MAGIC Version History:
# MAGIC * Aman Kothari (aman.d.kothari) - 4th April, 2026

# COMMAND ----------

dbutils.widgets.text("catalog_name", "vstone_dev", "catalog_name")
current_catalog = dbutils.widgets.get("catalog_name")

# COMMAND ----------

volume_path = f"/Volumes/{current_catalog}/default/gcoffeedata"

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {current_catalog}")

# COMMAND ----------

spark.sql(f"USE CATALOG {current_catalog}") 

# COMMAND ----------

spark.sql(f"CREATE VOLUME IF NOT EXISTS gcoffeedata")

# COMMAND ----------

#get data from Kaggle to Default catalog volume - assuming this as raw data source and source of truth
import kagglehub
import os
os.environ['KAGGLEHUB_CACHE'] = volume_path

kagglehub.dataset_download("geraldooizx/g-coffee-shop-transaction-202307-to-202506")

# COMMAND ----------

# DBTITLE 1,Run csv_to_json utility
# MAGIC %run ../utils/csv_conversion_utils

# COMMAND ----------

csv_path_for_json = f"/Volumes/{current_catalog}/default/gcoffeedata/datasets/geraldooizx/g-coffee-shop-transaction-202307-to-202506/versions/1/menu_items/menu_items.csv"
json_path = f"/Volumes/{current_catalog}/default/gcoffeedata/datasets/geraldooizx/g-coffee-shop-transaction-202307-to-202506/versions/1/menu_items/menu_items.json"
csv_to_json(csv_path_for_json, json_path)

# COMMAND ----------

csv_path_for_xml = f"/Volumes/{current_catalog}/default/gcoffeedata/datasets/geraldooizx/g-coffee-shop-transaction-202307-to-202506/versions/1/stores/stores.csv"
xml_path = f"/Volumes/{current_catalog}/default/gcoffeedata/datasets/geraldooizx/g-coffee-shop-transaction-202307-to-202506/versions/1/stores/stores.xml"
csv_to_xml(csv_path_for_xml, xml_path)

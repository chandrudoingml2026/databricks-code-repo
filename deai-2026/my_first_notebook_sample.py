# Databricks notebook source
print("Welcome Team")

# COMMAND ----------

print("added a line of code today")

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.default.usage_metrics;
# MAGIC      

# COMMAND ----------

# MAGIC %fs
# MAGIC ls /Volumes/workspace/default/usage_metrics

# COMMAND ----------

# DBTITLE 1,Cell 5
import requests
response = requests.get("https://public.tableau.com/app/sample-data/mobile_os_usage.csv")
dbutils.fs.put("/Volumes/workspace/default/usage_metrics/mobile_os_usage.csv", response.text, overwrite=True)
# Databricks notebook source
#Python FBP & SQL DP
spark.sql("drop catalog if exists catalog1_dropme cascade")

# COMMAND ----------

# MAGIC
# MAGIC %sql
# MAGIC drop catalog if exists catalog1_dropme cascade;
# MAGIC create catalog if not exists catalog1_dropme;

# COMMAND ----------

# MAGIC %sql
# MAGIC create database if not exists catalog1_dropme.schema1_dropme;

# COMMAND ----------

#Python FBP & SQL DP
spark.sql("drop catalog if exists catalog1_dropme cascade")

# COMMAND ----------

#Python FBP & SQL DP
spark.sql("drop catalog if exists catalog1_dropme cascade")
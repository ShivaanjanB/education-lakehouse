# Databricks notebook source
# MAGIC %md
# MAGIC # 00 Setup
# MAGIC Creates the three medallion schemas and the volumes that hold the landed files and the Auto Loader checkpoints.
# MAGIC Safe to re-run.

# COMMAND ----------

CATALOG = "workspace"

for statement in [
    f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.edu_bronze COMMENT 'Files as delivered by DfE, all strings, plus lineage'",
    f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.edu_silver COMMENT 'Typed, de-duplicated, one row per natural key'",
    f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.edu_gold COMMENT 'School-year and local-authority tables for reporting'",
    f"CREATE VOLUME IF NOT EXISTS {CATALOG}.edu_bronze.landing COMMENT 'Yearly gzipped CSVs from Explore Education Statistics'",
    f"CREATE VOLUME IF NOT EXISTS {CATALOG}.edu_bronze.checkpoints COMMENT 'Auto Loader state'",
]:
    spark.sql(statement)

display(spark.sql(f"SHOW SCHEMAS IN {CATALOG} LIKE 'edu_*'"))

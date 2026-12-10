# Databricks notebook source
# MAGIC %md
# MAGIC # 01 Bronze: incremental load with Auto Loader
# MAGIC Each dataset arrives as one gzipped CSV per academic year in `/Volumes/workspace/edu_bronze/landing/`, named
# MAGIC `<dataset>_<year>.csv.gz`; a file-name filter sends each file to its own bronze table.
# MAGIC Auto Loader remembers which files it has already loaded, so a re-run loads only new files (a new year's release)
# MAGIC and loading the same file twice is impossible.
# MAGIC
# MAGIC Every column is kept as a string, exactly as delivered. DfE puts letter codes in numeric columns
# MAGIC (`z` not applicable, `c` confidential, `x` unavailable, `u` low reliability), so typing happens in silver, where
# MAGIC those codes can be counted rather than lost.

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "workspace"
LANDING = f"/Volumes/{CATALOG}/edu_bronze/landing"
CHECKPOINTS = f"/Volumes/{CATALOG}/edu_bronze/checkpoints"
DATASETS = ["absence_school", "exclusions_school", "ks4_school"]


def load(dataset: str) -> None:
    stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", f"{CHECKPOINTS}/{dataset}/schema")
        .option("cloudFiles.inferColumnTypes", "false")  # all strings: bronze never guesses types
        .option("header", "true")
        .option("pathGlobFilter", f"{dataset}_*.csv.gz")
        .load(f"{LANDING}/")
        .withColumn("_source_file", F.col("_metadata.file_name"))
        .withColumn("_ingested_at", F.current_timestamp())
    )
    (
        stream.writeStream.option("checkpointLocation", f"{CHECKPOINTS}/{dataset}/stream")
        .trigger(availableNow=True)  # process what has landed, then stop: a batch job with streaming bookkeeping
        .toTable(f"{CATALOG}.edu_bronze.{dataset}")
        .awaitTermination()
    )


for dataset in DATASETS:
    load(dataset)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reconcile against the manifest
# MAGIC `manifest.csv` was written when the files were split, with the row count of every file. Every loaded file must
# MAGIC have exactly that many rows, and no file outside the manifest may be loaded. Files in the manifest that have not
# MAGIC landed yet are listed as pending, not failed.

# COMMAND ----------

manifest = spark.read.option("header", "true").csv(f"{LANDING}/manifest.csv").withColumn("row_count", F.col("row_count").cast("long"))
loaded = None
for dataset in DATASETS:
    counts = (
        spark.table(f"{CATALOG}.edu_bronze.{dataset}")
        .groupBy(F.col("_source_file").alias("file_name"))
        .agg(F.count("*").alias("loaded_rows"))
        .withColumn("dataset", F.lit(dataset))
    )
    loaded = counts if loaded is None else loaded.unionByName(counts)

reconcile = (
    manifest.join(loaded, ["dataset", "file_name"], "full_outer")
    .withColumn("status", F.when(F.col("loaded_rows").isNull(), "pending")
                           .when(F.col("row_count") == F.col("loaded_rows"), "ok")
                           .otherwise("MISMATCH"))
    .orderBy("dataset", "file_name")
)
display(reconcile)

summary = {r.status: r["count"] for r in reconcile.groupBy("status").count().collect()}
assert summary.get("MISMATCH", 0) == 0, f"{summary['MISMATCH']} files do not reconcile with the manifest"
print(f"{summary.get('ok', 0)} files loaded and reconciled ({loaded.agg(F.sum('loaded_rows')).first()[0]:,} rows); "
      f"{summary.get('pending', 0)} pending")

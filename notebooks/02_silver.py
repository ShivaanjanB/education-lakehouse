# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Silver: typed, de-duplicated tables
# MAGIC * Numbers are cast with `try_cast`, so a DfE letter code becomes NULL instead of failing the job. Each row keeps a
# MAGIC   count of how many of its values were codes (`suppressed_values`), so nothing disappears silently.
# MAGIC * `time_period` (e.g. `202425`) becomes `academic_year` (`2024/25`) and `year_start` (2024).
# MAGIC * Each table is written with `MERGE` on its natural key, keeping the most recently loaded row, so re-running the
# MAGIC   notebook changes nothing and a corrected file replaces the old values.
# MAGIC
# MAGIC **Exclusions key.** One school (Parkfield School, URN 139596) appears twice in two 2016/17 terms, once under
# MAGIC Bournemouth and once under Dorset, after it changed local authority. URN plus term is therefore not unique; the key
# MAGIC includes the LA establishment number (`school_laestab`).

# COMMAND ----------

from functools import reduce

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = "workspace"
CODES = ["z", "c", "x", "u", "low", "k", ":", "~"]


def num(column: str, kind: str = "double"):
    return F.expr(f"try_cast(`{column}` AS {kind})").alias(column)


def suppressed(columns: list[str]):
    """How many of these columns hold a DfE code rather than a number."""
    return reduce(lambda a, b: a + b, [F.col(c).isin(CODES).cast("int") for c in columns]).alias("suppressed_values")


def years(df: DataFrame) -> DataFrame:
    return df.withColumn("year_start", F.substring("time_period", 1, 4).cast("int")).withColumn(
        "academic_year", F.concat(F.substring("time_period", 1, 4), F.lit("/"), F.substring("time_period", 5, 2))
    )


def latest(df: DataFrame, key: list[str]) -> DataFrame:
    """One row per key: the most recently ingested."""
    w = Window.partitionBy(*key).orderBy(F.col("_ingested_at").desc(), F.col("_source_file").desc())
    return df.withColumn("_rank", F.row_number().over(w)).filter("_rank = 1").drop("_rank")


def merge(df: DataFrame, table: str, key: list[str]) -> None:
    full = f"{CATALOG}.edu_silver.{table}"
    if not spark.catalog.tableExists(full):
        df.limit(0).write.saveAsTable(full)
    df.createOrReplaceTempView("_src")
    on = " AND ".join(f"t.`{k}` <=> s.`{k}`" for k in key)
    spark.sql(f"MERGE INTO {full} t USING _src s ON {on} WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
    rows = spark.table(full).count()
    dupes = spark.table(full).groupBy(*key).count().filter("count > 1").count()
    assert dupes == 0, f"{full}: {dupes} duplicate keys"
    print(f"{full}: {rows:,} rows, key {key} unique")

# COMMAND ----------

# MAGIC %md ## Absence (autumn and spring terms of each year)

# COMMAND ----------

raw = spark.table(f"{CATALOG}.edu_bronze.absence_school")
measures_int = ["enrolments", "sess_possible", "sess_overall", "sess_authorised", "sess_unauthorised",
                "enrolments_pa_10_exact", "enrolments_pa_50_exact", "sess_auth_illness", "sess_unauth_holiday"]
measures_pct = ["sess_overall_percent", "sess_authorised_percent", "sess_unauthorised_percent",
                "enrolments_pa_10_exact_percent", "enrolments_pa_50_exact_percent"]

absence = years(raw).select(
    "academic_year", "year_start", "time_identifier",
    F.col("school_urn").cast("int").alias("school_urn"), "school_laestab", "school_name",
    "region_code", "region_name", "new_la_code", "la_name", "education_phase", "academy_type",
    *[num(c, "bigint") for c in measures_int], *[num(c) for c in measures_pct],
    suppressed(measures_int + measures_pct), "_source_file", "_ingested_at",
)
absence = (absence
    .withColumnRenamed("enrolments_pa_10_exact", "persistent_absentees")
    .withColumnRenamed("enrolments_pa_50_exact", "severe_absentees")
    .withColumnRenamed("enrolments_pa_10_exact_percent", "persistent_absence_pct")
    .withColumnRenamed("enrolments_pa_50_exact_percent", "severe_absence_pct")
    .withColumnRenamed("sess_overall_percent", "overall_absence_pct")
    .withColumnRenamed("sess_authorised_percent", "authorised_absence_pct")
    .withColumnRenamed("sess_unauthorised_percent", "unauthorised_absence_pct"))
merge(latest(absence, ["academic_year", "school_urn"]), "absence", ["academic_year", "school_urn"])

# COMMAND ----------

# MAGIC %md ## Suspensions and permanent exclusions (one row per school per term)

# COMMAND ----------

raw = spark.table(f"{CATALOG}.edu_bronze.exclusions_school")
counts = ["headcount", "perm_excl", "suspension", "one_plus_susp"]
rates = ["perm_excl_rate", "susp_rate", "one_plus_susp_rate"]
exclusions = years(raw).select(
    "academic_year", "year_start", F.col("time_identifier").alias("term"),
    F.col("school_urn").cast("int").alias("school_urn"), "school_laestab", "school_name", "trust_name",
    "region_code", "region_name", "new_la_code", "la_name", "education_phase",
    *[num(c, "bigint") for c in counts], *[num(c) for c in rates],
    suppressed(counts + rates), "_source_file", "_ingested_at",
).withColumnRenamed("suspension", "suspensions").withColumnRenamed("perm_excl", "permanent_exclusions")
key = ["academic_year", "term", "school_urn", "school_laestab", "education_phase"]
merge(latest(exclusions, key), "exclusions", key)

# COMMAND ----------

# MAGIC %md ## Key stage 4 (GCSE) results, by school and pupil group
# MAGIC 2023/24 and 2024/25 are final; 2025/26 is provisional and will be replaced when the final file is loaded.

# COMMAND ----------

raw = spark.table(f"{CATALOG}.edu_bronze.ks4_school")
ks4_measures = ["pupil_count", "attainment8_average", "progress8_average", "progress8_lower_95_ci",
                "progress8_upper_95_ci", "progress8_pupil_count", "engmath_95_percent", "engmath_94_percent",
                "gcse_five_engmath_percent", "attainment8eng_average", "attainment8mat_average"]
ks4 = years(raw).select(
    "academic_year", "year_start", "version",
    F.col("school_urn").cast("int").alias("school_urn"), "school_laestab", "school_name", "new_la_code", "la_name",
    "establishment_type_group", "breakdown_topic", "breakdown",
    *[num(c) for c in ks4_measures], suppressed(ks4_measures), "_source_file", "_ingested_at",
)
key = ["academic_year", "school_urn", "breakdown_topic", "breakdown"]
# Final beats provisional for the same year, then the newest load wins.
w = Window.partitionBy(*key).orderBy((F.col("version") == "Final").desc(), F.col("_ingested_at").desc())
merge(ks4.withColumn("_r", F.row_number().over(w)).filter("_r = 1").drop("_r"), "ks4", key)

# Databricks notebook source
# MAGIC %md
# MAGIC # 03 Gold: reporting tables
# MAGIC * `school_year`: one row per school per academic year, with attendance, behaviour and (for secondary schools)
# MAGIC   GCSE results side by side. This is the table a school or trust dashboard would read.
# MAGIC * `la_year`: the same measures for each local authority and phase, as benchmarks.
# MAGIC
# MAGIC **How the yearly figures are built.**
# MAGIC * Absence covers the autumn and spring terms only, because that is the school-level file DfE publishes.
# MAGIC * Suspensions and exclusions are summed over the three terms. The yearly rate divides by the school's average
# MAGIC   termly headcount; DfE's own annual rate uses the January census, so the two can differ slightly.
# MAGIC * Rates for groups of schools are recomputed from the underlying counts (sessions missed over sessions possible),
# MAGIC   never averaged across schools, so a large school counts for more than a small one.

# COMMAND ----------

CATALOG = "workspace"
S, G = f"{CATALOG}.edu_silver", f"{CATALOG}.edu_gold"

spark.sql(f"""
CREATE OR REPLACE TABLE {G}.school_year
COMMENT 'One row per school per academic year: attendance, behaviour and GCSE results'
AS
WITH behaviour AS (
  SELECT academic_year, school_urn,
         COUNT(DISTINCT term)                 AS terms_reported,
         SUM(suspensions)                     AS suspensions,
         SUM(permanent_exclusions)            AS permanent_exclusions,
         SUM(headcount) / COUNT(DISTINCT term) AS avg_term_headcount
  FROM {S}.exclusions
  GROUP BY academic_year, school_urn
),
gcse AS (
  SELECT academic_year, school_urn, version AS ks4_version, pupil_count AS ks4_pupils,
         attainment8_average, progress8_average, progress8_lower_95_ci, progress8_upper_95_ci,
         engmath_95_percent AS engmath_strong_pass_pct
  FROM {S}.ks4
  WHERE breakdown_topic = 'Total'
)
SELECT a.academic_year, a.year_start, a.school_urn, a.school_name, a.education_phase, a.academy_type,
       a.region_name, a.new_la_code, a.la_name,
       a.enrolments, a.sess_possible, a.sess_overall,
       a.overall_absence_pct, a.authorised_absence_pct, a.unauthorised_absence_pct,
       a.persistent_absentees, a.persistent_absence_pct, a.severe_absentees, a.severe_absence_pct,
       b.terms_reported, b.suspensions, b.permanent_exclusions,
       ROUND(100 * b.suspensions / NULLIF(b.avg_term_headcount, 0), 2) AS suspension_rate,
       g.ks4_version, g.ks4_pupils, g.attainment8_average, g.progress8_average,
       g.progress8_lower_95_ci, g.progress8_upper_95_ci, g.engmath_strong_pass_pct
FROM {S}.absence a
LEFT JOIN behaviour b USING (academic_year, school_urn)
LEFT JOIN gcse g      USING (academic_year, school_urn)
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {G}.la_year
COMMENT 'Local authority benchmarks by phase and year, recomputed from counts'
AS
SELECT academic_year, year_start, new_la_code, la_name, region_name, education_phase,
       COUNT(*)                                                        AS schools,
       SUM(enrolments)                                                 AS enrolments,
       ROUND(100 * SUM(sess_overall) / SUM(sess_possible), 2)          AS overall_absence_pct,
       ROUND(100 * SUM(persistent_absentees) / SUM(enrolments), 2)     AS persistent_absence_pct,
       ROUND(100 * SUM(severe_absentees) / SUM(enrolments), 2)         AS severe_absence_pct,
       SUM(suspensions)                                                AS suspensions,
       SUM(permanent_exclusions)                                       AS permanent_exclusions
FROM {G}.school_year
GROUP BY ALL
""")

for t in ["school_year", "la_year"]:
    print(f"{G}.{t}: {spark.table(f'{G}.{t}').count():,} rows")
display(spark.table(f"{G}.school_year").filter("academic_year = '2024/25' AND attainment8_average IS NOT NULL").limit(10))

# Databricks notebook source
# MAGIC %md
# MAGIC # 05 Insights for a school or trust
# MAGIC Three questions a trust leader would ask, answered from the gold tables. Rates for groups of schools are always
# MAGIC recomputed from counts (sessions missed over sessions possible), never averaged across schools.

# COMMAND ----------

# MAGIC %md ## 1. Has persistent absence recovered since the pandemic?
# MAGIC Persistent absence means missing 10% or more of possible sessions. Autumn and spring terms only.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT academic_year, education_phase,
# MAGIC        ROUND(100 * SUM(sess_overall) / SUM(sess_possible), 2)      AS overall_absence_pct,
# MAGIC        ROUND(100 * SUM(persistent_absentees) / SUM(enrolments), 2) AS persistent_absence_pct,
# MAGIC        ROUND(100 * SUM(severe_absentees) / SUM(enrolments), 2)     AS severe_absence_pct
# MAGIC FROM workspace.edu_gold.school_year
# MAGIC WHERE education_phase IN ('State-funded primary', 'State-funded secondary')
# MAGIC GROUP BY ALL
# MAGIC ORDER BY education_phase, academic_year

# COMMAND ----------

# MAGIC %md ## 2. How do GCSE results vary with attendance?
# MAGIC Secondary schools grouped into five equal bands by their persistent absence rate, 2024/25 (final results).
# MAGIC This is a correlation across schools, not a measure of what attendance causes: schools with more absence also
# MAGIC tend to serve more disadvantaged pupils.

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH s AS (
# MAGIC   SELECT *, NTILE(5) OVER (ORDER BY persistent_absence_pct) AS absence_band
# MAGIC   FROM workspace.edu_gold.school_year
# MAGIC   WHERE academic_year = '2024/25' AND education_phase = 'State-funded secondary'
# MAGIC     AND attainment8_average IS NOT NULL AND persistent_absence_pct IS NOT NULL
# MAGIC )
# MAGIC SELECT absence_band,
# MAGIC        COUNT(*)                                                       AS schools,
# MAGIC        ROUND(MIN(persistent_absence_pct), 1)                          AS pa_from,
# MAGIC        ROUND(MAX(persistent_absence_pct), 1)                          AS pa_to,
# MAGIC        ROUND(SUM(attainment8_average * ks4_pupils) / SUM(ks4_pupils), 1) AS attainment8,
# MAGIC        ROUND(SUM(engmath_strong_pass_pct * ks4_pupils) / SUM(ks4_pupils), 1) AS engmath_grade5_pct,
# MAGIC        ROUND(100 * SUM(suspensions) / SUM(enrolments), 1)             AS suspensions_per_100_pupils
# MAGIC FROM s
# MAGIC GROUP BY absence_band
# MAGIC ORDER BY absence_band

# COMMAND ----------

# MAGIC %md ## 3. Which local authorities improved secondary persistent absence most between 2022/23 and 2024/25?

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH la AS (
# MAGIC   SELECT la_name, academic_year, persistent_absence_pct, enrolments
# MAGIC   FROM workspace.edu_gold.la_year
# MAGIC   WHERE education_phase = 'State-funded secondary' AND academic_year IN ('2022/23', '2024/25')
# MAGIC )
# MAGIC SELECT a.la_name,
# MAGIC        a.persistent_absence_pct AS pa_2022_23,
# MAGIC        b.persistent_absence_pct AS pa_2024_25,
# MAGIC        ROUND(b.persistent_absence_pct - a.persistent_absence_pct, 2) AS change_pts
# MAGIC FROM la a JOIN la b ON a.la_name = b.la_name AND a.academic_year = '2022/23' AND b.academic_year = '2024/25'
# MAGIC WHERE b.enrolments >= 5000
# MAGIC ORDER BY change_pts
# MAGIC LIMIT 10

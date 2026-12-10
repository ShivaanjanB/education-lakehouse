# Databricks notebook source
# MAGIC %md
# MAGIC # 04 Data quality checks
# MAGIC Each check is a SQL query that counts the rows breaking a rule, so 0 means pass. Results are appended to
# MAGIC `edu_gold.dq_results` with the run time, and the notebook fails if any check fails, which stops a scheduled job.

# COMMAND ----------

from datetime import datetime, timezone

CATALOG = "workspace"
S, G = f"{CATALOG}.edu_silver", f"{CATALOG}.edu_gold"

CHECKS = {
    # Keys
    "absence key unique": f"SELECT COUNT(*) FROM (SELECT academic_year, school_urn FROM {S}.absence GROUP BY ALL HAVING COUNT(*) > 1)",
    "school_year key unique": f"SELECT COUNT(*) FROM (SELECT academic_year, school_urn FROM {G}.school_year GROUP BY ALL HAVING COUNT(*) > 1)",
    "no missing school URN": f"SELECT COUNT(*) FROM {S}.absence WHERE school_urn IS NULL",
    # Arithmetic inside the source data
    "authorised + unauthorised = overall sessions":
        f"SELECT COUNT(*) FROM {S}.absence WHERE sess_authorised + sess_unauthorised <> sess_overall",
    "published absence % matches sessions (within 0.01)":
        f"SELECT COUNT(*) FROM {S}.absence WHERE sess_possible > 0 AND ABS(100 * sess_overall / sess_possible - overall_absence_pct) > 0.01",
    "persistent absentees <= enrolments": f"SELECT COUNT(*) FROM {S}.absence WHERE persistent_absentees > enrolments",
    "severe absentees <= persistent absentees": f"SELECT COUNT(*) FROM {S}.absence WHERE severe_absentees > persistent_absentees",
    # Ranges
    "absence % between 0 and 100": f"SELECT COUNT(*) FROM {S}.absence WHERE overall_absence_pct NOT BETWEEN 0 AND 100",
    "no negative suspension counts": f"SELECT COUNT(*) FROM {S}.exclusions WHERE suspensions < 0 OR permanent_exclusions < 0",
    "Attainment 8 between 0 and 90": f"SELECT COUNT(*) FROM {S}.ks4 WHERE attainment8_average NOT BETWEEN 0 AND 90",
    # Joins did not lose or multiply schools
    "gold keeps every silver school-year":
        f"SELECT ABS((SELECT COUNT(*) FROM {G}.school_year) - (SELECT COUNT(*) FROM {S}.absence))",
}

# Warnings are reported and stored but do not stop the run. This one began as an error and failed on its first run
# with 185 school-years. 138 were middle schools (no Year 11, so no GCSEs by design); most of the rest look like
# schools that changed URN, for example on becoming an academy, so the absence and GCSE files hold different URNs.
WARNINGS = {
    "secondary school-years since 2023/24 with no GCSE results (excluding middle schools)":
        f"""SELECT COUNT(*) FROM {G}.school_year WHERE education_phase = 'State-funded secondary'
            AND year_start >= 2023 AND ks4_version IS NULL AND enrolments >= 100
            AND lower(school_name) NOT LIKE '%middle%'""",
}

run_at = datetime.now(timezone.utc)
rows = [(run_at, name, sev, int(spark.sql(sql).first()[0]), sql)
        for sev, checks in (("error", CHECKS), ("warn", WARNINGS)) for name, sql in checks.items()]
result = spark.createDataFrame(rows, "run_at timestamp, check_name string, severity string, failing_rows long, query string")
result = result.withColumn("passed", result.failing_rows == 0)
result.write.mode("append").option("mergeSchema", "true").saveAsTable(f"{G}.dq_results")
display(result.select("check_name", "severity", "failing_rows", "passed"))

failed = [r.check_name for r in result.collect() if not r.passed and r.severity == "error"]
warned = [(r.check_name, r.failing_rows) for r in result.collect() if not r.passed and r.severity == "warn"]
assert not failed, f"Failed checks: {failed}"
print(f"All {len(CHECKS)} error checks passed; warnings: {warned or 'none'}")

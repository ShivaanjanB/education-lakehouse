# Education lakehouse: school attendance, behaviour and GCSE results on Databricks

Public Department for Education (DfE) school data goes through bronze, silver and gold layers in Databricks, runs as a
six-task Lakeflow Job, and is checked by twelve data-quality rules on every run. The gold tables put a school's
attendance, suspensions and GCSE results in one row per school per year, which is what a school or trust dashboard
would read.

Everything here was run on **Databricks Free Edition** (serverless compute, Unity Catalog, Delta tables) on
10 December 2026. The figures below are copied from that run.

## The data

Three school-level files from [Explore Education Statistics](https://explore-education-statistics.service.gov.uk/),
published under the Open Government Licence:

| Dataset | DfE file | Rows | Years |
|---|---|---|---|
| Absence, autumn and spring terms | `Absence_2term_school.csv` | 191,017 | 2016/17 to 2025/26 (no 2019/20, which was not collected during the pandemic) |
| Suspensions and permanent exclusions, by term | `exc_school_termly.csv` | 573,987 | 2016/17 to 2024/25 |
| Key stage 4 (GCSE) performance, by pupil group | Performance tables schools data | 137,975 | 2023/24 and 2024/25 final, 2025/26 provisional |

Together that is 902,979 rows covering about 21,000 primary, secondary and special schools a year.

## How it is built

```
DfE CSVs ──split by year──► landing volume ──Auto Loader──► bronze ──MERGE──► silver ──► gold ──► quality checks ──► insights
           (scripts/)       (/Volumes/...)   (incremental)   (strings)  (typed, keyed)  (school_year, la_year)
```

| Step | Notebook | What it does |
|---|---|---|
| Setup | `00_setup` | Creates the `edu_bronze`, `edu_silver` and `edu_gold` schemas and two Unity Catalog volumes. Safe to re-run |
| Bronze | `01_bronze` | Auto Loader with `trigger(availableNow=True)`: loads only files it has not seen, keeps every column as a string, and adds the source file and load time. Then reconciles every loaded file's row count against a manifest written when the files were split |
| Silver | `02_silver` | Casts numbers with `try_cast`, so DfE's letter codes (`z` not applicable, `c` confidential, `x` unavailable, `u` low reliability) become NULL and are counted per row in `suppressed_values` instead of failing the job. Writes with `MERGE` on each table's natural key, so re-running changes nothing. Final GCSE results replace provisional ones for the same year |
| Gold | `03_gold` | `school_year`: one row per school per year with attendance, suspensions and GCSE results. `la_year`: local-authority benchmarks, with rates recomputed from counts rather than averaged across schools |
| Quality | `04_quality` | Eleven error checks and one warning, stored in `edu_gold.dq_results` on every run. Any failed error check fails the job |
| Insights | `05_insights` | Three questions a trust leader would ask, in SQL |

The job definition is in [`job.yml`](job.yml) (pasted into the job's "Edit as YAML" view).

## What the run showed

**Incremental loading works.** The first load took 18 files (777,276 rows) with the newest year of each dataset held
back. After the three newest files were uploaded, the job loaded exactly those three (21,223 + 63,880 + 40,600 rows) and
re-read nothing else. Every file's row count matched the manifest, and every silver table matches its source file row
for row.

**Quality checks.** All eleven error checks pass, including two that test DfE's own arithmetic: authorised plus
unauthorised sessions equal total sessions, and the published absence percentage matches sessions missed over sessions
possible to within 0.01 points, for all 191,017 school-years.

**What the checks caught.**

- *A school counted under two councils.* Parkfield School (URN 139596) appears twice in two 2016/17 terms, under
  Bournemouth and under Dorset, after it changed local authority. One row has a headcount of 0 but 6 suspensions. A key
  of URN plus term is not unique, so the exclusions key includes the LA establishment number.
- *A rule that was wrong.* "Every secondary school has GCSE results" failed on its first run with 185 school-years. 138
  were middle schools, which have no Year 11. Most of the rest look like schools that changed URN, for example on
  becoming an academy, so the absence and GCSE files use different URNs. The rule is now a warning that excludes
  middle schools; 72 school-years remain across the three GCSE years, and linking predecessor and successor URNs is
  the next fix.

## Findings

**Persistent absence has fallen since its 2021/22 peak but is still far above pre-pandemic levels.** Persistent absence
means missing 10% or more of possible sessions; autumn and spring terms.

| | 2018/19 | 2021/22 | 2024/25 | 2025/26 |
|---|---|---|---|---|
| Primary | 8.4% | 18.2% | 13.3% | 13.3% |
| Secondary | 12.7% | 26.7% | 21.9% | 21.6% |

Severe absence in secondary schools (missing half or more of sessions) has gone the other way: 1.2% in 2018/19, 3.6% in
2025/26. The 2020/21 figures are not comparable, because pupils kept at home for pandemic reasons were not recorded as
absent.

**GCSE results fall steadily as persistent absence rises.** Secondary schools in 2024/25, split into five equal groups
of about 650 by their persistent absence rate (results weighted by pupils):

| Group | Persistent absence | Attainment 8 | Grade 5+ in English and maths | Suspensions per 100 pupils |
|---|---|---|---|---|
| Lowest absence | 1.1% to 15.9% | 58.5 | 68.0% | 7.3 |
| 2 | 15.9% to 20.4% | 49.4 | 50.7% | 14.4 |
| 3 | 20.4% to 24.0% | 45.8 | 43.9% | 20.6 |
| 4 | 24.0% to 28.3% | 43.1 | 38.2% | 29.1 |
| Highest absence | 28.3% to 70.9% | 38.5 | 30.8% | 50.0 |

This is a correlation across schools, not an effect of attendance: schools with more absence also tend to serve more
disadvantaged pupils, and this table does not adjust for that.

## Running it yourself

1. `python scripts/split_by_year.py` turns the three downloaded CSVs in `data/raw/` into yearly gzipped files and a
   manifest in `data/landing/` (55 MB in all).
2. Import the `notebooks/` folder into a Databricks workspace and run `00_setup`.
3. Upload `data/landing/*` to `/Volumes/workspace/edu_bronze/landing/` (Catalog > the volume > Upload to this volume).
4. Create a job from `job.yml` (replace `<you>`), or run notebooks `01` to `05` in order.

The raw data is not in this repository; the download links are in the table above.

## Limits and next steps

- **Absence is autumn and spring only**, because that is the school-level file DfE publishes; yearly suspension rates
  divide by the average termly headcount, where DfE uses the January census.
- **URN changes** split one school's history across two URNs. Next: a school-links table from DfE's Get Information
  about Schools register so a school's history follows it through academy conversion.
- **No disadvantage adjustment** in the findings. The KS4 silver table already holds results by disadvantage status, so
  the gap within each absence band is the next analysis.
- **One environment, no CI.** Next: a Databricks Asset Bundle with dev and prod targets.

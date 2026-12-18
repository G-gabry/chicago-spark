# Part 4: KPIs and analysis (uses the silver and gold tables from script 03)
from common import *
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

spark = get_spark("part4_kpis")
spark.read.format("delta").load(SILVER).createOrReplaceTempView("silver")
spark.read.format("delta").load(SILVER_VIOLATIONS).createOrReplaceTempView("violations")
os.makedirs(OUT + "/charts", exist_ok=True)

# ---- KPIs ----
print("KPI 1: overall fail rate and pass rate")
spark.sql("""SELECT COUNT(*) AS total_inspections,
             ROUND(100*AVG(CASE WHEN result_group='Fail' THEN 1 ELSE 0 END),2) AS fail_rate_pct,
             ROUND(100*AVG(CASE WHEN result_group IN ('Pass','Pass with Conditions') THEN 1 ELSE 0 END),2) AS pass_rate_pct
             FROM silver WHERE result_group <> 'Other'""").show()

print("KPI 2: average number of violations per inspection, by result")
spark.sql("""SELECT result_group, ROUND(AVG(violation_count),2) AS avg_violations
             FROM silver GROUP BY result_group ORDER BY avg_violations DESC""").show()

print("KPI 3: fail rate by risk level")
spark.sql("""SELECT risk_level, COUNT(*) AS inspections,
             ROUND(100*AVG(CASE WHEN result_group='Fail' THEN 1 ELSE 0 END),2) AS fail_rate_pct
             FROM silver WHERE result_group <> 'Other' GROUP BY risk_level ORDER BY fail_rate_pct DESC""").show()

print("KPI 4: inspections per year and fail rate per year")
by_year = spark.sql("""SELECT inspection_year, COUNT(*) AS inspections,
             ROUND(100*AVG(CASE WHEN result_group='Fail' THEN 1 ELSE 0 END),2) AS fail_rate_pct
             FROM silver WHERE result_group <> 'Other' AND inspection_year IS NOT NULL
             GROUP BY inspection_year ORDER BY inspection_year""")
by_year.show(30)

print("KPI 5: share of inspections that are re-inspections (type contains RE-INSPECTION)")
spark.sql("""SELECT ROUND(100*AVG(CASE WHEN inspection_type LIKE '%RE-INSPECTION%' THEN 1 ELSE 0 END),2) AS reinspection_pct
             FROM silver""").show()

# ---- outcomes by facility type ----
print("Facility types with the highest fail rate (at least 500 inspections)")
facility = spark.sql("""SELECT facility_type, COUNT(*) AS inspections,
             ROUND(100*AVG(CASE WHEN result_group='Fail' THEN 1 ELSE 0 END),2) AS fail_rate_pct
             FROM silver WHERE result_group <> 'Other' GROUP BY facility_type
             HAVING COUNT(*) >= 500 ORDER BY fail_rate_pct DESC LIMIT 10""")
facility.show(truncate=False)

# ---- violations ----
print("Top 10 most common violations")
top_v = spark.sql("""SELECT violation_name, MIN(violation_code) AS example_code, COUNT(*) AS times_found
             FROM violations GROUP BY violation_name ORDER BY times_found DESC LIMIT 10""")
top_v.show(truncate=60)

print("Violations that are much more common in failed inspections")
spark.sql("""SELECT violation_name, MIN(violation_code) AS example_code,
             SUM(CASE WHEN result_group='Fail' THEN 1 ELSE 0 END) AS in_failed,
             SUM(CASE WHEN result_group='Pass' THEN 1 ELSE 0 END) AS in_passed
             FROM violations GROUP BY violation_name HAVING COUNT(*) > 1000
             ORDER BY in_failed DESC LIMIT 10""").show(truncate=50)

# ---- charts (small results so toPandas is fine) ----
p = by_year.toPandas()
plt.figure(figsize=(8, 4))
plt.plot(p["inspection_year"], p["fail_rate_pct"], marker="o")
plt.title("Fail rate by year (%)")
plt.xlabel("Year"); plt.ylabel("Fail rate %")
plt.tight_layout(); plt.savefig(OUT + "/charts/fail_rate_by_year.png")

p = facility.toPandas()
plt.figure(figsize=(8, 4))
plt.barh(p["facility_type"], p["fail_rate_pct"])
plt.title("Facility types with highest fail rate (%)")
plt.tight_layout(); plt.savefig(OUT + "/charts/fail_rate_by_facility.png")

p = top_v.toPandas()
plt.figure(figsize=(8, 4))
plt.barh(p["violation_name"].str.slice(0, 40), p["times_found"])
plt.title("Top 10 violations")
plt.tight_layout(); plt.savefig(OUT + "/charts/top_violations.png")
print("charts saved in", OUT + "/charts")
spark.stop()

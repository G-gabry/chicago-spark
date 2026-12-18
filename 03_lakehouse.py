# Part 3: CSV -> Parquet -> Bronze -> Silver -> Gold, data quality, Delta operations
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from common import *

spark = get_spark("part3_lakehouse")

# ---------- BRONZE: raw data as it is, plus two audit columns ----------
raw = spark.read.parquet(PARQUET_SNAPPY).drop("inspection_dt", "inspection_year")
bronze = (raw.withColumn("ingest_time", F.current_timestamp())
             .withColumn("source_file", F.lit("food_inspections.csv")))
bronze.write.format("delta").mode("overwrite").save(BRONZE)
print("Bronze rows:", spark.read.format("delta").load(BRONZE).count())

# ---------- SILVER: clean data ----------
b = spark.read.format("delta").load(BRONZE)
# The real data has no invalid rows after parsing, so to show that the quality check works
# I add 4 fake test rows with problems (bad date, bad latitude, missing result).
# They only go through the checks and into the rejects table, they never reach silver.
from pyspark.sql import Window
test_rows = b.limit(4).withColumn("n", F.row_number().over(Window.orderBy("inspection_id")))
test_rows = test_rows.withColumn("inspection_id", F.col("inspection_id") + 90000000)
test_rows = (test_rows.withColumn("inspection_date", F.when(F.col("n") == 1, F.lit("13/45/2020"))
                                  .when(F.col("n") == 2, F.lit("01/01/2090")).otherwise(F.col("inspection_date")))
             .withColumn("latitude", F.when(F.col("n") == 3, F.lit(55.0)).otherwise(F.col("latitude")))
             .withColumn("results", F.when(F.col("n") == 4, F.lit(None).cast("string")).otherwise(F.col("results")))
             .drop("n"))
cleaned = clean_to_silver(b.unionByName(test_rows))

# data quality: valid rows go to silver, invalid rows go to the rejects table
valid, invalid = split_valid_invalid(cleaned)

# duplicates: by inspection_id, and also same record with a different id
before = valid.count()
valid = remove_duplicates(valid)
print("Duplicates removed:", before - valid.count())

valid.write.format("delta").mode("overwrite").partitionBy("inspection_year").save(SILVER)
invalid.write.format("delta").mode("overwrite").save(REJECTS)

silver = spark.read.format("delta").load(SILVER)
print("Silver schema:")
silver.printSchema()
print("Silver rows:", silver.count())
print("Rejected rows:", spark.read.format("delta").load(REJECTS).count())
print("Data quality result - rejected rows by reason:")
spark.read.format("delta").load(REJECTS).groupBy("reject_reason").count().show(truncate=False)

print("Rejected records (kept for review):")
spark.read.format("delta").load(REJECTS).select("inspection_id", "inspection_date", "results",
                                                "latitude", "reject_reason").show(truncate=False)

# violations table (one row per violation)
parse_violations(silver).write.format("delta").mode("overwrite").save(SILVER_VIOLATIONS)
spark.read.format("delta").load(SILVER_VIOLATIONS).show(5, truncate=60)

# a few more simple checks, saved as a small table for review
checks = [
    ("inspection_id is not null", silver.filter(F.col("inspection_id").isNull()).count()),
    ("duplicate inspection_id", silver.count() - silver.select("inspection_id").distinct().count()),
    ("result_group = Other", silver.filter(F.col("result_group") == "Other").count()),
    ("facility_type = UNKNOWN", silver.filter(F.col("facility_type") == "UNKNOWN").count()),
    ("risk_level = Unknown", silver.filter(F.col("risk_level") == "Unknown").count()),
]
dq = spark.createDataFrame(checks, ["check_name", "bad_rows"])
dq.write.format("delta").mode("overwrite").save(OUT + "/delta/dq_results")
dq.show(truncate=False)

# ---------- GOLD: tables for analysis ----------
silver.createOrReplaceTempView("silver")
spark.read.format("delta").load(SILVER_VIOLATIONS).createOrReplaceTempView("violations")

gold_queries = {
    "results_by_year": """SELECT inspection_year, result_group, COUNT(*) AS inspections
                          FROM silver GROUP BY inspection_year, result_group""",
    "results_by_risk": """SELECT risk_level, result_group, COUNT(*) AS inspections
                          FROM silver GROUP BY risk_level, result_group""",
    "results_by_facility": """SELECT facility_type, COUNT(*) AS inspections,
                              ROUND(100 * AVG(CASE WHEN result_group = 'Fail' THEN 1 ELSE 0 END), 2) AS fail_rate
                              FROM silver GROUP BY facility_type HAVING COUNT(*) >= 100""",
    "top_violations": """SELECT violation_name, MIN(violation_code) AS example_code,
                         COUNT(*) AS times_found,
                         SUM(CASE WHEN result_group = 'Fail' THEN 1 ELSE 0 END) AS times_in_failed
                         FROM violations GROUP BY violation_name""",
}
for name, sql in gold_queries.items():
    spark.sql(sql).write.format("delta").mode("overwrite").save(f"{GOLD}/{name}")
    print("Gold table created:", name)
    spark.read.format("delta").load(f"{GOLD}/{name}").show(5, truncate=40)

# ---------- DELTA OPERATIONS (done on a small demo table so the main tables stay clean) ----------
DEMO = OUT + "/delta/demo"
silver.limit(1000).write.format("delta").mode("overwrite").save(DEMO)     # version 0

# 1. APPEND (version 1): add 200 more rows that are not in the table yet
more = silver.filter(F.col("inspection_year") == 2023).limit(200)
more.write.format("delta").mode("append").save(DEMO)
print("rows after append:", spark.read.format("delta").load(DEMO).count())

# 2. MERGE (version 2): update results for some rows and insert one new row
demo = DeltaTable.forPath(spark, DEMO)
some_ids = [r[0] for r in spark.read.format("delta").load(DEMO).select("inspection_id").limit(5).collect()]
updates = (spark.read.format("delta").load(DEMO).filter(F.col("inspection_id").isin(some_ids))
           .withColumn("results", F.lit("PASS")).withColumn("result_group", F.lit("Pass")))
new_row = (silver.filter(F.col("inspection_year") == 2010).limit(1))
updates = updates.unionByName(new_row)
(demo.alias("t").merge(updates.alias("s"), "t.inspection_id = s.inspection_id")
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
print("rows after merge:", spark.read.format("delta").load(DEMO).count())

# 3. SCHEMA EVOLUTION (version 3): add a new column
evolved = spark.read.format("delta").load(DEMO).limit(10).withColumn("reviewed_by", F.lit("student"))
evolved.write.format("delta").mode("append").option("mergeSchema", "true").save(DEMO)
print("new schema has reviewed_by:", "reviewed_by" in spark.read.format("delta").load(DEMO).columns)

# 4. CONSTRAINT: latitude must be between 41 and 43 (or null)
spark.sql("DROP TABLE IF EXISTS demo_tbl")
demo_abs = os.path.abspath(DEMO).replace("\\", "/")
spark.sql(f"CREATE TABLE demo_tbl USING DELTA LOCATION '{demo_abs}'")
spark.sql("ALTER TABLE demo_tbl ADD CONSTRAINT lat_ok CHECK (latitude IS NULL OR latitude BETWEEN 41 AND 43)")
bad = spark.read.format("delta").load(DEMO).limit(1).withColumn("latitude", F.lit(99.0)) \
          .withColumn("inspection_id", F.lit(-1))
try:
    bad.write.format("delta").mode("append").save(DEMO)
    print("ERROR: bad row was written, constraint did not work")
except Exception as e:
    msg = str(e)
    print("Constraint blocked the bad row:", msg[msg.find("CHECK constraint"):][:160].replace("\n", " "))

# 5. HISTORY and TIME TRAVEL
print("Table history:")
demo.history().select("version", "timestamp", "operation", "operationMetrics").show(truncate=60)
for v in [0, 1, 2]:
    n = spark.read.format("delta").option("versionAsOf", v).load(DEMO).count()
    print(f"rows in version {v}: {n}")
spark.stop()

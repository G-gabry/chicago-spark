# Part 5: incremental batches (3 date ranges) and safe reruns (optimizations are in script 06)
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from common import *

spark = get_spark("part5_incremental")
INC_SILVER = OUT + "/delta/inc_silver"

# the 3 batches are based on inspection date
batches = [("batch 1 (initial load)", "2010-01-01", "2016-12-31"),
           ("batch 2", "2017-01-01", "2021-12-31"),
           ("batch 3", "2022-01-01", "2099-12-31")]

bronze = spark.read.format("delta").load(BRONZE)


def process_batch(name, start, end):
    # take only the rows of this date range from bronze, clean them and MERGE into silver
    part = bronze.withColumn("d", F.to_date("inspection_date", "MM/dd/yyyy")) \
                 .filter(F.col("d").between(start, end)).drop("d")
    valid, invalid = split_valid_invalid(clean_to_silver(part))
    valid = remove_duplicates(valid)
    if not DeltaTable.isDeltaTable(spark, INC_SILVER):
        valid.write.format("delta").mode("overwrite").save(INC_SILVER)       # initial load
    else:
        target = DeltaTable.forPath(spark, INC_SILVER)
        # MERGE: same inspection_id is updated, new ids are inserted, so no duplicates
        (target.alias("t").merge(valid.alias("s"), "t.inspection_id = s.inspection_id")
               .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    total = spark.read.format("delta").load(INC_SILVER).count()
    print(f"{name}: valid rows in this batch = {valid.count()}, silver total = {total}")


import shutil
shutil.rmtree(INC_SILVER, ignore_errors=True)    # start clean so the test can be repeated

for name, s, e in batches:
    process_batch(name, s, e)

print("\nRerun batch 2 two more times. The total must stay the same.")
process_batch("batch 2 rerun 1", batches[1][1], batches[1][2])
process_batch("batch 2 rerun 2", batches[1][1], batches[1][2])

inc = spark.read.format("delta").load(INC_SILVER)
dups = inc.count() - inc.select("inspection_id").distinct().count()
print("duplicate inspection_ids in silver:", dups)
DeltaTable.forPath(spark, INC_SILVER).history().selectExpr("version", "operation",
    "operationMetrics['numTargetRowsInserted'] as inserted",
    "operationMetrics['numTargetRowsUpdated'] as updated",
    "operationMetrics['numOutputRows'] as written").orderBy("version").show()
spark.stop()

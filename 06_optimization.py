# Part 5 (second half): query performance before and after 3 optimizations
# This is a separate script so that the timings start from a clean Spark session.
from pyspark.sql import functions as F
from common import *

spark = get_spark("part5_optimization")
part = spark.read.parquet(PARQUET_SNAPPY)          # partitioned by inspection_year (from part 2)

# the same data written without partitions, to compare with partition pruning
part.write.mode("overwrite").parquet(OUT + "/parquet_flat")
flat = spark.read.parquet(OUT + "/parquet_flat")


def avg_time(func, n=3):
    func()      # warm up run, not counted
    return round(sum(time_it(func)[1] for _ in range(n)) / n, 2)


def show_plan(title, df):
    print("\n===== PLAN:", title, "=====")
    df.explain("formatted")


results = []

# Optimization 1: partition pruning
def year_query(df):
    return df.filter(F.col("inspection_year") == 2019).groupBy("results").count()

results.append(("Partition pruning (year = 2019)",
                avg_time(lambda: year_query(flat).collect()),
                avg_time(lambda: year_query(part).collect())))
show_plan("not partitioned", year_query(flat))
show_plan("partitioned (look for PartitionFilters)", year_query(part))

# Optimization 2: caching (the same data is used many times)
# note: a new query is built for every run, otherwise Spark reuses old shuffle files and the time is not fair
failed = part.filter(F.col("results") == "Fail").select("facility_type", "risk", "inspection_year")

def by_type():
    return failed.groupBy("facility_type").count()

before = avg_time(lambda: by_type().collect())
show_plan("before cache", by_type())
failed.cache()
failed.count()      # this fills the cache
after = avg_time(lambda: by_type().collect())
show_plan("after cache (look for InMemoryTableScan)", by_type())
results.append(("Caching (group by on failed rows)", before, after))
failed.unpersist()

# Optimization 3: broadcast join with a small table
risk_info = spark.sql("SELECT * FROM VALUES ('Risk 1 (High)', 1), ('Risk 2 (Medium)', 2), "
                      "('Risk 3 (Low)', 3) AS t(risk, risk_rank)")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)    # turn off auto broadcast for the "before" test

def normal():
    return part.join(risk_info, "risk").groupBy("risk_rank").count()

def broadcast():
    return part.join(F.broadcast(risk_info), "risk").groupBy("risk_rank").count()

results.append(("Broadcast join (inspections + risk table)",
                avg_time(lambda: normal().collect()), avg_time(lambda: broadcast().collect())))
show_plan("normal join (SortMergeJoin)", normal())
show_plan("broadcast join (BroadcastHashJoin)", broadcast())

print("\n| Optimization | Before (sec) | After (sec) |")
print("|---|---|---|")
for r in results:
    print(f"| {r[0]} | {r[1]} | {r[2]} |")
spark.stop()

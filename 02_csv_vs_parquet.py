# Part 2: CSV vs Parquet (storage size, query time, compression, query plans)
from pyspark.sql import functions as F
from common import *

spark = get_spark("part2_parquet")
csv_df = add_date_columns(read_csv(spark))

# --- write parquet with two compression types, partitioned by inspection year ---
# rows with no year go into a "null" partition, that is ok for this test
for codec, path in [("snappy", PARQUET_SNAPPY), ("gzip", PARQUET_GZIP)]:
    _, secs = time_it(lambda: csv_df.write.mode("overwrite").option("compression", codec)
                      .partitionBy("inspection_year").parquet(path))
    print(f"write parquet {codec}: {secs} sec, size {dir_size_mb(path)} MB")

print("CSV size MB:", round(os.path.getsize(CSV_PATH) / 1024 / 1024, 2))

parquet_df = spark.read.parquet(PARQUET_SNAPPY)

# --- three (four) equivalent queries, one function so csv and parquet use the same code ---
def q1(df):  # count by result
    return df.groupBy("results").count().orderBy(F.desc("count")).collect()

def q2(df):  # failed inspections per risk
    return df.filter(F.col("results") == "Fail").groupBy("risk").count().collect()

def q3(df):  # top 10 facility types by number of inspections
    return df.groupBy("facility_type").count().orderBy(F.desc("count")).limit(10).collect()

def q4(df):  # filter on one year (parquet can skip the other year folders)
    return df.filter(F.col("inspection_year") == 2019).filter(F.col("results") == "Fail").count()

queries = [("Q1 count by result", q1), ("Q2 fails per risk", q2),
           ("Q3 top facility types", q3), ("Q4 fails in 2019", q4)]

print("\nQuery times (seconds). Each query has 1 warm up run, then 3 timed runs (average).")
print("| Query | CSV | Parquet (snappy) |")
print("|---|---|---|")
for name, q in queries:
    times = {}
    for label, d in [("csv", csv_df), ("parquet", parquet_df)]:
        q(d)    # warm up run, not counted
        runs = [time_it(lambda: q(d))[1] for _ in range(3)]
        times[label] = round(sum(runs) / 3, 2)
    print(f"| {name} | {times['csv']} | {times['parquet']} |")

# --- compare the compression types with the same query ---
print("\nCompression comparison")
print("| Codec | Size MB | Q1 time | Q4 time |")
print("|---|---|---|---|")
for codec, path in [("snappy", PARQUET_SNAPPY), ("gzip", PARQUET_GZIP)]:
    d = spark.read.parquet(path)
    q1(d); q4(d)    # warm up
    t1 = round(sum(time_it(lambda: q1(d))[1] for _ in range(3)) / 3, 2)
    t4 = round(sum(time_it(lambda: q4(d))[1] for _ in range(3)) / 3, 2)
    print(f"| {codec} | {dir_size_mb(path)} | {t1} | {t4} |")

# --- query plans for Q4 ---
print("\n===== PLAN: Q4 on CSV =====")
csv_df.filter(F.col("inspection_year") == 2019).filter(F.col("results") == "Fail").explain("formatted")
print("\n===== PLAN: Q4 on Parquet (look for PartitionFilters) =====")
parquet_df.filter(F.col("inspection_year") == 2019).filter(F.col("results") == "Fail").explain("formatted")
spark.stop()

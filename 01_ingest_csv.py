# Part 1: load the csv with an explicit schema and look at the data
from pyspark.sql import functions as F
from common import *

spark = get_spark("part1_ingest")
df = read_csv(spark)

print("Download date:", open("data/download_date.txt").read().strip())
print("Schema:")
df.printSchema()

print("Sample records:")
df.show(5, truncate=40)

total = df.count()
print("Number of rows:", total)

# missing values per column
print("Missing values per column:")
missing = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns])
missing.show(vertical=True)

# basic statistics for the numeric columns
df.select("inspection_id", "latitude", "longitude").describe().show()

# date range of the data
d = add_date_columns(df)
d.select(F.min("inspection_dt").alias("first_date"), F.max("inspection_dt").alias("last_date")).show()
print("Rows with a date that could not be parsed:", d.filter(F.col("inspection_dt").isNull()).count())

# a few simple counts to understand the columns
df.groupBy("results").count().orderBy(F.desc("count")).show()
df.groupBy("risk").count().orderBy(F.desc("count")).show()
spark.stop()

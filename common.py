# common.py - shared settings and helper functions for all the scripts
import os
import glob
import time
from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
from delta import configure_spark_with_delta_pip

# folders (data and output folders are NOT uploaded to git)
CSV_PATH = "data/food_inspections.csv"
OUT = "output"
PARQUET_SNAPPY = OUT + "/parquet_snappy"
PARQUET_GZIP = OUT + "/parquet_gzip"
BRONZE = OUT + "/delta/bronze"
SILVER = OUT + "/delta/silver"
SILVER_VIOLATIONS = OUT + "/delta/silver_violations"
REJECTS = OUT + "/delta/rejects"
GOLD = OUT + "/delta/gold"


def get_spark(name="food_inspections"):
    # local Spark with Delta Lake turned on
    builder = (SparkSession.builder.master("local[*]").appName(name)
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.driver.memory", "4g")
               .config("spark.sql.shuffle.partitions", "8")
               .config("spark.sql.session.timeZone", "UTC"))
    # Windows only: if NOFS_JAR is set, use a small local file system class that does not
    # need winutils.exe (see windows_fs/ folder). On Linux/Mac you do not need this.
    nofs = os.environ.get("NOFS_JAR")
    if nofs:
        # the delta jars are put on the classpath by hand (downloaded once by the normal way)
        jars = [nofs] + glob.glob(os.path.expanduser("~/.ivy2/jars/*.jar"))
        builder = (builder.config("spark.driver.extraClassPath", ";".join(jars))
                   .config("spark.hadoop.fs.file.impl", "NoPermLocal")
                   .config("spark.hadoop.fs.AbstractFileSystem.file.impl", "NoPermLocalFs")
                   .config("spark.hadoop.fs.file.impl.disable.cache", "true"))
        spark = builder.getOrCreate()
    else:
        spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


# explicit schema (everything that is not a number is read as string first)
schema = StructType([
    StructField("Inspection ID", IntegerType()),
    StructField("DBA Name", StringType()),
    StructField("AKA Name", StringType()),
    StructField("License #", StringType()),
    StructField("Facility Type", StringType()),
    StructField("Risk", StringType()),
    StructField("Address", StringType()),
    StructField("City", StringType()),
    StructField("State", StringType()),
    StructField("Zip", StringType()),
    StructField("Inspection Date", StringType()),   # format MM/dd/yyyy, converted later
    StructField("Inspection Type", StringType()),
    StructField("Results", StringType()),
    StructField("Violations", StringType()),
    StructField("Latitude", DoubleType()),
    StructField("Longitude", DoubleType()),
    StructField("Location", StringType()),
])

new_names = ["inspection_id", "dba_name", "aka_name", "license_no", "facility_type", "risk",
             "address", "city", "state", "zip", "inspection_date", "inspection_type",
             "results", "violations", "latitude", "longitude", "location"]


def read_csv(spark):
    # read the csv with the explicit schema, then use simple column names
    df = (spark.read.option("header", True).option("multiLine", True)
          .option("escape", '"').schema(schema).csv(CSV_PATH))
    return df.toDF(*new_names)


def add_date_columns(df):
    # inspection_date is a string like 12/16/2026, so convert it and add the year
    df = df.withColumn("inspection_dt", F.to_date("inspection_date", "MM/dd/yyyy"))
    return df.withColumn("inspection_year", F.year("inspection_dt"))


def clean_to_silver(df):
    """Cleaning rules for the silver layer. df must have the bronze columns."""
    df = df.withColumn("inspection_dt", F.to_date("inspection_date", "MM/dd/yyyy"))
    df = df.withColumn("inspection_year", F.year("inspection_dt"))
    # trim text columns and make names the same style
    for c in ["dba_name", "aka_name", "facility_type", "address", "city", "state", "inspection_type", "results"]:
        df = df.withColumn(c, F.upper(F.trim(F.col(c))))
    df = df.withColumn("city", F.when(F.col("city").isin("CHICAGO", "CCHICAGO", "CHICAGOCHICAGO", "CHICAGOO", "CHICAGO."), "CHICAGO").otherwise(F.col("city")))
    # missing facility type becomes UNKNOWN
    df = df.withColumn("facility_type", F.when(F.col("facility_type").isNull() | (F.col("facility_type") == ""), "UNKNOWN").otherwise(F.col("facility_type")))
    # risk: "Risk 1 (High)" -> risk_level = "High"
    df = df.withColumn("risk_level", F.regexp_extract("risk", r"\((\w+)\)", 1))
    df = df.withColumn("risk_level", F.when(F.col("risk_level").isNull() | (F.col("risk_level") == ""), "Unknown").otherwise(F.col("risk_level")))
    # zip should be 5 digits
    df = df.withColumn("zip", F.when(F.col("zip").rlike(r"^\d{5}$"), F.col("zip")).otherwise(None))
    # simple result group
    df = df.withColumn("result_group", F.when(F.col("results") == "PASS", "Pass")
                       .when(F.col("results") == "PASS W/ CONDITIONS", "Pass with Conditions")
                       .when(F.col("results") == "FAIL", "Fail")
                       .otherwise("Other"))
    # number of violations in the text
    df = df.withColumn("violation_count", F.when(F.col("violations").isNull(), 0)
                       .otherwise(F.size(F.split("violations", r"\s\|\s"))))
    return df


def split_valid_invalid(df):
    """Returns (valid, invalid). invalid has a column reject_reason."""
    reason = (F.when(F.col("inspection_id").isNull(), "missing inspection_id")
              .when(F.col("inspection_dt").isNull(), "bad or missing inspection date")
              .when(F.col("inspection_dt") > F.current_date(), "inspection date in the future")
              .when(F.col("results").isNull(), "missing result")
              .when(F.col("latitude").isNotNull() & ~F.col("latitude").between(41, 43), "latitude outside Chicago")
              .when(F.col("longitude").isNotNull() & ~F.col("longitude").between(-89, -87), "longitude outside Chicago"))
    df = df.withColumn("reject_reason", reason)
    valid = df.filter(F.col("reject_reason").isNull()).drop("reject_reason")
    invalid = df.filter(F.col("reject_reason").isNotNull())
    return valid, invalid


def remove_duplicates(df):
    """1) same inspection_id twice  2) same record saved again under a new inspection_id."""
    df = df.dropDuplicates(["inspection_id"])
    same_record = [c for c in new_names if c != "inspection_id"]
    # keep the smallest inspection_id, so a rerun always keeps the same row
    w = Window.partitionBy(*same_record).orderBy("inspection_id")
    return df.withColumn("n", F.row_number().over(w)).filter(F.col("n") == 1).drop("n")


def parse_violations(silver_df):
    """One row per violation. Text looks like: '10. SOMETHING - Comments: ... | 34. OTHER - Comments: ...'"""
    v = silver_df.select("inspection_id", "inspection_dt", "inspection_year", "result_group",
                         F.explode(F.split("violations", r"\s\|\s")).alias("violation_text"))
    v = v.withColumn("violation_code", F.regexp_extract("violation_text", r"^\s*(\d+)\.", 1).cast("int"))
    v = v.withColumn("violation_name", F.trim(F.regexp_extract("violation_text", r"^\s*\d+\.\s*(.*?)(\s-\sComments:|$)", 1)))
    return v.filter(F.col("violation_code").isNotNull())


def dir_size_mb(path):
    # total size of all files in a folder
    total = 0
    # on Windows long paths need the \\?\ prefix, otherwise python cannot see the files
    if os.name == "nt":
        path = "\\\\?\\" + os.path.abspath(path)
    for root, dirs, files in os.walk(path):
        for f in files:
            if f.endswith(".crc"):      # small checksum files, not real data
                continue
            full = os.path.join(root, f)
            if os.path.exists(full):
                total += os.path.getsize(full)
    return round(total / 1024 / 1024, 2)


def time_it(func):
    # run func and return (result, seconds)
    start = time.time()
    result = func()
    return result, round(time.time() - start, 2)

# Chicago Food Inspections: Spark Lakehouse Pipeline

Big Data Engineering assignment using PySpark and Delta Lake.

## Setup
1. Install Python 3.11 and Java 17 (Spark needs Java).
2. `pip install -r requirements.txt`
3. On Windows, Spark normally needs `winutils.exe` in `%HADOOP_HOME%\bin`. I could not use it on my laptop
   (it needs an extra Microsoft runtime), so I used a small local file system class instead (`windows_fs/`).
   See "Windows without winutils" below. Linux and Mac need nothing extra.
4. Download the dataset into `data/food_inspections.csv`:
   https://data.cityofchicago.org/api/v3/views/4ijn-s7e5/export.csv?accessType=DOWNLOAD
   and write the download date into `data/download_date.txt`.

## Run (in this order)
```
python 01_ingest_csv.py        # Part 1: schema, sample, missing values
python 02_csv_vs_parquet.py    # Part 2: CSV vs Parquet, compression, plans
python 03_lakehouse.py         # Part 3: bronze, silver, gold, quality checks, Delta operations
python 04_kpis.py              # Part 4: KPIs and charts
python 05_incremental.py       # Part 5: batches and reruns
python 06_optimization.py      # Part 5: optimizations and query plans
```
Output (Parquet, Delta, charts) goes to `output/`. The `data/` and `output/` folders are not in git.

## Files
- `common.py` - schema, Spark setup, cleaning and validation functions used by all scripts

## Windows without winutils
1. The Delta jars must already be in `~/.ivy2/jars` (Spark downloads them the first time a Delta session starts).
2. Compile the classes:
   `javac -cp "<pyspark folder>/jars/*" -d classes windows_fs/*.java` then `jar cf nofs.jar -C classes .`
3. Set `NOFS_JAR` to the full path of `nofs.jar` (forward slashes) and set `HADOOP_HOME` to a folder
   that has an empty `bin` folder.

`run_windows.ps1` is the helper I used. The paths inside it are for my laptop, change them for another one.

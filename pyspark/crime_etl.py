
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, upper, sum, desc

# Project paths
BASE_DIR = Path(__file__).resolve().parent.parent

RAW_FILE = BASE_DIR / "data" / "raw" / "Crime_Raw_Data.csv"
CLEAN_PATH = BASE_DIR / "data" / "processed" / "crime_cleaned"
STATE_PATH = BASE_DIR / "data" / "output" / "state_kpi"
DISTRICT_PATH = BASE_DIR / "data" / "output" / "district_kpi"

# Create Spark session
spark = SparkSession.builder \
    .appName("Crime Data Pipeline") \
    .getOrCreate()

# Extract data
df = spark.read.csv(
    str(RAW_FILE),
    header=True,
    inferSchema=True
)

print("Original Records:", df.count())

# Clean data
df = df.withColumn("STATE/UT", upper(trim(col("STATE/UT"))))
df = df.withColumn("DISTRICT", upper(trim(col("DISTRICT"))))

df = df.dropDuplicates()

df = df.filter(
    col("STATE/UT").isNotNull() &
    col("DISTRICT").isNotNull() &
    col("YEAR").isNotNull()
)

crime_columns = [
    c for c in df.columns
    if c not in ["STATE/UT", "DISTRICT", "YEAR"]
]

df = df.fillna(0, subset=crime_columns)

print("Cleaned Records:", df.count())

# Save cleaned data
df.write \
    .mode("overwrite") \
    .option("header", True) \
    .csv(str(CLEAN_PATH))

# State total records
state_df = df.filter(col("DISTRICT") == "ZZ TOTAL")

# Overall crime KPIs
state_df.agg(
    sum("TOTAL IPC CRIMES").alias("Total IPC Crimes"),
    sum("MURDER").alias("Total Murders"),
    sum("RAPE").alias("Total Rape"),
    sum("THEFT").alias("Total Theft")
).show()

# State-wise crime analysis
state_kpi = state_df.groupBy("STATE/UT").agg(
    sum("TOTAL IPC CRIMES").alias("Total IPC"),
    sum("MURDER").alias("Total Murders"),
    sum("RAPE").alias("Total Rape"),
    sum("THEFT").alias("Total Theft")
)

state_kpi.orderBy(desc("Total IPC")).show(10, truncate=False)

state_kpi.write \
    .mode("overwrite") \
    .option("header", True) \
    .csv(str(STATE_PATH))

# District-wise crime analysis
district_df = df.filter(col("DISTRICT") != "ZZ TOTAL")

district_kpi = district_df.groupBy("STATE/UT", "DISTRICT").agg(
    sum("TOTAL IPC CRIMES").alias("Total IPC"),
    sum("MURDER").alias("Total Murders"),
    sum("RAPE").alias("Total Rape"),
    sum("THEFT").alias("Total Theft")
)

district_kpi.orderBy(desc("Total IPC")).show(10, truncate=False)

district_kpi.write \
    .mode("overwrite") \
    .option("header", True) \
    .csv(str(DISTRICT_PATH))

print("Crime Data Pipeline Completed!")

spark.stop()


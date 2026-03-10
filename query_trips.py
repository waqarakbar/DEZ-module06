import pyspark
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .master("local[*]") \
    .appName('TaxiDataQuery') \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# Read the generated Parquet files
df = spark.read.parquet("data/processed/yellow/2025/11/")

# Since we loaded the 2020-11 data, we look for 2020-11-15
count = df.filter(
    (F.col("tpep_pickup_datetime") >= "2025-11-15 00:00:00") &
    (F.col("tpep_pickup_datetime") < "2025-11-16 00:00:00")
).count()

print("="*40)
print(f"Number of trips on Nov 15: {count}")
print("="*40)

spark.stop()

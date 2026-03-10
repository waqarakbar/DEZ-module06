import pyspark
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .master("local[*]") \
    .appName('TaxiDataQuery2024') \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# Check October 2024
df_oct = spark.read.parquet("data/raw/yellow/2024/10/yellow_tripdata_2024_10.parquet")
count_oct = df_oct.filter(
    (F.col("tpep_pickup_datetime") >= "2024-10-15 00:00:00") &
    (F.col("tpep_pickup_datetime") < "2024-10-16 00:00:00")
).count()

# Check November 2024 
df_nov = spark.read.parquet("data/raw/yellow/2024/11/yellow_tripdata_2024_11.parquet")
count_nov = df_nov.filter(
    (F.col("tpep_pickup_datetime") >= "2024-11-15 00:00:00") &
    (F.col("tpep_pickup_datetime") < "2024-11-16 00:00:00")
).count()

print("="*40)
print(f"Number of trips on Oct 15 2024: {count_oct}")
print(f"Number of trips on Nov 15 2024: {count_nov}")
print("="*40)

spark.stop()

import os
import pyspark
from pyspark.sql import SparkSession

# Initialize SparkSession
spark = SparkSession.builder \
    .master("local[*]") \
    .appName('TaxiDataProcessing') \
    .getOrCreate()

print(f"Spark version: {spark.version}")

# Input and Output paths
input_path = "data/raw/yellow/2025/11/yellow_tripdata_2025_11.csv.gz"
output_path = "data/processed/yellow/2025/11/"

# Ensure output directory exists and is empty
os.makedirs(output_path, exist_ok=True)
os.system(f"rm -rf {output_path}*")

# Read the CSV data
print(f"Reading data from {input_path}...")
df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv(input_path)

# Repartition to 4 partitions
print("Repartitioning DataFrame to 4 partitions...")
df_repartitioned = df.repartition(4)

# Write to Parquet
print(f"Writing to Parquet at {output_path}...")
df_repartitioned.write.parquet(output_path, mode="overwrite")

print("Processing complete!")
spark.stop()

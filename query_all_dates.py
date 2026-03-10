import pyspark
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.master("local[*]").appName('Search').getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet("data/processed/yellow/2025/11/")

# Convert datetime to date and count
counts = df.withColumn("date", F.to_date("tpep_pickup_datetime")) \
           .groupBy("date") \
           .count() \
           .orderBy(F.desc("count"))

counts.show(20)

spark.stop()

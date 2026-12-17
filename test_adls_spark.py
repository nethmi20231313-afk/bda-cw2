import os
import sys

# Ensure Spark uses the same Python interpreter
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession

# Quick test that Spark can read straight from ADLS Gen2
account_name = "globalmartstorageacc"
account_key = os.environ["AZURE_STORAGE_KEY"]

raw_file = f"abfss://bronze@{account_name}.dfs.core.windows.net/raw/consumer_electronics_sales_data.csv"

spark = (
    SparkSession.builder
    .appName("Globalmart-ADLS-Connection-Test")
    .master("local[*]")
    .config("spark.jars.packages", "org.apache.hadoop:hadoop-azure:3.3.4")
    .config(f"spark.hadoop.fs.azure.account.key.{account_name}.dfs.core.windows.net", account_key)
    .getOrCreate()
)

df = spark.read.option("header", True).option("inferSchema", True).csv(raw_file)

print("Spark version:", spark.version)
print("Dataset schema:")
df.printSchema()

print("First 5 records:")
df.show(5, truncate=False)

print("Total records:", df.count())

spark.stop()
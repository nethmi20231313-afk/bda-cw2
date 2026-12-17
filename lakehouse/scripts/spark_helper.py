# Helper functions used by the bronze, silver and gold scripts
# so the Spark and Azure setup is not repeated in every file

import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

account_name = "globalmartstorageacc"


def get_path(container, folder):
    # builds the ADLS Gen2 path for a folder inside a container
    return f"abfss://{container}@{account_name}.dfs.core.windows.net/{folder}"


def create_spark_session(app_name):
    # the access key is set as an environment variable so it is not saved in the code
    account_key = os.environ["AZURE_STORAGE_KEY"]

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # UTC so the generated times are the same on any computer
        .config("spark.sql.session.timeZone", "UTC")
        .config(f"spark.hadoop.fs.azure.account.key.{account_name}.dfs.core.windows.net", account_key)
    )

    # hadoop-azure lets Spark read and write abfss:// paths
    spark = configure_spark_with_delta_pip(
        builder,
        extra_packages=["org.apache.hadoop:hadoop-azure:3.3.4"]
    ).getOrCreate()

    return spark


def read_delta(spark, path, name):
    # reads a Delta table from Azure and prints how many records it has
    df = spark.read.format("delta").load(path)
    print(name, "records:", df.count())
    return df


def save_delta(df, path, partition_column=None):
    # saves a dataframe as a Delta table in Azure (replaces the old data)
    writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", True)

    if partition_column:
        writer = writer.partitionBy(partition_column)

    writer.save(path)
    print("Saved to Azure:", path)
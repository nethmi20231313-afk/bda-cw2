from pyspark.sql.functions import current_timestamp, lit

from spark_helper import create_spark_session, get_path, read_delta, save_delta

# Paths in ADLS Gen2
raw_file = get_path("bronze", "raw/consumer_electronics_sales_data.csv")
bronze_path = get_path("bronze", "bronze_delta")

spark = create_spark_session("Globalmart Bronze")

# Read the original Kaggle file from the bronze container
# All columns are read as text so the data stays exactly the same as the file.
# The data types are changed later in the Silver step.
dataset = spark.read.option("header", True).csv(raw_file)

print("Original records:", dataset.count())
print("Columns:", dataset.columns)

# Add ingestion and source details
bronze_dataset = (
    dataset
    .withColumn("ingest_timestamp", current_timestamp())
    .withColumn("source_file", lit("consumer_electronics_sales_data.csv"))
    .withColumn("source_platform", lit("Kaggle"))
    .withColumn("source_publisher", lit("rabieelkharoua"))
    .withColumn("source_dataset_url", lit("https://www.kaggle.com/datasets/rabieelkharoua/consumer-electronics-sales-dataset"))
    .withColumn("source_licence", lit("CC BY 4.0"))
)

# Save as a Delta table straight into ADLS
save_delta(bronze_dataset, bronze_path)

# Read it back from Azure to check it saved correctly
check = read_delta(spark, bronze_path, "Bronze (in Azure)")
check.show(5, truncate=False)

spark.stop()
from pyspark.sql.functions import (
    col, lit, concat, trim, when, coalesce, round,
    row_number, unix_timestamp, from_unixtime
)
from pyspark.sql.window import Window

from spark_helper import create_spark_session, get_path, read_delta, save_delta

bronze_path = get_path("bronze", "bronze_delta")
silver_path = get_path("silver", "silver_delta")
rejected_path = get_path("silver", "silver_rejected")


def not_empty(column_name):
    # true when the column has a value and is not just blank text
    return col(column_name).isNotNull() & (col(column_name) != "")


spark = create_spark_session("Globalmart Silver")

# Read Bronze data from Azure
dataset = read_delta(spark, bronze_path, "Bronze")

# Change the text columns from Bronze into the correct data types
# (the original columns are kept as well)
dataset = (
    dataset
    .withColumn("product_id", trim(col("ProductID")))
    .withColumn("category", trim(col("ProductCategory")))
    .withColumn("price", col("ProductPrice").cast("double"))
    .withColumn("satisfaction", col("CustomerSatisfaction").cast("integer"))
    .withColumn("intent", col("PurchaseIntent").cast("integer"))
)

# Check each record is valid
valid_rule = (
    not_empty("product_id") &
    not_empty("category") &
    (col("price") > 0) &
    col("satisfaction").between(1, 5) &
    col("intent").isin(0, 1)
)
dataset = dataset.withColumn("is_valid", when(valid_rule, True).otherwise(False))

valid_records = dataset.filter(col("is_valid") == True)
rejected_records = dataset.filter(col("is_valid") == False)

print("Valid records:", valid_records.count())
print("Rejected records:", rejected_records.count())

# record_id = file name + ProductID
# ProductID is already unique in this dataset so it works as the key
valid_records = valid_records.withColumn(
    "record_id", concat(lit("consumer_electronics_sales_data-"), col("product_id"))
)

# Check the record_id values are unique
total_ids = valid_records.count()
unique_ids = valid_records.select("record_id").distinct().count()
print("Unique record_id values:", unique_ids, "out of", total_ids)

if total_ids != unique_ids:
    raise Exception("There are duplicate record_id values")

# The dataset has no date/time column, so an event time is generated.
# Records are sorted by ProductID and each one is 1 minute after the one before,
# starting from 2025-01-01 00:00:00. This is generated data, not from Kaggle.
window = Window.orderBy(col("product_id").cast("integer"))
valid_records = valid_records.withColumn("row_number", row_number().over(window))

start_time = unix_timestamp(lit("2025-01-01 00:00:00"))

# Create the standardised Silver fields
silver_dataset = (
    valid_records
    .withColumn("primary_metric", col("price"))
    .withColumn("secondary_metric", col("satisfaction").cast("double"))
    .withColumn("target_label", col("intent"))
    .withColumn("event_timestamp", from_unixtime(start_time + (col("row_number") - 1) * 60).cast("timestamp"))
    .withColumn(
        "summary_context",
        concat(
            coalesce(col("ProductBrand"), lit("Unknown brand")), lit(" "), col("category"),
            lit(" priced at "), round(col("price"), 2).cast("string"),
            lit(" with a customer satisfaction score of "), col("satisfaction").cast("string"),
            lit(" out of 5.")
        )
    )
    .withColumn("scd_value", col("price"))
    # shows which columns were created by us and are not in the Kaggle data
    .withColumn("generated_columns", lit("record_id, event_timestamp, summary_context"))
    .drop("price", "satisfaction", "intent", "is_valid", "row_number")
)

print("Silver records:", silver_dataset.count())

# Save the Silver table partitioned by category, and the rejected records separately
save_delta(silver_dataset, silver_path, "category")
save_delta(rejected_records, rejected_path)

silver_columns = [
    "record_id", "product_id", "category", "primary_metric", "secondary_metric",
    "target_label", "event_timestamp", "summary_context", "scd_value"
]
silver_dataset.select(silver_columns).show(5, truncate=False)

spark.stop()
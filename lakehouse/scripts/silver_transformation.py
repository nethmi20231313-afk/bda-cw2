from pyspark.sql.functions import count, avg, round

from spark_helper import create_spark_session, get_path, read_delta, save_delta

silver_path = get_path("silver", "silver_delta")
gold_path = get_path("gold", "gold_delta")
category_path = get_path("gold", "gold_category_summary")


def summarise(df, group_columns):
    # primary_metric   = ProductPrice (price as published in the dataset)
    # secondary_metric = CustomerSatisfaction (score from 1 to 5)
    # positive_target_rate = share of customers with PurchaseIntent = 1 (0 to 1)
    return df.groupBy(group_columns).agg(
        count("*").alias("record_count"),
        round(avg("primary_metric"), 2).alias("avg_primary_metric"),
        round(avg("secondary_metric"), 2).alias("avg_secondary_metric"),
        round(avg("target_label"), 4).alias("positive_target_rate")
    )


spark = create_spark_session("GlobalMart Gold Aggregation")

# Read Silver Delta table from Azure
silver_dataset = read_delta(spark, silver_path, "Silver")

# Aggregate records by category and product
gold_dataset = summarise(silver_dataset, ["category", "product_id"])

# Each ProductID only appears once in this dataset, so the table above
# has one record per product. This second table summarises each category.
category_summary = summarise(silver_dataset, ["category"]).orderBy("category")

# Save Gold Delta tables in Azure
save_delta(gold_dataset, gold_path)
save_delta(category_summary, category_path)

print("Gold records:", gold_dataset.count())

gold_dataset.show(10, truncate=False)
category_summary.show(truncate=False)

spark.stop()
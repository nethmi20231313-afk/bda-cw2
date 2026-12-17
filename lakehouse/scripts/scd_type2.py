import sys
import time

from pyspark.sql.functions import col

from spark_helper import create_spark_session, get_path, read_delta

silver_path = get_path("silver", "silver_delta")

spark = create_spark_session("GlobalMart Execution Plan")

silver_dataset = read_delta(spark, silver_path, "Silver")

# cache the data so the timings are not affected by reading from Azure
silver_dataset.cache()
silver_dataset.count()

# low outcome = CustomerSatisfaction 2 or less (secondary_metric in Silver)


# RDD version with map and reduceByKey
def rdd_version():
    rdd = silver_dataset.rdd
    low = rdd.filter(lambda row: row["secondary_metric"] <= 2)
    pairs = low.map(lambda row: ((row["category"], row["ProductBrand"]), 1))
    counts = pairs.reduceByKey(lambda a, b: a + b)
    return counts


# DataFrame version (uses the Catalyst optimiser)
def dataframe_version():
    low = silver_dataset.filter(col("secondary_metric") <= 2)
    counts = low.groupBy("category", "ProductBrand").count()
    return counts


rdd_counts = rdd_version()
df_counts = dataframe_version()

print("RDD lineage:")
print(rdd_counts.toDebugString().decode("utf-8"))

# need to run it once before explain so it shows the final plan
# (before running it says isFinalPlan=false)
df_counts.collect()

print("DataFrame plan:")
df_counts.explain(extended=True)

# time both versions, 5 runs each
runs = 5
rdd_times = []
df_times = []

for i in range(runs):
    start = time.time()
    rdd_result = rdd_version().collect()
    rdd_times.append(round(time.time() - start, 3))

for i in range(runs):
    start = time.time()
    df_result = dataframe_version().collect()
    df_times.append(round(time.time() - start, 3))

print("RDD times:", rdd_times)
print("DataFrame times:", df_times)
print("RDD average:", round(sum(rdd_times) / runs, 3))
print("DataFrame average:", round(sum(df_times) / runs, 3))

# check the RDD and DataFrame results are the same
rdd_answer = {}
for key, value in rdd_result:
    rdd_answer[key] = value

df_answer = {}
for row in df_result:
    df_answer[(row["category"], row["ProductBrand"])] = row["count"]

print("Low satisfaction records:", sum(df_answer.values()))
print("Number of groups:", len(df_answer))
print("Same results:", rdd_answer == df_answer)

df_counts.orderBy("category", "ProductBrand").show(30, truncate=False)

# to look at the Spark UI run: python execution_plan.py ui
if "ui" in sys.argv:
    input("Spark UI: http://localhost:4040  (press Enter to close)")

spark.stop()
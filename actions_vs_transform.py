from pyspark.sql import SparkSession, functions as F

# Spark setup
spark = (
    SparkSession.builder
    .appName("ActionsVsTransformations")
    .getOrCreate()
)

# Demo dataset
df = spark.range(0, 10_000_0).toDF("id")

print("\n--- Step 1: Apply transformations (lazy) ---")
transformed_df = (
    df.withColumn("double_id", F.col("id") * 2)
      .filter(F.col("double_id") % 3 == 0)
      .withColumn("bucket", (F.col("double_id") / 1000).cast("int"))
)

print("Transformations applied, but nothing has executed yet.")
print("You can verify this — no new jobs appear in Spark UI until an action runs.")

# Explain shows plan, but still no execution
transformed_df.explain("formatted")

print("\n--- Step 2: Trigger actions (eager) ---")
print("Count:", transformed_df.count())      # Action → executes job
transformed_df.show(5)                       # Action → executes job

# Demonstrate cache (lazy) vs materialization (eager)
print("\n--- Step 3: cache() demo ---")
cached = transformed_df.cache()              # Lazy — not executed yet
print("First count (computes & caches):", cached.count())  # Action triggers computation
print("Second count (reads from cache):", cached.count())  # Action uses cache, faster

spark.stop()

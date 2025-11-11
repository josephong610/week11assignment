from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()

df_open = spark.read.parquet("chess_out_parquet/agg_opening")
df_open.show(10, truncate=False)

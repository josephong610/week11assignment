from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.utils import AnalysisException

# Spark session / configs
spark = (
    SparkSession.builder
    .appName("ChessGamesPipeline")
    # sensible defaults; tune to your cluster
    .config("spark.sql.shuffle.partitions", "400")
    .config("spark.sql.autoBroadcastJoinThreshold", 50 * 1024 * 1024)  # 50MB
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


CSV_PATH   = "chess_games.csv"
PARQUET_OUT = "chess_out_parquet"

# Explicit schema
schema = T.StructType([
    T.StructField("Event",             T.StringType(), True),
    T.StructField("White",             T.StringType(), True),
    T.StructField("Black",             T.StringType(), True),
    T.StructField("Result",            T.StringType(), True),   # "1-0","0-1","1/2-1/2"
    T.StructField("UTCDate",           T.StringType(), True),   # e.g. "2024.07.12"
    T.StructField("UTCTime",           T.StringType(), True),   # e.g. "13:45:02"
    T.StructField("WhiteElo",          T.IntegerType(), True),
    T.StructField("BlackElo",          T.IntegerType(), True),
    T.StructField("WhiteRatingDiff",   T.IntegerType(), True),
    T.StructField("BlackRatingDiff",   T.IntegerType(), True),
    T.StructField("ECO",               T.StringType(), True),   # e.g. "C45"
    T.StructField("Opening",           T.StringType(), True),
    T.StructField("TimeControl",       T.StringType(), True),   # e.g. "300+5"
    T.StructField("Termination",       T.StringType(), True),   # e.g. "Time forfeit", "Normal"
    T.StructField("AN",                T.StringType(), True),   # moves (long string)
])

# Load (filters early))
df = (
    spark.read
    .option("header", True)
    .schema(schema)
    .csv(CSV_PATH)
    .select(  # column pruning
        "Event","White","Black","Result","UTCDate","UTCTime",
        "WhiteElo","BlackElo","WhiteRatingDiff","BlackRatingDiff",
        "ECO","Opening","TimeControl","Termination","AN"
    )
)

# Transformations (withColumn)
# Parse date, derive year/month
df = df.withColumn(
    "Date",
    F.to_date(F.regexp_replace(F.col("UTCDate"), r"\.", "-"), "yyyy-MM-dd")
).withColumn("Year", F.year("Date")).withColumn("Month", F.month("Date"))

# Parse time control "base+inc" (seconds), bucket into format speeds
def speed_from_tc(tc):
    # tc like "300+5", "180+0", sometimes "600" (no increment)
    if tc is None:
        return None
    parts = str(tc).split("+")
    try:
        base = int(parts[0])  # seconds
        inc = int(parts[1]) if len(parts) > 1 else 0
    except Exception:
        return None
    # common chess speed buckets
    if base <= 180:              # <=3m
        return "bullet"
    elif base <= 600:            # >3m–10m
        return "blitz"
    elif base <= 1800:           # >10m–30m
        return "rapid"
    else:
        return "classical"

speed_udf = F.udf(speed_from_tc, T.StringType())
df = df.withColumn("Speed", speed_udf(F.col("TimeControl")))

# Standardize result → outcome for White (+1 win, 0 draw, -1 loss)
df = df.withColumn(
    "WhiteOutcome",
    F.when(F.col("Result") == "1-0", F.lit(1.0))
     .when(F.col("Result") == "0-1", F.lit(-1.0))
     .when((F.col("Result") == "1/2-1/2") | (F.col("Result") == "1/2-1/2 "), F.lit(0.0))
     .otherwise(F.lit(None).cast("double"))
)

# Rating features
df = df.withColumn("EloDiff", F.col("WhiteElo") - F.col("BlackElo"))

# 2+ filters (early)
df_filtered = (
    df
    .filter(F.col("WhiteElo").between(800, 3000))
    .filter(F.col("BlackElo").between(800, 3000))
    .filter(F.col("Speed").isNotNull())
    .filter(F.col("Date").isNotNull())
)

# small lookup (JOIN)
# Map ECO prefix → Opening family (broadcast-able)
eco_map = [
    ("A", "Flank/English/Irregular"),
    ("B", "Semi-Open/Modern/Scandinavian"),
    ("C", "Open Games (e4 e5)/French/Philidor"),
    ("D", "Closed Games/Queen's Gambit/Slav"),
    ("E", "Indian Defenses (King/Queen/Grünfeld/Nimzo)"),
]
eco_lookup = spark.createDataFrame(eco_map, ["ECO_Prefix","OpeningFamily"])

df_join = (
    df_filtered
    .withColumn("ECO_Prefix", F.substring(F.col("ECO"), 1, 1))
    .join(F.broadcast(eco_lookup), on="ECO_Prefix", how="left")
)

# groupBy with aggregations
# Examples:
#   - Opening performance by speed & year
#   - Rating-diff calibration
agg_opening = (
    df_join
    .groupBy("Year","Speed","ECO","Opening")
    .agg(
        F.count("*").alias("n_games"),
        F.avg("WhiteOutcome").alias("avg_white_outcome"),
        F.avg(F.when(F.col("Result")=="1-0",1).otherwise(0)).alias("white_win_rate"),
        F.avg(F.when(F.col("Result")=="0-1",1).otherwise(0)).alias("black_win_rate"),
        F.avg(F.when(F.col("Result")=="1/2-1/2",1).otherwise(0)).alias("draw_rate"),
        F.avg("EloDiff").alias("avg_elo_diff")
    )
)

# A complex aggregation: win rate as a function of rating advantage buckets
df_rating_bucketed = (
    df_join
    .withColumn("elo_bucket", F.floor(F.col("EloDiff")/100)*100)  # …,-200,-100,0,100,200,…
    .groupBy("Speed","elo_bucket")
    .agg(
        F.count("*").alias("n_games"),
        F.avg(F.when(F.col("Result")=="1-0",1).otherwise(0)).alias("white_win_rate")
    )
    .filter(F.col("n_games") >= 100)  # reliability filter
)

# Temp views for SQL
agg_opening.createOrReplaceTempView("agg_opening")
df_join.createOrReplaceTempView("games")
df_rating_bucketed.createOrReplaceTempView("elo_buckets")

# SQL queries

# Q1: Show average ELO difference and draw rates by speed
sql_q1 = spark.sql("""
SELECT
  Speed,
  ROUND(AVG(WhiteElo), 1)  AS avg_white_elo,
  ROUND(AVG(BlackElo), 1)  AS avg_black_elo,
  ROUND(AVG(ABS(WhiteElo - BlackElo)), 1) AS avg_elo_gap,
  ROUND(AVG(CASE WHEN Result = '1/2-1/2' THEN 1 ELSE 0 END)*100, 2) AS draw_pct
FROM games
GROUP BY Speed
ORDER BY avg_white_elo DESC
""")


# Q2: Termination patterns by speed (per-1000 frequency)
sql_q2 = spark.sql("""
SELECT
  Speed,
  Termination,
  COUNT(*) AS n,
  ROUND(1000.0 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY Speed), 2) AS per_1000
FROM games
GROUP BY Speed, Termination
ORDER BY Speed, per_1000 DESC
""")

# Q3: Rating advantage curve per speed
sql_q3 = spark.sql("""
SELECT Speed, elo_bucket, n_games, white_win_rate
FROM elo_buckets
ORDER BY Speed,
         CASE WHEN elo_bucket IS NULL THEN 0 ELSE elo_bucket END
""")

# Optimize & Write results
# - Partition by Year and Speed for pruning
# - Use snappy parquet (default)
# - Repartition by range to reduce small files

(
    agg_opening
    .repartitionByRange(200, "Year", "Speed")
    .write
    .mode("overwrite")
    .partitionBy("Year","Speed")
    .parquet(f"{PARQUET_OUT}/agg_opening")
)

(
    sql_q1
    .coalesce(16)  # smaller result; avoid too many tiny files
    .write.mode("overwrite")
    .parquet(f"{PARQUET_OUT}/top_openings_winrate")
)

(
    sql_q2
    .coalesce(16)
    .write.mode("overwrite")
    .parquet(f"{PARQUET_OUT}/termination_by_speed")
)

(
    sql_q3
    .coalesce(16)
    .write.mode("overwrite")
    .parquet(f"{PARQUET_OUT}/rating_advantage_curves")
)
sql_q1.limit(20).toPandas().to_csv("q1_results.csv", index=False)
sql_q2.limit(20).toPandas().to_csv("q2_results.csv", index=False)
sql_q3.limit(20).toPandas().to_csv("q3_results.csv", index=False)
print("Done.")

print("\n=== PLAN: agg_opening (physical) ===")
agg_opening.explain()   # or "formatted" on Spark 3.5+

print("\n=== PLAN: rating_advantage_curves (physical) ===")
df_rating_bucketed.explain()

print("\n=== PLAN: SQL Q1 (physical) ===")
sql_q1.explain()

print("\n=== PLAN: SQL Q2 (physical) ===")
sql_q2.explain()

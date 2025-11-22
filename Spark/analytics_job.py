from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window

MONGO_URI = "mongodb://127.0.0.1:27017"

spark = (
    SparkSession.builder
        .appName("TourismAnalyticsRealtime")
        .config("spark.mongodb.write.connection.uri", MONGO_URI)
        .getOrCreate()
)

# ==========================================================
# DEFINE FUNCTION BEFORE USE
# ==========================================================

def process_trending(df, epochId):
    window_spec = Window.partitionBy("location").orderBy("published_date")

    trend = (
        df.withColumn("prev_articles", lag("articles").over(window_spec))
          .withColumn("growth", col("articles") - col("prev_articles"))
          .withColumn(
             "growth_percent",
             when(col("prev_articles") > 0,
                  (col("articles") - col("prev_articles")) * 100 / col("prev_articles"))
             .otherwise(100.0)
          )
          .withColumn("score", coalesce(col("growth_percent"), lit(0)))
          .filter(col("growth") > 0)
    )

    trend.write.format("mongodb") \
        .option("database", "tourism_streaming") \
        .option("collection", "trending_locations") \
        .mode("overwrite") \
        .save()

# ==========================================================
# 1) READ STREAM FROM KAFKA
# ==========================================================
kafka_df = (
    spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("subscribe", "tourism_stream")
        .load()
)

json_df = kafka_df.selectExpr("CAST(value AS STRING) as json")

schema = """
    title STRING,
    content STRING,
    published_at TIMESTAMP,
    location STRING,
    keywords ARRAY<STRING>,
    source STRING,
    url STRING,
    url_hash STRING
"""

raw = (
    json_df.select(from_json(col("json"), schema).alias("data"))
           .select("data.*")
)

raw = raw.withColumn(
    "published_hour", date_format("published_at", "yyyy-MM-dd HH:00")
).withColumn(
    "published_date", to_date("published_at")
)

# ==========================================================
# 2) HOURLY STATS — STREAM
# ==========================================================

hourly_stats = raw.groupBy("published_hour").agg(count("*").alias("articles"))
hourly_stats.writeStream \
    .format("mongodb") \
    .outputMode("complete") \
    .option("spark.mongodb.write.database", "tourism_streaming") \
    .option("spark.mongodb.write.collection", "hourly_stats") \
    .option("checkpointLocation", "/tmp/ck_hourly_stats") \
    .start()

# ==========================================================
# 3) DAILY LOCATION — STREAM
# ==========================================================

daily_loc = raw.groupBy("published_date", "location").agg(count("*").alias("articles"))

daily_loc.writeStream \
    .format("mongodb") \
    .outputMode("complete") \
    .option("spark.mongodb.write.database", "tourism_streaming") \
    .option("spark.mongodb.write.collection", "daily_location_stats") \
    .option("checkpointLocation", "/tmp/ck_daily_location") \
    .start()

# ==========================================================
# 4) KEYWORD — STREAM
# ==========================================================

keywords = raw.withColumn("kw", explode("keywords")) \
              .groupBy("published_date", "kw") \
              .agg(count("*").alias("articles"))

keywords.writeStream \
    .format("mongodb") \
    .outputMode("complete") \
    .option("spark.mongodb.write.database", "tourism_streaming") \
    .option("spark.mongodb.write.collection", "keyword_stats") \
    .option("checkpointLocation", "/tmp/ck_keyword_stats") \
    .start()
# ==========================================================
# 5) GEO — STREAM
# ==========================================================

geo = raw.groupBy("published_date", "location").agg(count("*").alias("density"))

geo.writeStream \
    .format("mongodb") \
    .outputMode("complete") \
    .option("spark.mongodb.write.database", "tourism_streaming") \
    .option("spark.mongodb.write.collection", "location_geo_stats") \
    .option("checkpointLocation", "/tmp/ck_geo_stats") \
    .start()

# ==========================================================
# 6) TRENDING — STREAM + FOREACHBATCH
# ==========================================================

daily_loc_batch = (
    daily_loc.writeStream
        .outputMode("complete")
        .foreachBatch(process_trending)
        .option("checkpointLocation", "/tmp/ck_trending")
        .start()
)

# ==========================================================
# WAIT
# ==========================================================

spark.streams.awaitAnyTermination()

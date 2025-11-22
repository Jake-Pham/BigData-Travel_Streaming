from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StringType
from pyspark.sql.types import (
    StructType, StructField, StringType, ArrayType, TimestampType
)

spark = (
    SparkSession.builder
    .appName("KafkaToMongo")
    .config("spark.mongodb.write.connection.uri", "mongodb://127.0.0.1:27017")
    .getOrCreate()
)

schema = StructType([
    StructField("source", StringType()),
    StructField("title", StringType()),
    StructField("content", StringType()),
    StructField("url", StringType()),
    StructField("url_hash", StringType()),
    StructField("published_at", TimestampType()),
    StructField("location", StringType()),
    StructField("keywords", ArrayType(StringType())),
])
# Read from Kafka
df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "tourism_stream")
    .load()
)

# Parse JSON in Kafka message
json_df = (
    df.selectExpr("CAST(value AS STRING) as json")
      .select(from_json(col("json"), schema).alias("data"))
      .select("data.*")
)
# Write to MongoDB
query = (
    json_df.writeStream
    .format("mongodb")
    .option("spark.mongodb.write.connection.uri", "mongodb://localhost:27017")
    .option("spark.mongodb.write.database", "tourism_streaming")
    .option("spark.mongodb.write.collection", "raw_news")
    .option("checkpointLocation", "/tmp/spark_checkpoints/raw_news")
    .outputMode("append")
    .start()
)

query.awaitTermination()

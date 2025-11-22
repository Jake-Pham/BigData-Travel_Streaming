from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StringType

spark = SparkSession.builder \
    .appName("TourismKafkaStream") \
    .getOrCreate()

# Schema tin tức
schema = StructType() \
    .add("url", StringType()) \
    .add("title", StringType()) \
    .add("content", StringType()) \
    .add("source_domain", StringType()) \
    .add("crawled_at", StringType())

# Đọc realtime từ Kafka topic
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "tourism_stream") \
    .load()

# Parse JSON trong value
parsed = df.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

# In ra màn hình realtime
query = parsed.writeStream \
    .format("console") \
    .outputMode("append") \
    .start()

query.awaitTermination()


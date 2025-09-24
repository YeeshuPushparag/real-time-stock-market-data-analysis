from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, avg, min, max, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

# === Spark Session with Hive support ===
spark = SparkSession.builder \
    .appName("StockKafkaProcessing") \
    .enableHiveSupport() \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# === Create Hive database if not exists ===
spark.sql("CREATE DATABASE IF NOT EXISTS stock_db")

# === Kafka Config ===
KAFKA_BOOTSTRAP = "<your-ip>:9092"
TOPIC_NAME = "stock_ticks"

# === Define schema for incoming Kafka messages ===
schema = StructType([
    StructField("symbol", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("open", DoubleType(), True),
    StructField("high", DoubleType(), True),
    StructField("low", DoubleType(), True),
    StructField("close", DoubleType(), True),
    StructField("volume", IntegerType(), True)
])

# === Read from Kafka as streaming DataFrame ===
df_raw = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
    .option("subscribe", TOPIC_NAME) \
    .option("startingOffsets", "earliest") \
    .load()

# === Convert Kafka value from bytes to JSON ===
df_parsed = df_raw.selectExpr("CAST(value AS STRING) as json_str") \
    .select(from_json(col("json_str"), schema).alias("data")) \
    .select("data.*")

# === Convert timestamp to proper TimestampType ===
df_parsed = df_parsed.withColumn("timestamp", to_timestamp("timestamp"))

# === Compute rolling metrics: avg/min/max close price per symbol over 5-minute windows ===
df_metrics = df_parsed.groupBy(
    window(col("timestamp"), "5 minutes"),
    col("symbol")
).agg(
    avg("close").alias("avg_close"),
    min("low").alias("min_low"),
    max("high").alias("max_high"),
    avg("volume").alias("avg_volume")
)

# === Write streaming output to Hive table (stored on HDFS) ===
query = df_metrics.writeStream \
    .outputMode("update") \
    .format("hive") \
    .option("checkpointLocation", "hdfs://localhost:9000/user/hive/warehouse/stock_metrics_checkpoint") \
    .option("path", "hdfs://localhost:9000/user/hive/warehouse/stock_metrics") \
    .table("stock_db.stock_metrics") \
    .start()

query.awaitTermination()

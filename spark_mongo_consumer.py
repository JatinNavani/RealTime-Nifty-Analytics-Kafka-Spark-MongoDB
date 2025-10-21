from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from pyspark.sql.functions import from_json, col, avg, window, current_timestamp
import os

# Set environment variables
os.environ['HADOOP_HOME'] = 'C:/hadoop'

# Create Spark session with ALL required JARs
spark = SparkSession.builder \
    .appName("KafkaToMongo") \
    .master("local[*]") \
    .config("spark.jars",
        "file:///C:/spark/jars/spark-sql-kafka-0-10_2.12-3.5.7.jar,"
        "file:///C:/spark/jars/kafka-clients-3.5.1.jar,"
        "file:///C:/spark/jars/spark-token-provider-kafka-0-10_2.12-3.5.7.jar,"
        "file:///C:/spark/jars/commons-pool2-2.11.1.jar,"
        "file:///C:/spark/jars/mongo-spark-connector_2.12-10.3.0.jar,"
        "file:///C:/spark/jars/mongodb-driver-sync-4.11.1.jar,"
        "file:///C:/spark/jars/mongodb-driver-core-4.11.1.jar,"
        "file:///C:/spark/jars/bson-4.11.1.jar") \
    .config("spark.mongodb.write.connection.uri", "mongodb://localhost:27017/market.nifty_stream") \
    .config("spark.driver.extraJavaOptions", "-Djava.security.manager=allow") \
    .config("spark.executor.extraJavaOptions", "-Djava.security.manager=allow") \
    .config("spark.sql.warehouse.dir", "file:///C:/tmp/spark-warehouse") \
    .config("spark.driver.host", "localhost") \
    .getOrCreate()

# Set Hadoop configuration to skip permissions
spark.sparkContext._jsc.hadoopConfiguration().set("dfs.permissions.enabled", "false")
spark.sparkContext._jsc.hadoopConfiguration().set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem")

spark.sparkContext.setLogLevel("WARN")

# Define schema for NIFTY messages
schema = StructType([
    StructField("symbol", StringType()),
    StructField("price", DoubleType()),
    StructField("change_percent", DoubleType()),
    StructField("timestamp", StringType())
])

# Read from Kafka
df_raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "nifty_stream") \
    .option("startingOffsets", "latest") \
    .load()

# Parse JSON and add event timestamp
df_parsed = df_raw.selectExpr("CAST(value AS STRING)", "timestamp as kafka_timestamp") \
    .select(
        from_json(col("value"), schema).alias("data"),
        col("kafka_timestamp")
    ) \
    .select("data.*", "kafka_timestamp")

# Calculate moving averages using window functions
# 5-second window, 10-second window, and 30-second window
df_with_ma = df_parsed \
    .withWatermark("kafka_timestamp", "10 seconds") \
    .groupBy(
        col("symbol"),
        window(col("kafka_timestamp"), "5 seconds")
    ) \
    .agg(
        avg("price").alias("ma_5sec")
    ) \
    .select(
        col("symbol"),
        col("window.end").alias("window_end"),
        col("ma_5sec")
    )

# For immediate price updates with moving averages, we'll use two separate streams:

# Stream 1: Raw prices (for real-time display)
checkpoint_dir_raw = "C:/tmp/spark_checkpoints/nifty_raw"
os.makedirs(checkpoint_dir_raw, exist_ok=True)

query_raw = df_parsed.writeStream \
    .format("mongodb") \
    .option("checkpointLocation", checkpoint_dir_raw) \
    .option("forceDeleteTempCheckpointLocation", "true") \
    .option("spark.mongodb.write.database", "market") \
    .option("spark.mongodb.write.collection", "nifty_prices") \
    .outputMode("append") \
    .start()

# Stream 2: Moving averages (updated every 5 seconds)
checkpoint_dir_ma = "C:/tmp/spark_checkpoints/nifty_ma"
os.makedirs(checkpoint_dir_ma, exist_ok=True)

query_ma = df_with_ma.writeStream \
    .format("mongodb") \
    .option("checkpointLocation", checkpoint_dir_ma) \
    .option("forceDeleteTempCheckpointLocation", "true") \
    .option("spark.mongodb.write.database", "market") \
    .option("spark.mongodb.write.collection", "nifty_moving_averages") \
    .outputMode("append") \
    .start()

print("Streaming started successfully!")
print(f"Raw prices -> market.nifty_prices")
print(f"Moving averages (5sec) -> market.nifty_moving_averages")

# Wait for both queries to terminate
query_raw.awaitTermination()
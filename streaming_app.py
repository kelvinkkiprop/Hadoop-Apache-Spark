# import 
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Create_spark_session
spark = SparkSession.builder.appName("NairobiTrafficStreamingApp").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Define_Schema_for_Incoming_JSON
schema = StructType() \
    .add("junction", StringType()).add("timestamp", StringType()) \
    .add("vehicle_count", IntegerType()).add("avg_speed", DoubleType())

# Read_realtime_stream_from_socket
raw = spark.readStream.format("socket") \
    .option("host", "127.0.0.1") \
    .option("port", 9988).load()

df = raw.select(from_json(col("value"), schema).alias("data")).select("data.*") \
        .withColumn("event_time", to_timestamp("timestamp"))

# Real_time_congestion_alerts
alerts = df.filter(
    (col("avg_speed") < 15) |
    (col("vehicle_count") > 500)
)
alert_query = alerts.writeStream \
    .outputMode("append").format("console") \
    .option("truncate", False).start()

# Busiest_time_summary_every_15minutes
windowed = df.withWatermark("event_time", "5 minutes") \
    .groupBy(
        window(col("event_time"), "15 minutes"), # 15-min window
        col("junction")
    ).agg(
        sum("vehicle_count").alias("total_vehicles"),
        avg("avg_speed").alias("avg_speed_kmph")
    )

window_query = windowed.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", False) \
    .start()

# For_termination
alert_query.awaitTermination()
window_query.awaitTermination()
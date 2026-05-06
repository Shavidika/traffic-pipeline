"""
Smart City Traffic & Congestion Streaming Job
==============================================
Reads from Kafka topic 'traffic-data', applies 5-minute tumbling windows
to calculate the Congestion Index, detects critical speed alerts, and
writes results to PostgreSQL.

Congestion Index formula:
    CI = avg_vehicle_count / max(avg_speed, 1.0)
    Higher CI = more congested (many vehicles, low speed)

Critical alert trigger:
    avg_speed < 10 km/h  →  written to traffic_alerts table
                              and forwarded to Kafka 'critical-traffic' topic
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, window, avg, count,
    round as spark_round, greatest, lit, to_json, struct
)
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# ---------------------------------------------------------------------------
# Session
# ---------------------------------------------------------------------------
spark = SparkSession.builder \
    .appName("TrafficCongestionMonitor") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------
SCHEMA = StructType([
    StructField("sensor_id",     StringType(),  nullable=False),
    StructField("timestamp",     StringType(),  nullable=False),
    StructField("vehicle_count", IntegerType(), nullable=False),
    StructField("avg_speed",     IntegerType(), nullable=False),
])

KAFKA_SERVERS  = "kafka:9092"
KAFKA_TOPIC    = "traffic-data"
ALERT_TOPIC    = "critical-traffic"
POSTGRES_URL   = "jdbc:postgresql://postgres:5432/traffic"
POSTGRES_PROPS = {"user": "user", "password": "password", "driver": "org.postgresql.Driver"}

# ---------------------------------------------------------------------------
# Helper to build a Kafka readStream
# ---------------------------------------------------------------------------
def kafka_source():
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
        .select(from_json(col("value").cast("string"), SCHEMA).alias("d"))
        .select("d.*")
        .withColumn("event_time", to_timestamp(col("timestamp")))
    )

# ---------------------------------------------------------------------------
# Stream 1 — Raw writes + Critical-speed alerts
# ---------------------------------------------------------------------------
raw_stream = kafka_source()

def process_raw_batch(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return

    # Write every reading to traffic_raw
    batch_df.select("sensor_id", "event_time", "vehicle_count", "avg_speed") \
        .write.jdbc(POSTGRES_URL, "traffic_raw", mode="append", properties=POSTGRES_PROPS)

    # Detect critical speed (avg_speed < 10 km/h)
    alerts = batch_df.filter(col("avg_speed") < 10).select(
        col("sensor_id"),
        col("event_time"),
        col("vehicle_count"),
        col("avg_speed"),
        lit("CRITICAL_SPEED").alias("alert_type"),
    )

    if not alerts.rdd.isEmpty():
        alert_count = alerts.count()
        print(f"[ALERT] Batch {batch_id}: {alert_count} critical speed event(s) detected → writing to traffic_alerts")
        alerts.write.jdbc(POSTGRES_URL, "traffic_alerts", mode="append", properties=POSTGRES_PROPS)

raw_query = (
    raw_stream.writeStream
    .foreachBatch(process_raw_batch)
    .outputMode("append")
    .option("checkpointLocation", "/tmp/checkpoint/raw")
    .start()
)

# ---------------------------------------------------------------------------
# Stream 2 — 5-minute tumbling window → Congestion Index → traffic_aggregated
# ---------------------------------------------------------------------------
windowed_stream = (
    kafka_source()
    .withWatermark("event_time", "10 minutes")
    .groupBy(
        window(col("event_time"), "5 minutes"),
        col("sensor_id"),
    )
    .agg(
        avg("vehicle_count").alias("avg_vehicle_count"),
        avg("avg_speed").alias("avg_speed"),
        count("*").alias("reading_count"),
    )
    .withColumn(
        "congestion_index",
        spark_round(col("avg_vehicle_count") / greatest(col("avg_speed"), lit(1.0)), 2),
    )
    .withColumn("window_start", col("window.start"))
    .withColumn("window_end",   col("window.end"))
    .drop("window")
)

def write_aggregated(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return
    rows = batch_df.count()
    print(f"[WINDOW] Batch {batch_id}: writing {rows} aggregated window(s) to traffic_aggregated")
    batch_df.write.jdbc(POSTGRES_URL, "traffic_aggregated", mode="append", properties=POSTGRES_PROPS)

agg_query = (
    windowed_stream.writeStream
    .foreachBatch(write_aggregated)
    .outputMode("update")
    .option("checkpointLocation", "/tmp/checkpoint/aggregated")
    .start()
)

# ---------------------------------------------------------------------------
# Stream 3 — Forward critical alerts to Kafka 'critical-traffic' topic
# ---------------------------------------------------------------------------
alert_kafka_stream = (
    kafka_source()
    .filter(col("avg_speed") < 10)
    .select(
        to_json(struct(
            col("sensor_id"),
            col("event_time").cast("string").alias("timestamp"),
            col("vehicle_count"),
            col("avg_speed"),
            lit("CRITICAL_SPEED").alias("alert_type"),
        )).alias("value")
    )
)

alert_kafka_query = (
    alert_kafka_stream.writeStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVERS)
    .option("topic", ALERT_TOPIC)
    .option("checkpointLocation", "/tmp/checkpoint/kafka-alerts")
    .outputMode("append")
    .start()
)

print("[SPARK] All streaming queries started. Awaiting termination...")
spark.streams.awaitAnyTermination()

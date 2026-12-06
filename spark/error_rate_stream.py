"""Taux d'erreur glissant : Kafka (nasa-logs) -> Spark -> Kafka (error-rates)."""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# --- Paramètres (modifiables par variables d'environnement) ---
KAFKA_SERVERS = os.environ.get("KAFKA_SERVERS", "kafka:29092")
INPUT_TOPIC = os.environ.get("INPUT_TOPIC", "nasa-logs")
OUTPUT_TOPIC = os.environ.get("OUTPUT_TOPIC", "error-rates")
CHECKPOINT = "hdfs://namenode:8020/checkpoints/error_rate_kafka"

WINDOW = os.environ.get("WINDOW_DURATION", "5 minutes")
SLIDE = os.environ.get("SLIDE_DURATION", "1 minute")
WATERMARK = os.environ.get("WATERMARK", "10 minutes")
THRESHOLD = float(os.environ.get("ERROR_THRESHOLD", "0.01"))
MIN_REQUESTS = int(os.environ.get("MIN_REQUESTS", "30"))
STARTING = os.environ.get("STARTING_OFFSETS", "earliest")
MAX_OFFSETS = os.environ.get("MAX_OFFSETS_PER_TRIGGER", "100000")

spark = SparkSession.builder.appName("error-rate-stream").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# 1. Lecture du flux brut dans Kafka
raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVERS)
    .option("subscribe", INPUT_TOPIC)
    .option("startingOffsets", STARTING)
    .option("maxOffsetsPerTrigger", MAX_OFFSETS)
    .load()
    .select(F.col("value").cast("string").alias("line"))
)

# 2. Analyse (parsing) de chaque ligne : horodatage et code de statut
LOG_REGEX = r'^(\S+) \S+ \S+ \[([^\]]+)\] "(.*)" (\d{3}) (\S+)$'

parsed = (
    raw.select(
        F.regexp_extract("line", LOG_REGEX, 2).alias("ts_raw"),
        F.regexp_extract("line", LOG_REGEX, 4).alias("status_raw"),
    )
    .where(F.col("status_raw") != "")  # rejette les lignes mal formées
    .select(
        F.to_timestamp("ts_raw", "dd/MMM/yyyy:HH:mm:ss Z").alias("event_time"),
        F.col("status_raw").cast("int").alias("status"),
    )
    .where(F.col("event_time").isNotNull())
    .withColumn(
        "is_error",
        ((F.col("status") >= 500) & (F.col("status") < 600)).cast("int"),
    )
)

# 3. Fenêtres glissantes sur le temps d'événement
metrics = (
    parsed.withWatermark("event_time", WATERMARK)
    .groupBy(F.window("event_time", WINDOW, SLIDE))
    .agg(
        F.count(F.lit(1)).alias("total"),
        F.sum("is_error").alias("errors_5xx"),
    )
    .select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "total",
        "errors_5xx",
        (F.col("errors_5xx") / F.col("total")).alias("error_rate"),
    )
    .withColumn(
        "alert",
        (F.col("error_rate") >= THRESHOLD) & (F.col("total") >= MIN_REQUESTS),
    )
)

# 4a. Contrôle visuel dans la console
console_query = (
    metrics.writeStream.outputMode("append")
    .format("console")
    .option("numRows", 20)
    .option("truncate", "false")
    .trigger(processingTime="10 seconds")
    .start()
)

# 4b. Résultat vers Kafka : une ligne JSON par fenêtre finalisée
to_kafka = metrics.select(
    F.col("window_start").cast("string").alias("key"),
    F.to_json(
        F.struct(
            "window_start", "window_end", "total",
            "errors_5xx", "error_rate", "alert",
        )
    ).alias("value"),
)

kafka_query = (
    to_kafka.writeStream.outputMode("append")
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVERS)
    .option("topic", OUTPUT_TOPIC)
    .option("checkpointLocation", CHECKPOINT)
    .trigger(processingTime="10 seconds")
    .start()
)

spark.streams.awaitAnyTermination()

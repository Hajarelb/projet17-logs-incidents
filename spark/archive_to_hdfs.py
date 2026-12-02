"""Archivage brut Kafka -> HDFS, partitionné par date et heure de l'événement."""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

KAFKA_SERVERS = "kafka:29092"
TOPIC = "nasa-logs"
OUTPUT = "hdfs://namenode:8020/logs/nasa/raw"
CHECKPOINT = "hdfs://namenode:8020/checkpoints/archive_raw"

spark = SparkSession.builder.appName("archive-raw-logs").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# 1. Lecture du topic Kafka (en flux)
stream = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVERS)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 500000)
    .load()
)

# 2. La valeur du message est la ligne de log brute
lines = stream.select(F.col("value").cast("string").alias("raw"))

# 3. Date et heure extraites de l'horodatage présent dans la ligne
day = F.regexp_extract("raw", r"\[(\d{2}/\w{3}/\d{4}):", 1)
hour = F.regexp_extract("raw", r"\[\d{2}/\w{3}/\d{4}:(\d{2})", 1)

out = lines.select(
    "raw",
    F.coalesce(
        F.date_format(F.to_date(day, "dd/MMM/yyyy"), "yyyy-MM-dd"),
        F.lit("invalide"),
    ).alias("date"),
    F.when(hour == "", F.lit("invalide")).otherwise(hour).alias("hour"),
)

# 4. Écriture sur HDFS : texte brut, partitionné par date puis heure
query = (
    out.writeStream.format("text")
    .option("path", OUTPUT)
    .option("checkpointLocation", CHECKPOINT)
    .partitionBy("date", "hour")
    .outputMode("append")
    .trigger(availableNow=True)
    .start()
)
query.awaitTermination()

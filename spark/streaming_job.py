"""
Spark Structured Streaming isi.

traffic.raw topic'ini okur, her kavsak icin sabit uzunlukta (varsayilan 10 sn)
pencereler acar, ortalama gostergeleri ve LOW/MEDIUM/HIGH seviyesini hesaplar,
sonucu traffic.metrics topic'ine yazar.

Spark KARAR VERMEZ: plan secimi karar servisinin isidir. Burada yalnizca
gosterge ve seviye uretilir.

Tum ayarlar ortam degiskenlerinden (.env) okunur.
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType,
                               StructField, StructType)


def env(name, default):
    value = os.getenv(name)
    return value if value not in (None, "") else default


KAFKA_BOOTSTRAP = env("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC_RAW = env("TOPIC_RAW", "traffic.raw")
TOPIC_METRICS = env("TOPIC_METRICS", "traffic.metrics")
STARTING_OFFSETS = env("SPARK_STARTING_OFFSETS", "latest")
WINDOW_SECONDS = int(env("WINDOW_SECONDS", "10"))
WATERMARK_SECONDS = int(env("WATERMARK_SECONDS", "2"))
TRIGGER_SECONDS = int(env("TRIGGER_SECONDS", "1"))
CHECKPOINT_DIR = env("SPARK_CHECKPOINT_DIR", "/tmp/checkpoints/metrics")

# Seviye esikleri: bir pencerede ortalama kuyruk VEYA ortalama doluluk
# esigi gecerse o seviye atanir.
QUEUE_MEDIUM = float(env("LEVEL_QUEUE_MEDIUM", "4"))
QUEUE_HIGH = float(env("LEVEL_QUEUE_HIGH", "8"))
OCC_MEDIUM = float(env("LEVEL_OCC_MEDIUM", "0.3"))
OCC_HIGH = float(env("LEVEL_OCC_HIGH", "0.6"))

RAW_SCHEMA = StructType([
    StructField("run_id", StringType()),
    StructField("junction_id", StringType()),
    StructField("sim_time", DoubleType()),
    StructField("produced_at", LongType()),
    StructField("queue_length", IntegerType()),
    StructField("waiting_time", DoubleType()),
    StructField("mean_speed", DoubleType()),
    StructField("occupancy", DoubleType()),
    StructField("vehicle_count", IntegerType()),
    StructField("current_plan", StringType()),
    StructField("main_queue", IntegerType()),
    StructField("side_queue", IntegerType()),
])


def main():
    spark = (SparkSession.builder
             .appName("traffic-metrics")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    print(f"[spark] {TOPIC_RAW} -> {TOPIC_METRICS}, pencere={WINDOW_SECONDS}s, "
          f"watermark={WATERMARK_SECONDS}s, kuyruk esikleri={QUEUE_MEDIUM}/{QUEUE_HIGH}, "
          f"doluluk esikleri={OCC_MEDIUM}/{OCC_HIGH}", flush=True)

    raw = (spark.readStream
           .format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
           .option("subscribe", TOPIC_RAW)
           .option("startingOffsets", STARTING_OFFSETS)
           .option("failOnDataLoss", "false")
           .load())

    parsed = (raw
              .select(F.from_json(F.col("value").cast("string"), RAW_SCHEMA).alias("m"))
              .select("m.*")
              .where(F.col("run_id").isNotNull()
                     & F.col("junction_id").isNotNull()
                     & F.col("produced_at").isNotNull())
              # Olay zamani: verinin uretildigi gercek saat (epoch ms -> timestamp).
              # Gercek saat her kosuda ileri gittigi icin yeni bir run_id
              # basladiginda veriler "gec" sayilip atilmaz.
              .withColumn("event_time", F.timestamp_seconds(F.col("produced_at") / 1000.0)))

    windowed = (parsed
                .withWatermark("event_time", f"{WATERMARK_SECONDS} seconds")
                .groupBy(F.window("event_time", f"{WINDOW_SECONDS} seconds"),
                         F.col("run_id"), F.col("junction_id"))
                .agg(F.min("sim_time").alias("window_start"),
                     F.max("sim_time").alias("window_end"),
                     F.avg("queue_length").alias("avg_queue"),
                     F.avg("waiting_time").alias("avg_waiting"),
                     F.avg("mean_speed").alias("avg_speed"),
                     F.avg("occupancy").alias("avg_occupancy"),
                     F.avg("main_queue").alias("avg_main_queue"),
                     F.avg("side_queue").alias("avg_side_queue"),
                     F.max("produced_at").alias("last_produced_at")))

    level = (F.when((F.col("avg_queue") >= QUEUE_HIGH) | (F.col("avg_occupancy") >= OCC_HIGH), "HIGH")
              .when((F.col("avg_queue") >= QUEUE_MEDIUM) | (F.col("avg_occupancy") >= OCC_MEDIUM), "MEDIUM")
              .otherwise("LOW"))

    metrics = (windowed
               .withColumn("level", level)
               .select(
                   F.col("junction_id").alias("key"),
                   F.to_json(F.struct(
                       "run_id",
                       "junction_id",
                       F.round("window_start", 1).alias("window_start"),
                       F.round("window_end", 1).alias("window_end"),
                       F.round("avg_queue", 2).alias("avg_queue"),
                       F.round("avg_waiting", 2).alias("avg_waiting"),
                       F.round("avg_speed", 2).alias("avg_speed"),
                       F.round("avg_occupancy", 3).alias("avg_occupancy"),
                       F.round("avg_main_queue", 2).alias("avg_main_queue"),
                       F.round("avg_side_queue", 2).alias("avg_side_queue"),
                       "level",
                       "last_produced_at",
                   )).alias("value")))

    query = (metrics.writeStream
             .format("kafka")
             .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
             .option("topic", TOPIC_METRICS)
             .option("checkpointLocation", CHECKPOINT_DIR)
             .outputMode("append")
             .trigger(processingTime=f"{TRIGGER_SECONDS} seconds")
             .start())

    query.awaitTermination()


if __name__ == "__main__":
    main()

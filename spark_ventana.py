"""Calcula la temperatura media por sensor en ventanas deslizantes."""
import os

from pyspark.sql import SparkSession, functions as F


def main():
    spark = SparkSession.builder.appName("Kafka - Temperatura media por ventana").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.sparkContext.setLogLevel("WARN")
    messages = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
        .option("subscribe", os.getenv("KAFKA_TOPIC", "sensores"))
        .option("startingOffsets", os.getenv("KAFKA_STARTING_OFFSETS", "earliest"))
        .load()
    )
    payloads = messages.selectExpr("CAST(value AS STRING) AS json", "timestamp AS kafka_timestamp")
    timestamp = F.get_json_object("json", "$.timestamp")
    events = payloads.select(
        F.trim(F.get_json_object("json", "$.sensor_id")).alias("sensor_id"),
        F.coalesce(
            F.expr("try_cast(get_json_object(json, '$.temperature') AS DOUBLE)"),
            F.expr("try_cast(get_json_object(json, '$.temperatura') AS DOUBLE)"),
            F.expr("try_cast(get_json_object(json, '$.temp') AS DOUBLE)"),
        ).alias("temperatura"),
        F.when(timestamp.isNull(), F.col("kafka_timestamp"))
        .otherwise(F.to_timestamp(timestamp)).alias("evento"),
    ).filter(
        (F.col("sensor_id") != "")
        & F.col("evento").isNotNull()
        & (F.abs(F.col("temperatura")) < float("inf"))
    )
    averages = (
        events.withWatermark("evento", "30 seconds")
        .groupBy(F.window("evento", "30 seconds", "10 seconds"), "sensor_id")
        .agg(F.avg("temperatura").cast("decimal(20,2)").alias("temp_media"))
    )
    query = (
        averages.writeStream.format("console").outputMode("update")
        .option("truncate", "false").option("numRows", 50)
        .trigger(processingTime="10 seconds").start()
    )
    try:
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

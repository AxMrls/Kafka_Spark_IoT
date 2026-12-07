"""Cuenta los mensajes válidos de Kafka por identificador de sensor."""
import os

from pyspark.sql import SparkSession, functions as F


def main():
    spark = SparkSession.builder.appName("Kafka - Conteo por sensor").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    messages = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
        .option("subscribe", os.getenv("KAFKA_TOPIC", "sensores"))
        .option("startingOffsets", os.getenv("KAFKA_STARTING_OFFSETS", "earliest"))
        .load()
    )
    sensors = messages.selectExpr("CAST(value AS STRING) AS json").select(
        F.trim(F.get_json_object("json", "$.sensor_id")).alias("sensor_id")
    )
    counts = sensors.filter(F.col("sensor_id") != "").groupBy("sensor_id").count()
    query = (
        counts.orderBy("sensor_id").writeStream.format("console")
        .outputMode("complete").option("truncate", "false")
        .trigger(processingTime="10 seconds").start()
    )
    try:
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

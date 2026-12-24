"""Spark job: one Kafka topic in, three independent outputs."""

import os

from pyspark.sql import SparkSession

from streaming.edits import count_edits, dead_letters, parse, valid_events
from streaming.sink import write_counts

LAKE = "/lake/edits"


def main() -> None:
    bootstrap = os.environ["KAFKA_BOOTSTRAP"]
    spark = (
        SparkSession.builder.appName("wikipedia-edits")
        .master("local[3]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "3")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    parsed = parse(
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", "edits")
        .option("startingOffsets", "earliest")
        .load()
        .selectExpr("CAST(value AS STRING) AS value", "partition", "offset")
    )
    events = valid_events(parsed)

    # Separate checkpoints let each output recover on its own.
    (
        events.writeStream.queryName("lake")
        .format("parquet")
        .partitionBy("event_date")
        .option("path", LAKE)
        .option("checkpointLocation", "/checkpoints/lake")
        .trigger(processingTime="1 minute")  # fewer, larger files
        .start()
    )
    (
        count_edits(events)
        .writeStream.queryName("counts")
        .outputMode("append")
        .foreachBatch(write_counts)
        .option("checkpointLocation", "/checkpoints/counts")
        .trigger(processingTime="15 seconds")
        .start()
    )
    (
        dead_letters(parsed)
        .writeStream.queryName("dead-letters")
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("topic", "edits-dead-letter")
        .option("checkpointLocation", "/checkpoints/dead-letters")
        .trigger(processingTime="15 seconds")
        .start()
    )
    # If one query fails, exit so Docker restarts the job from its checkpoints.
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()

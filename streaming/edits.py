"""Transformations for the recent-changes stream."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# Usernames and comments are left out on purpose: the pipeline does not need them.
EVENT_SCHEMA = StructType(
    [
        StructField(
            "meta",
            StructType(
                [
                    StructField("id", StringType()),
                    StructField("dt", StringType()),
                    StructField("domain", StringType()),
                ]
            ),
        ),
        StructField("type", StringType()),
        StructField("wiki", StringType()),
        StructField("namespace", LongType()),
        StructField("title", StringType()),
        StructField("bot", BooleanType()),
        StructField(
            "length",
            StructType([StructField("old", LongType()), StructField("new", LongType())]),
        ),
    ]
)
REQUIRED = ("event_id", "event_time", "wiki", "type")


def parse(messages: DataFrame) -> DataFrame:
    """Parse Kafka messages and flag those that lack a required field."""
    event = F.from_json("value", EVENT_SCHEMA)
    parsed = messages.withColumn("e", event).select(
        "value",
        "partition",
        "offset",
        F.col("e.meta.id").alias("event_id"),
        F.try_to_timestamp("e.meta.dt").alias("event_time"),
        F.col("e.meta.domain").alias("domain"),
        F.col("e.type").alias("type"),
        F.col("e.wiki").alias("wiki"),
        F.col("e.namespace").alias("namespace"),
        F.col("e.title").alias("title"),
        F.coalesce("e.bot", F.lit(False)).alias("is_bot"),
        (F.col("e.length.new") - F.coalesce("e.length.old", F.lit(0))).alias("bytes_changed"),
    )
    missing = F.concat_ws(", ", *(F.when(F.col(name).isNull(), F.lit(name)) for name in REQUIRED))
    # Wikimedia sends artificial "canary" events to monitor the stream.
    return parsed.withColumn("missing", missing).where(~F.col("domain").eqNullSafe("canary"))


def valid_events(parsed: DataFrame) -> DataFrame:
    return (
        parsed.where("missing = ''")
        .drop("value", "missing")
        .withColumn("event_date", F.to_date("event_time"))
    )


def dead_letters(parsed: DataFrame) -> DataFrame:
    """Keep the original message, the reason and its position in the source topic."""
    return parsed.where("missing != ''").select(
        F.to_json(
            F.struct(
                F.concat(F.lit("missing or invalid: "), "missing").alias("error"),
                F.col("partition").alias("source_partition"),
                F.col("offset").alias("source_offset"),
                F.col("value").alias("original"),
            )
        ).alias("value")
    )


def count_edits(events: DataFrame, watermark: str = "2 minutes") -> DataFrame:
    """Edits per minute, wiki and bot status. Each window is emitted once, when final."""
    return (
        events.where(F.col("type").isin("edit", "new"))
        .withWatermark("event_time", watermark)
        # A producer that reconnects may send a few events twice.
        .dropDuplicatesWithinWatermark(["event_id"])
        .groupBy(F.window("event_time", "1 minute"), "wiki", "is_bot")
        .agg(
            F.count("*").alias("edits"),
            F.coalesce(F.sum("bytes_changed"), F.lit(0)).alias("bytes_changed"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            "wiki",
            "is_bot",
            "edits",
            "bytes_changed",
        )
    )

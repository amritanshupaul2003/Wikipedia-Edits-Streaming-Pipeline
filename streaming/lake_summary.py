"""Print what is in the Parquet lake: docker compose exec spark python3 -m streaming.lake_summary"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.master("local[1]")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
events = spark.read.parquet("/lake/edits")
events.groupBy("event_date").agg(
    F.count("*").alias("events"),
    F.countDistinct("event_id").alias("distinct_events"),
    F.countDistinct("wiki").alias("wikis"),
    F.min("event_time").alias("first_event"),
    F.max("event_time").alias("last_event"),
).orderBy("event_date").show(truncate=False)

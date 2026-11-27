from pyspark.sql import SparkSession, functions as F
from pathlib import Path

EVENTS_DIRECTORY = Path("data/raw/statsbomb-open-data/data/events")

event_files = [
    file_path.resolve().as_uri()
    for file_path in EVENTS_DIRECTORY.glob("*.json")
]

if not event_files:
    raise FileNotFoundError("No event JSON files were found.")

spark = (
    SparkSession.builder
    .appName("StatsBombFullCorpusProfile")
    .master("local[2]")
    .config("spark.driver.memory", "3g")
    .config("spark.executor.memory", "3g")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

events = (
    spark.read
    .option("multiLine", "true")
    .json(event_files)
)

total_events = events.count()

metrics = (
    events.agg(
        F.countDistinct("id").alias("unique_event_ids"),
        F.sum(F.when(F.col("id").isNull(), 1).otherwise(0)).alias(
            "missing_event_ids"
        ),
        F.sum(F.when(F.col("type.name").isNull(), 1).otherwise(0)).alias(
            "missing_event_types"
        ),
        F.sum(F.when(F.col("team.name").isNull(), 1).otherwise(0)).alias(
            "missing_teams"
        ),
        F.sum(F.when(F.col("player.name").isNull(), 1).otherwise(0)).alias(
            "events_without_player"
        ),
        F.sum(F.when(F.col("location").isNull(), 1).otherwise(0)).alias(
            "events_without_location"
        ),
        F.sum(
            F.when(
                F.col("location").isNotNull()
                & (F.size("location") >= 2)
                & (
                    (F.col("location")[0] < 0)
                    | (F.col("location")[0] > 120)
                    | (F.col("location")[1] < 0)
                    | (F.col("location")[1] > 80)
                ),
                1,
            ).otherwise(0)
        ).alias("invalid_pitch_coordinates"),
    )
    .first()
    .asDict()
)

print(f"Total events: {total_events}")
print(f"Unique event IDs: {metrics['unique_event_ids']}")
print(f"Duplicate event IDs: {total_events - metrics['unique_event_ids']}")
print(f"Missing event IDs: {metrics['missing_event_ids']}")
print(f"Missing event types: {metrics['missing_event_types']}")
print(f"Missing teams: {metrics['missing_teams']}")
print(f"Events without player: {metrics['events_without_player']}")
print(f"Events without location: {metrics['events_without_location']}")
print(f"Invalid pitch coordinates: {metrics['invalid_pitch_coordinates']}")

print("\nEvent type distribution:")
(
    events.groupBy(F.col("type.name").alias("event_type"))
    .count()
    .orderBy(F.desc("count"))
    .show(100, truncate=False)
)

spark.stop()
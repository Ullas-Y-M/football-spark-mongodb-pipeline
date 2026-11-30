import json
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

COMPETITION_ID = 43
SEASON_ID = 106
RAW_DATA_DIR = Path("data/raw/statsbomb-open-data/data")
PROCESSED_DATA_DIR = Path("data/processed")

matches_path = (
    RAW_DATA_DIR / "matches" / str(COMPETITION_ID) / f"{SEASON_ID}.json"
)
events_directory = RAW_DATA_DIR / "events"

with matches_path.open(encoding="utf-8") as file:
    matches = json.load(file)

event_files = [
    (events_directory / f"{match['match_id']}.json").resolve().as_uri()
    for match in matches
]

spark = (
    SparkSession.builder
    .appName("CleanWorldCup2022Events")
    .master("local[2]")
    .config("spark.driver.memory", "3g")
    .config("spark.executor.memory", "3g")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

raw_events = (
    spark.read
    .option("multiLine", "true")
    .json(event_files)
)

flattened_events = raw_events.select(
    F.col("id").alias("event_id"),
    F.regexp_extract(
        F.input_file_name(),
        r"(\d+)\.json$",
        1,
    ).cast("long").alias("match_id"),
    F.col("index").alias("event_index"),
    F.col("period"),
    F.col("minute"),
    F.col("second"),
    F.col("timestamp"),
    F.col("type.id").alias("event_type_id"),
    F.col("type.name").alias("event_type"),
    F.col("team.id").alias("team_id"),
    F.col("team.name").alias("team_name"),
    F.col("player.id").alias("player_id"),
    F.col("player.name").alias("player_name"),
    F.col("position.name").alias("position_name"),
    F.col("possession"),
    F.col("duration"),
        F.col("pass.recipient.id").alias("pass_recipient_id"),
    F.col("pass.recipient.name").alias("pass_recipient_name"),
    F.col("pass.length").alias("pass_length"),
    F.col("pass.outcome.name").alias("pass_outcome"),
    F.when(
        (F.col("type.name") == "Pass")
        & F.col("pass.outcome.name").isNull(),
        F.lit(True),
    ).otherwise(F.lit(False)).alias("is_completed_pass"),
    F.col("shot.outcome.name").alias("shot_outcome"),
    F.col("shot.statsbomb_xg").alias("shot_xg"),
    F.col("shot.type.name").alias("shot_type"),
    F.when(
        F.col("shot.outcome.name") == "Goal",
        F.lit(True),
    ).otherwise(F.lit(False)).alias("is_goal"),
    F.col("location").alias("raw_location"),
    F.col("location")[0].alias("raw_location_x"),
    F.col("location")[1].alias("raw_location_y"),
)

required_fields_valid = (
    F.col("event_id").isNotNull()
    & F.col("event_type").isNotNull()
    & F.col("team_name").isNotNull()
)

quarantined_events = flattened_events.filter(~required_fields_valid)

valid_events = (
    flattened_events
    .filter(required_fields_valid)
    .dropDuplicates(["event_id"])
)

has_coordinate_pair = (
    F.col("raw_location").isNotNull()
    & (F.size("raw_location") >= 2)
)

coordinates_in_bounds = (
    (F.col("raw_location_x") >= 0)
    & (F.col("raw_location_x") <= 120)
    & (F.col("raw_location_y") >= 0)
    & (F.col("raw_location_y") <= 80)
)

cleaned_events = (
    valid_events
    .withColumn(
        "has_invalid_location",
        has_coordinate_pair & ~coordinates_in_bounds,
    )
    .withColumn(
        "location_x",
        F.when(coordinates_in_bounds, F.col("raw_location_x")),
    )
    .withColumn(
        "location_y",
        F.when(coordinates_in_bounds, F.col("raw_location_y")),
    )
    .drop("raw_location", "raw_location_x", "raw_location_y")
)

total_events = flattened_events.count()
quarantined_count = quarantined_events.count()
cleaned_count = cleaned_events.count()
invalid_location_count = cleaned_events.filter(
    F.col("has_invalid_location")
).count()

cleaned_output_path = (
    PROCESSED_DATA_DIR / "world_cup_2022_clean_events"
)
quarantine_output_path = (
    PROCESSED_DATA_DIR / "world_cup_2022_quarantined_events"
)

cleaned_events.write.mode("overwrite").parquet(str(cleaned_output_path))
quarantined_events.write.mode("overwrite").parquet(str(quarantine_output_path))

print(f"Raw World Cup events: {total_events}")
print(f"Cleaned events: {cleaned_count}")
print(f"Quarantined events: {quarantined_count}")
print(f"Events with invalid coordinates: {invalid_location_count}")
print(f"Cleaned output: {cleaned_output_path}")
print(f"Quarantine output: {quarantine_output_path}")

spark.stop()
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

CLEANED_EVENTS_PATH = "data/processed/world_cup_2022_clean_events"
OUTPUT_DIRECTORY = Path("data/processed")

spark = (
    SparkSession.builder
    .appName("AnalyzeWorldCup2022")
    .master("local[2]")
    .config("spark.driver.memory", "3g")
    .config("spark.executor.memory", "3g")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

events = spark.read.parquet(CLEANED_EVENTS_PATH)
match_events = events.filter(F.col("period").between(1, 4))

team_summary = (
    match_events.groupBy("team_id", "team_name")
    .agg(
        F.sum(F.when(F.col("event_type") == "Pass", 1).otherwise(0))
        .alias("pass_attempts"),
        F.sum(F.when(F.col("is_completed_pass"), 1).otherwise(0))
        .alias("completed_passes"),
        F.sum(F.when(F.col("event_type") == "Shot", 1).otherwise(0))
        .alias("shots"),
        F.sum(F.when(F.col("is_goal"), 1).otherwise(0))
        .alias("shot_goals"),
        F.sum(F.when(F.col("event_type") == "Own Goal For", 1).otherwise(0))
        .alias("own_goals_for"),
        F.sum(F.coalesce(F.col("shot_xg"), F.lit(0.0)))
        .alias("expected_goals"),
    )
    .withColumn("goals", F.col("shot_goals") + F.col("own_goals_for"))
    .withColumn(
        "pass_completion_pct",
        F.round(
            F.when(
                F.col("pass_attempts") > 0,
                F.col("completed_passes") / F.col("pass_attempts") * 100,
            ),
            2,
        ),
    )
    .withColumn("expected_goals", F.round("expected_goals", 2))
    .orderBy(F.desc("goals"), F.desc("expected_goals"))
)

player_summary = (
    match_events
    .filter(F.col("player_id").isNotNull())
    .groupBy("player_id", "player_name", "team_name")
    .agg(
        F.sum(F.when(F.col("event_type") == "Pass", 1).otherwise(0))
        .alias("passes_attempted"),
        F.sum(F.when(F.col("is_completed_pass"), 1).otherwise(0))
        .alias("passes_completed"),
        F.sum(F.when(F.col("event_type") == "Shot", 1).otherwise(0))
        .alias("shots"),
        F.sum(F.when(F.col("is_goal"), 1).otherwise(0))
        .alias("goals"),
        F.sum(F.coalesce(F.col("shot_xg"), F.lit(0.0)))
        .alias("expected_goals"),
    )
    .withColumn("expected_goals", F.round("expected_goals", 2))
)

team_summary.write.mode("overwrite").parquet(
    str(OUTPUT_DIRECTORY / "world_cup_2022_team_summary")
)

player_summary.write.mode("overwrite").parquet(
    str(OUTPUT_DIRECTORY / "world_cup_2022_player_summary")
)

team_summary.coalesce(1).write.mode("overwrite").option(
    "header", True
).csv(str(OUTPUT_DIRECTORY / "world_cup_2022_team_summary_csv"))

print("Top teams by goals and expected goals:")
team_summary.show(10, truncate=False)

print("Top scorers:")
(
    player_summary
    .filter(F.col("goals") > 0)
    .orderBy(F.desc("goals"), F.desc("expected_goals"))
    .show(15, truncate=False)
)

spark.stop()
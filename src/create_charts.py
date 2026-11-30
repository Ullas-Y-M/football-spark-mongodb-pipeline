from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
from pyspark.sql import SparkSession, functions as F

PROCESSED_DIRECTORY = Path("data/processed")
FIGURES_DIRECTORY = Path("docs/figures")

spark = (
    SparkSession.builder
    .appName("CreateWorldCupCharts")
    .master("local[2]")
    .config("spark.driver.memory", "3g")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")
FIGURES_DIRECTORY.mkdir(parents=True, exist_ok=True)

team_summary = (
    spark.read
    .parquet(str(PROCESSED_DIRECTORY / "world_cup_2022_team_summary"))
    .orderBy(F.desc("goals"), F.desc("expected_goals"))
    .limit(10)
    .collect()
)

team_names = [row["team_name"] for row in reversed(team_summary)]
goals = [row["goals"] for row in reversed(team_summary)]
expected_goals = [row["expected_goals"] for row in reversed(team_summary)]

figure, axis = plt.subplots(figsize=(10, 6))
positions = list(range(len(team_names)))
bar_height = 0.38

goal_bars = axis.barh(
    [position - bar_height / 2 for position in positions],
    goals,
    height=bar_height,
    label="Goals",
    color="#1F4E79",
)

xg_bars = axis.barh(
    [position + bar_height / 2 for position in positions],
    expected_goals,
    height=bar_height,
    label="Expected goals",
    color="#87CEEB",
)

axis.set_yticks(positions, team_names)
axis.set_xlabel("Goals / Expected Goals")
axis.set_title("FIFA World Cup 2022: Top Teams by Goals and Expected Goals")
axis.bar_label(goal_bars, fmt="%.0f", padding=3)
axis.bar_label(xg_bars, fmt="%.2f", padding=3)
axis.legend()
figure.tight_layout()
figure.savefig(FIGURES_DIRECTORY / "team_goals_vs_xg.png", dpi=200)
plt.close(figure)

player_summary = (
    spark.read
    .parquet(str(PROCESSED_DIRECTORY / "world_cup_2022_player_summary"))
    .filter(F.col("goals") > 0)
    .orderBy(F.desc("goals"), F.desc("expected_goals"))
    .limit(10)
    .collect()
)

player_names = [row["player_name"] for row in reversed(player_summary)]
player_goals = [row["goals"] for row in reversed(player_summary)]

figure, axis = plt.subplots(figsize=(10, 6))
bars = axis.barh(player_names, player_goals, color="#D4AF37")
axis.bar_label(bars, fmt="%.0f", padding=3)
axis.set_xlabel("Goals")
axis.set_title("FIFA World Cup 2022: Top Goal Scorers")
figure.tight_layout()
figure.savefig(FIGURES_DIRECTORY / "top_goal_scorers.png", dpi=200)
plt.close(figure)

spark.stop()

print("Charts created:")
print(FIGURES_DIRECTORY / "team_goals_vs_xg.png")
print(FIGURES_DIRECTORY / "top_goal_scorers.png")
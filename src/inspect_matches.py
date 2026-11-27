import json
from pathlib import Path

matches_path = Path(
    "data/raw/statsbomb-open-data/data/matches/43/106.json"
)

with matches_path.open(encoding="utf-8") as file:
    matches = json.load(file)

print(f"Total FIFA World Cup 2022 matches: {len(matches)}\n")

for match in matches:
    home_team = match["home_team"]["home_team_name"]
    away_team = match["away_team"]["away_team_name"]

    print(
        f"{match['match_id']} | {match['match_date']} | "
        f"{home_team} vs {away_team}"
    )
import json
from pathlib import Path

catalog_path = Path("data/raw/statsbomb-open-data/data/competitions.json")

with catalog_path.open(encoding="utf-8") as file:
    competitions = json.load(file)

for competition in competitions:
    print(
        f"{competition['competition_id']:>3} | "
        f"{competition['season_id']:>3} | "
        f"{competition['country_name']:<16} | "
        f"{competition['competition_name']:<30} | "
        f"{competition['season_name']}"
    )
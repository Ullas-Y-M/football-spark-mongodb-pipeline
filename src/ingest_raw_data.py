import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
from pymongo import MongoClient, ReplaceOne

COMPETITION_ID = 43
SEASON_ID = 106
RAW_DATA_DIR = Path("data/raw/statsbomb-open-data/data")

parser = argparse.ArgumentParser()
parser.add_argument(
    "--all-matches",
    action="store_true",
    help="Ingest all FIFA World Cup 2022 matches.",
)
arguments = parser.parse_args()

load_dotenv()

mongo_uri = os.getenv("MONGODB_URI")
database_name = os.getenv("MONGODB_DATABASE")

if not mongo_uri or not database_name:
    raise ValueError("MONGODB_URI or MONGODB_DATABASE is missing from .env")

matches_path = RAW_DATA_DIR / "matches" / str(COMPETITION_ID) / f"{SEASON_ID}.json"

with matches_path.open(encoding="utf-8") as file:
    all_matches = json.load(file)

selected_matches = all_matches if arguments.all_matches else [all_matches[0]]

client = MongoClient(mongo_uri, serverSelectionTimeoutMS=10_000)
client.admin.command("ping")

database = client[database_name]
raw_matches = database["raw_matches"]
raw_events = database["raw_events"]

raw_events.create_index("source_match_id")
raw_events.create_index("type.name")

total_events_processed = 0

for position, match in enumerate(selected_matches, start=1):
    match_id = match["match_id"]
    events_path = RAW_DATA_DIR / "events" / f"{match_id}.json"

    with events_path.open(encoding="utf-8") as file:
        events = json.load(file)

    ingested_at = datetime.now(timezone.utc)

    raw_matches.replace_one(
        {"_id": match_id},
        {
            **match,
            "_id": match_id,
            "source": "StatsBomb Open Data",
            "ingested_at": ingested_at,
        },
        upsert=True,
    )

    event_operations = [
        ReplaceOne(
            {"_id": event["id"]},
            {
                **event,
                "_id": event["id"],
                "source_match_id": match_id,
                "source": "StatsBomb Open Data",
                "ingested_at": ingested_at,
            },
            upsert=True,
        )
        for event in events
    ]

    raw_events.bulk_write(event_operations, ordered=False)
    total_events_processed += len(events)

    print(
        f"[{position}/{len(selected_matches)}] "
        f"Stored match {match_id} with {len(events)} events"
    )

print("\nIngestion complete")
print(f"Events processed in this run: {total_events_processed}")
print(f"Total raw matches in Atlas: {raw_matches.count_documents({})}")
print(f"Total raw events in Atlas: {raw_events.count_documents({})}")

client.close()
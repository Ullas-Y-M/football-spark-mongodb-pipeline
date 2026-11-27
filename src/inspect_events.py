import json
from pathlib import Path

match_id = 3869685
event_path = Path(
    f"data/raw/statsbomb-open-data/data/events/{match_id}.json"
)

with event_path.open(encoding="utf-8") as file:
    events = json.load(file)

print(f"Match ID: {match_id}")
print(f"Total events: {len(events)}\n")

print("First five event types:")
for event in events[:5]:
    print(
        f"index={event['index']} | "
        f"type={event['type']['name']} | "
        f"team={event['team']['name']}"
    )

print("\nTop-level fields in the first event:")
print(", ".join(sorted(events[0].keys())))

pass_event = next(
    event for event in events
    if event["type"]["name"] == "Pass"
)

print("\nExample pass event:")
print(json.dumps(pass_event, indent=2))
# Data Quality Rules

## Required Fields

- Every event must have a non-null, unique event ID.
- Every event must have an event type.
- Every event must identify the team responsible for the event.

Records failing these rules are invalid and must be quarantined.

## Optional Fields

- Player and location fields are optional because several valid event types do not describe an individual player or pitch position.
- Missing optional fields must be retained as null values, not treated as errors.

## Pitch Coordinates

When an event has a location, its first two coordinates must be within the StatsBomb pitch boundary:

- X coordinate: 0 to 120
- Y coordinate: 0 to 80

Events with invalid coordinates will be flagged. Their original values remain available in the raw MongoDB collection.

## Duplicate Events

- Duplicate event IDs will be removed from the cleaned dataset.
- The raw MongoDB collection remains unchanged for traceability.

## Profiling Results

- Total events profiled: 14,874,171
- Duplicate event IDs: 0
- Missing event IDs: 0
- Missing event types: 0
- Missing teams: 0
- Invalid pitch coordinates: 381
## FIFA World Cup 2022 Cleaning Results

- Raw events: 234,637
- Cleaned events: 234,637
- Quarantined events: 0
- Invalid coordinates: 0
- Cleaned output format: Parquet
## Tournament Statistics Rule

Penalty-shootout events use `period = 5`. They are excluded from official goal, shot, expected-goal, and player-scoring statistics. Normal time and extra time use periods 1 through 4 and remain included.
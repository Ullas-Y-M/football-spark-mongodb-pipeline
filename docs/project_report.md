# Football Data Quality and Processing Pipeline Using PySpark and MongoDB

## Abstract

This project builds a football data pipeline using PySpark and MongoDB Atlas. It processes StatsBomb Open Data, validates event quality, cleans nested JSON records, stores raw and cleaned data separately, and generates FIFA World Cup 2022 team and player insights.

## Problem Statement

Football event data is large, nested, and inconsistent across event types. A reliable pipeline is required to preserve raw data, identify quality issues, flatten useful fields, and produce analysis-ready datasets.

## Technology Stack

- Python 3.11
- PySpark 3.5.5
- MongoDB Atlas and PyMongo
- Git, GitHub, and Visual Studio Code
- Matplotlib for analytical charts

## Pipeline Architecture

```text
StatsBomb JSON
   → Raw MongoDB collections
   → PySpark profiling and cleaning
   → Cleaned Parquet dataset
   → Clean MongoDB collection
   → Team/player summaries and charts
```

## Dataset

- Source: [StatsBomb Open Data](https://github.com/hudl/open-data)
- Focused competition: FIFA World Cup 2022
- Matches processed: 64
- Raw World Cup events: 234,637
- Full StatsBomb corpus profiled with Spark: 14,874,171 events

## Data Quality Rules

- Event ID, event type, and team must be present.
- Event IDs must be unique.
- Player and location fields may be null because some event types do not require them.
- Pitch coordinates, when available, must remain within X: 0–120 and Y: 0–80.
- Invalid records are quarantined instead of overwriting raw data.
- Penalty-shootout events (`period = 5`) are excluded from official tournament statistics.

## Data Quality Results

### Full StatsBomb Corpus

- Events profiled: 14,874,171
- Duplicate event IDs: 0
- Missing event IDs: 0
- Missing event types: 0
- Missing teams: 0
- Invalid pitch-coordinate records: 381

### FIFA World Cup 2022

- Cleaned events: 234,637
- Quarantined events: 0
- Invalid pitch-coordinate records: 0

## MongoDB Collections

- `raw_matches`: Original match metadata.
- `raw_events`: Original nested event documents.
- `clean_events`: Flattened and quality-checked event documents.

## Key Findings

- France scored 16 official tournament goals.
- Argentina scored 15 official tournament goals.
- Kylian Mbappé was the top scorer with 8 goals.
- Lionel Messi scored 7 goals.
- Brazil produced 10.50 expected goals but scored 8, showing a difference between chance creation and conversion.

## Outputs

- Cleaned Parquet event dataset.
- MongoDB Atlas raw and cleaned collections.
- Team goals versus expected-goals chart.
- Top goal-scorers chart.
- Reproducible Python pipeline scripts.

## Conclusion

The project demonstrates how PySpark can process large nested football data efficiently while MongoDB stores raw and cleaned event records flexibly. The pipeline is reproducible, applies explicit data-quality rules, and can be extended to additional competitions or seasons.
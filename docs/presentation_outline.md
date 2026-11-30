# Football Data Pipeline — Presentation Outline

## Slide 1 — Title

**Football Data Quality and Processing Pipeline Using PySpark and MongoDB**

- Name, register number, course, and date
- Tools: PySpark, MongoDB Atlas, Python, GitHub

## Slide 2 — Problem Statement

- Football event data is large and nested JSON.
- Different event types have different available fields.
- Data must be validated before meaningful analysis.
- The goal is a reproducible raw-to-cleaned analytics pipeline.

## Slide 3 — Architecture

```text
StatsBomb JSON → MongoDB Raw Collections
               → PySpark Profiling and Cleaning
               → Parquet Cleaned Dataset
               → MongoDB Clean Collection
               → Analytics and Charts
```

## Slide 4 — Dataset Scale

- Source: StatsBomb Open Data
- Full corpus profiled: 14,874,171 events
- Focused dataset: FIFA World Cup 2022
- 64 matches and 234,637 events
- MongoDB stores both raw and cleaned World Cup data

## Slide 5 — Data Quality Rules

- Required fields: event ID, event type, team
- Duplicate event IDs are removed from cleaned data
- Missing player/location fields are valid for specific event types
- Coordinates must stay within a 120 × 80 pitch
- Penalty shootouts are excluded from official statistics

## Slide 6 — Quality Results

- Full corpus: zero missing IDs, teams, and event types
- Full corpus: 381 invalid coordinate records detected
- World Cup 2022: 234,637 cleaned events
- World Cup 2022: zero quarantined records
- Raw data remains unchanged for traceability

## Slide 7 — Key Insights

- France: 16 official goals
- Argentina: 15 official goals
- Kylian Mbappé: 8 goals
- Lionel Messi: 7 goals
- Brazil: 10.50 expected goals but 8 actual goals

## Slide 8 — Visual Results

Show:

- `docs/figures/team_goals_vs_xg.png`
- `docs/figures/top_goal_scorers.png`

Explain that expected goals measure chance quality, while goals measure actual conversion.

## Slide 9 — GitHub and Reproducibility

- Source code, documentation, and charts are version controlled.
- `.env` and raw/generated datasets are excluded from Git.
- Pipeline scripts can be rerun in sequence.
- MongoDB Atlas provides cloud-hosted collections.

## Slide 10 — Conclusion and Future Work

- PySpark handled large nested football data.
- MongoDB preserved flexible raw and cleaned records.
- Explicit quality rules improved trustworthy analysis.
- Future work: dashboards, more competitions, streaming data, and predictive models.
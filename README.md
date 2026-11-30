# Football Data Quality Pipeline

A large-scale football data processing and data-cleaning pipeline built with PySpark and MongoDB Atlas.

## Project Goals

- Ingest raw football event data from StatsBomb Open Data.
- Validate, clean, and transform data using PySpark.
- Store raw and cleaned data in MongoDB Atlas.
- Produce football analysis datasets and data-quality metrics.

## Technology Stack

- Python 3.11
- PySpark 3.5.5
- MongoDB Atlas
- PyMongo
- Git and GitHub
- Visual Studio Code

## Project Structure

```text
data/
  raw/        # Original source data; excluded from Git
  processed/  # Pipeline outputs; excluded from Git
docs/         # Documentation and report assets
notebooks/    # Exploratory work
src/          # Pipeline source code
tests/        # Tests
## Selected Dataset

- Source: StatsBomb Open Data
- Competition: FIFA World Cup
- Season: 2022
- Competition ID: `43`
- Season ID: `106`
- Matches: `64`
- Raw format: nested JSON event records

## Initial Data Observations

- A match contains thousands of event records.
- Event fields vary by event type.
- Important nested fields include team, player, position, location, and event-specific objects such as pass or shot.
- The pipeline will preserve raw records and create separate cleaned records.
## MongoDB Collections

- `raw_matches`: 64 FIFA World Cup 2022 match documents
- `raw_events`: 234,637 nested event documents
- Raw data is preserved unchanged; cleaned data will be written to separate collections.
## Processing Scopes

- MongoDB raw-ingestion scope: FIFA World Cup 2022, 64 matches and 234,637 events.
- PySpark profiling scope: complete StatsBomb Open Data event corpus, 14,874,171 events.
- [x] Data-quality rules implemented
- [x] Cleaned Parquet dataset created
- `clean_events`: 234,637 flattened and quality-checked World Cup 2022 events.
## Analysis Outputs

The pipeline generates team and player summaries as Parquet and CSV files.

- France scored 16 official tournament goals.
- Argentina scored 15 official tournament goals.
- Kylian Mbappé was the top scorer with 8 goals.
- Lionel Messi scored 7 goals.
- Penalty-shootout events are excluded from official tournament statistics.
## Visualizations

### Top Teams: Goals vs Expected Goals

![Top teams by goals and expected goals](docs/figures/team_goals_vs_xg.png)

### Top Goal Scorers

![Top goal scorers](docs/figures/top_goal_scorers.png)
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
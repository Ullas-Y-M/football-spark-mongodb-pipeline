import argparse
import os
from pathlib import Path

from dotenv import load_dotenv
from pymongo import MongoClient, ReplaceOne
from pyspark.sql import SparkSession

parser = argparse.ArgumentParser()
parser.add_argument(
    "--limit",
    type=int,
    help="Optional number of cleaned records to upload for testing.",
)
arguments = parser.parse_args()

load_dotenv()

mongo_uri = os.getenv("MONGODB_URI")
database_name = os.getenv("MONGODB_DATABASE")

if not mongo_uri or not database_name:
    raise ValueError("MONGODB_URI or MONGODB_DATABASE is missing from .env")

cleaned_path = Path("data/processed/world_cup_2022_clean_events")

spark = (
    SparkSession.builder
    .appName("LoadCleanedEventsToMongoDB")
    .master("local[2]")
    .config("spark.driver.memory", "3g")
    .config("spark.executor.memory", "3g")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

cleaned_events = spark.read.parquet(str(cleaned_path))

if arguments.limit:
    cleaned_events = cleaned_events.limit(arguments.limit)

client = MongoClient(mongo_uri, serverSelectionTimeoutMS=10_000)
client.admin.command("ping")

database = client[database_name]
clean_events = database["clean_events"]

clean_events.create_index("match_id")
clean_events.create_index("event_type")
clean_events.create_index("team_id")

batch_size = 500
operations = []
processed_count = 0

for row in cleaned_events.toLocalIterator():
    document = row.asDict(recursive=True)
    document["_id"] = document["event_id"]

    operations.append(
        ReplaceOne(
            {"_id": document["_id"]},
            document,
            upsert=True,
        )
    )

    if len(operations) == batch_size:
        clean_events.bulk_write(operations, ordered=False)
        processed_count += len(operations)
        print(f"Uploaded {processed_count} cleaned events")
        operations = []

if operations:
    clean_events.bulk_write(operations, ordered=False)
    processed_count += len(operations)

print("\nCleaned-data upload complete")
print(f"Events processed in this run: {processed_count}")
print(f"Total clean events in Atlas: {clean_events.count_documents({})}")

client.close()
spark.stop()
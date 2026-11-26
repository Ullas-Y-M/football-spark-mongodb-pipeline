import os

from dotenv import load_dotenv
from pymongo import MongoClient
from pyspark.sql import SparkSession

load_dotenv()

mongo_uri = os.getenv("MONGODB_URI")
if not mongo_uri:
    raise ValueError("MONGODB_URI is missing from .env")

client = MongoClient(mongo_uri, serverSelectionTimeoutMS=10_000)
client.admin.command("ping")
print("MongoDB Atlas connection: successful")
client.close()

spark = (
    SparkSession.builder
    .appName("FootballPipelineSetupCheck")
    .master("local[*]")
    .getOrCreate()
)

test_data = spark.createDataFrame(
    [("setup-check", 1)],
    ["status", "record_count"],
)

print(f"Spark version: {spark.version}")
print(f"Spark test rows: {test_data.count()}")

spark.stop()
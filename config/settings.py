import os
from dotenv import load_dotenv

# Load env variables from .env file
load_dotenv()

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "orders")

# Spark configuration
SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
SPARK_APP_NAME = os.getenv("SPARK_APP_NAME", "EcommerceAnalyticsPlatform")

# Storage paths
PARQUET_OUTPUT_PATH = os.getenv("PARQUET_OUTPUT_PATH", "data/parquet")
CHECKPOINT_PATH = os.getenv("CHECKPOINT_PATH", "data/checkpoints")

import os
import sys
import logging
import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
from pyspark.sql.functions import col, from_json, to_timestamp, current_timestamp

# Ensure project root is in the Python path for importing packages
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from config import settings

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

def create_spark_session() -> SparkSession:
    """
    Initializes and configures the SparkSession with Kafka integration.
    """
    # Ensure PySpark uses the correct running python executable
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    # Set up Hadoop winutils for Windows compatibility
    if os.name == 'nt':
        hadoop_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "hadoop"))
        hadoop_bin = os.path.join(hadoop_dir, "bin")
        winutils_path = os.path.join(hadoop_bin, "winutils.exe")
        
        if not os.path.exists(winutils_path):
            logger.info("Windows environment detected: downloading winutils.exe and hadoop.dll for Hadoop compatibility...")
            os.makedirs(hadoop_bin, exist_ok=True)
            base_url = "https://github.com/cdarlint/winutils/raw/refs/heads/master/hadoop-3.3.6/bin"
            try:
                import urllib.request
                urllib.request.urlretrieve(f"{base_url}/winutils.exe", winutils_path)
                logger.info(f"Successfully downloaded winutils.exe to: {winutils_path}")
                
                dll_path = os.path.join(hadoop_bin, "hadoop.dll")
                urllib.request.urlretrieve(f"{base_url}/hadoop.dll", dll_path)
                logger.info(f"Successfully downloaded hadoop.dll to: {dll_path}")
            except Exception as e:
                logger.error(f"Could not download Hadoop binaries automatically: {e}")
        
        os.environ["HADOOP_HOME"] = hadoop_dir
        # Add hadoop bin to system PATH environment variable so the JVM loads our downloaded hadoop.dll
        os.environ["PATH"] = hadoop_bin + os.pathsep + os.environ["PATH"]

    pyspark_ver = pyspark.__version__
    logger.info(f"Initializing SparkSession (PySpark version: {pyspark_ver})...")
    
    # Dynamically select the spark-sql-kafka connector matching the installed PySpark version
    kafka_package = f"org.apache.spark:spark-sql-kafka-0-10_2.12:{pyspark_ver}"
    logger.info(f"Adding Spark-Kafka dependency: {kafka_package}")
    
    # Configure Spark session
    spark = SparkSession.builder \
        .appName(settings.SPARK_APP_NAME) \
        .master(settings.SPARK_MASTER) \
        .config("spark.jars.packages", kafka_package) \
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true") \
        .config("spark.sql.shuffle.partitions", "2") \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel("WARN")
    logger.info("SparkSession initialized successfully.")
    return spark

def build_order_schema() -> StructType:
    """
    Defines the schema of the incoming JSON e-commerce orders.
    """
    return StructType([
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("price", DoubleType(), True),
        StructField("city", StringType(), True),
        StructField("timestamp", StringType(), True)
    ])

def process_stream():
    """
    Runs the Spark Structured Streaming pipeline to clean, deduplicate,
    transform and save order records.
    """
    spark = create_spark_session()
    schema = build_order_schema()

    logger.info(f"Reading stream from Kafka topic '{settings.KAFKA_TOPIC}'...")
    
    # 1. Read from Kafka
    kafka_stream_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", settings.KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", settings.KAFKA_TOPIC) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()

    # 2. Parse JSON schema
    parsed_stream_df = kafka_stream_df \
        .selectExpr("CAST(value AS STRING) as json_value") \
        .select(from_json(col("json_value"), schema).alias("data")) \
        .select("data.*")

    # 3. Clean and Transform Data
    # - Remove null records (where order_id is null)
    # - Add a timestamp column first to allow watermark-based or state deduplication
    transformed_df = parsed_stream_df \
        .filter(col("order_id").isNotNull()) \
        .withColumn("order_timestamp", to_timestamp(col("timestamp"))) \
        .drop("timestamp")

    # - Remove duplicate order_ids
    # We define a watermark of 10 minutes based on order_timestamp to allow Spark to clean up state
    deduplicated_df = transformed_df \
        .withWatermark("order_timestamp", "10 minutes") \
        .dropDuplicates(["order_id"])

    # - Add revenue column (revenue = quantity * price)
    final_df = deduplicated_df \
        .withColumn("revenue", col("quantity") * col("price")) \
        .withColumn("processed_timestamp", current_timestamp())

    # Ensure output paths exist
    os.makedirs(settings.PARQUET_OUTPUT_PATH, exist_ok=True)
    os.makedirs(settings.CHECKPOINT_PATH, exist_ok=True)
    
    logger.info(f"Writing streaming output to Parquet files: {settings.PARQUET_OUTPUT_PATH}")

    # 4. Write output as parquet files (partitioned by category)
    query = final_df.writeStream \
        .format("parquet") \
        .option("path", settings.PARQUET_OUTPUT_PATH) \
        .option("checkpointLocation", settings.CHECKPOINT_PATH) \
        .partitionBy("category") \
        .outputMode("append") \
        .start()

    # Print to console as well for direct visual confirmation
    console_query = final_df.writeStream \
        .format("console") \
        .option("truncate", "false") \
        .outputMode("append") \
        .start()

    logger.info("Structured Streaming pipeline is running. Awaiting messages...")
    try:
        query.awaitTermination()
        console_query.awaitTermination()
    except KeyboardInterrupt:
        logger.info("Stopping Spark Streaming application...")
    finally:
        query.stop()
        console_query.stop()
        spark.stop()
        logger.info("Spark application stopped.")

if __name__ == "__main__":
    process_stream()

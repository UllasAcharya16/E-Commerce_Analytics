import os
import sys
import json
import time
import logging
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

# Ensure project root is in the Python path for importing packages
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from config import settings

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Output directory and file for raw data storage
RAW_DATA_DIR = "data"
RAW_JSON_FILE = os.path.join(RAW_DATA_DIR, "raw_orders.json")

def init_kafka_consumer(bootstrap_servers, topic, retries=10, delay=5):
    """
    Attempts to initialize the Kafka Consumer, retrying if brokers are unavailable.
    """
    logger.info(f"Connecting to Kafka brokers at: {bootstrap_servers}")
    for i in range(retries):
        try:
            consumer = KafkaConsumer(
                topic,
                bootstrap_servers=bootstrap_servers,
                auto_offset_reset='latest',
                enable_auto_commit=True,
                group_id='order-raw-storage-group',
                value_deserializer=lambda m: json.loads(m.decode('utf-8'))
            )
            logger.info(f"Successfully connected to Kafka. Subscribed to topic: {topic}")
            return consumer
        except NoBrokersAvailable:
            logger.warning(
                f"Kafka broker not available. Retrying ({i+1}/{retries}) in {delay} seconds..."
            )
            time.sleep(delay)
    
    raise NoBrokersAvailable("Failed to connect to Kafka after multiple retries.")

def start_consuming():
    """
    Consumes messages from the Kafka topic, prints them to stdout, 
    and appends them to a local raw JSON log file.
    """
    consumer = None
    try:
        consumer = init_kafka_consumer(
            settings.KAFKA_BOOTSTRAP_SERVERS,
            settings.KAFKA_TOPIC
        )
    except Exception as e:
        logger.error(f"Critical error: {e}")
        return

    # Ensure output directory exists
    os.makedirs(RAW_DATA_DIR, exist_ok=True)
    logger.info(f"Storing raw incoming records in file: {RAW_JSON_FILE}")
    logger.info("Listening for messages... Press Ctrl+C to stop.")

    try:
        # Open file in append-plus mode (using line-delimited JSON for robust streaming persistence)
        with open(RAW_JSON_FILE, "a", encoding="utf-8") as f:
            for message in consumer:
                order = message.value
                
                # 1. Print incoming record
                print(
                    f"[Topic: {message.topic} | Partition: {message.partition} | Offset: {message.offset}] "
                    f"Order: {order['order_id']} | Customer: {order['customer_id']} | "
                    f"Product: {order['product_name']} ({order['category']}) | "
                    f"Qty: {order['quantity']} | Price: ${order['price']:.2f} | "
                    f"City: {order['city']}"
                )
                
                # 2. Store raw data by appending JSON Lines format
                f.write(json.dumps(order) + "\n")
                f.flush()  # Force write to disk
                
    except KeyboardInterrupt:
        logger.info("Stopping consumer...")
    finally:
        if consumer:
            logger.info("Closing consumer...")
            consumer.close()
            logger.info("Consumer closed.")

if __name__ == "__main__":
    start_consuming()

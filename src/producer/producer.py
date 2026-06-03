import time
import json
import logging
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
from config import settings
from src.producer.generator import generate_order

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

def json_serializer(data):
    return json.dumps(data).encode('utf-8')

def init_kafka_producer(bootstrap_servers, retries=10, delay=5):
    """
    Attempts to initialize the Kafka Producer, retrying if brokers are unavailable.
    """
    logger.info(f"Connecting to Kafka brokers at: {bootstrap_servers}")
    for i in range(retries):
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=json_serializer,
                # Increase reliability parameters
                acks='all',
                retries=3
            )
            logger.info("Successfully connected to Kafka.")
            return producer
        except NoBrokersAvailable:
            logger.warning(
                f"Kafka broker not available. Retrying ({i+1}/{retries}) in {delay} seconds..."
            )
            time.sleep(delay)
    
    raise NoBrokersAvailable("Failed to connect to Kafka after multiple retries.")

def start_producing():
    """
    Continuously generates mock e-commerce orders and publishes them to the Kafka topic.
    """
    producer = None
    try:
        producer = init_kafka_producer(settings.KAFKA_BOOTSTRAP_SERVERS)
    except Exception as e:
        logger.error(f"Critical error: {e}")
        return

    logger.info(f"Starting to publish orders to topic: {settings.KAFKA_TOPIC}")
    
    # Track statistics
    orders_sent = 0
    try:
        while True:
            order = generate_order()
            
            # Send message asynchronously
            future = producer.send(settings.KAFKA_TOPIC, value=order)
            
            # Optional: handle success/failure of delivery
            def on_send_success(record_metadata):
                pass # Sent successfully
                
            def on_send_error(excp):
                logger.error(f"Error sending order: {excp}")
                
            future.add_callback(on_send_success).add_errback(on_send_error)
            
            orders_sent += 1
            if orders_sent % 50 == 0:
                logger.info(f"Sent {orders_sent} orders so far. Latest: {order['product_name']} in {order['city']}")
            
            # Sleep 1 second to simulate real-time stream rate
            time.sleep(1.0)
            
    except KeyboardInterrupt:
        logger.info("Stopping producer...")
    finally:
        if producer:
            logger.info("Flushing and closing Kafka producer...")
            producer.flush()
            producer.close()
            logger.info("Producer shutdown complete.")

if __name__ == "__main__":
    start_producing()

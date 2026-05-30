import logging
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'kafka-core'))

from consumer import KafkaConsumer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s"
)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
CONSUMER_GROUP_ID = "delivery-service-group"
TOPIC = "order-created"


def handle_order_created(order: dict):
    order_id = order.get("order_id", "UNKNOWN")

    logger.info(f"Assigned delivery agent for order {order_id}")
    logger.info(f"  Delivering to : {order.get('customer_name')}")
    logger.info(f"  From          : {order.get('restaurant_name')}")


if __name__ == "__main__":
    logger.info("Starting Delivery Service...")
    consumer = KafkaConsumer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=CONSUMER_GROUP_ID,
        topics=[TOPIC],
    )
    consumer.consume(message_handler=handle_order_created)

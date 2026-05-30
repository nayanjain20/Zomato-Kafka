import logging
import os
import sys
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'kafka-core'))

from models import OrderRequest, OrderEvent
from producer import KafkaProducer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s"
)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = "order-created"

kafka_producer: KafkaProducer = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global kafka_producer
    logger.info(f"Connecting to Kafka at {KAFKA_BOOTSTRAP_SERVERS}...")
    kafka_producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
    logger.info("Kafka producer ready")
    yield
    kafka_producer.close()


app = FastAPI(title="Zomato Order Service", lifespan=lifespan)


@app.post("/orders", status_code=201)
async def create_order(order_request: OrderRequest):
    """
    Accept a new order and publish an event to Kafka.
    This endpoint does NOT call other services directly — it just fires an event.
    Notification, Restaurant, and Delivery services react independently.
    """
    try:
        order_event = OrderEvent.from_request(order_request)
        event_dict = order_event.model_dump()

        logger.info(f"New order received: order_id={order_event.order_id}")

        kafka_producer.publish(topic=TOPIC, key=order_event.order_id, value=event_dict)

        logger.info(f"Order {order_event.order_id} published to topic '{TOPIC}'")

        return {
            "order_id": order_event.order_id,
            "status": "CREATED",
            "message": "Order received and event published to Kafka"
        }
    except Exception as e:
        logger.error(f"Failed to publish order event: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/health")
async def health():
    return {"status": "ok", "service": "order-service"}

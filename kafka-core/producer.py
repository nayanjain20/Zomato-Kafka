import json
import logging
from kafka import KafkaProducer as _KafkaProducer
from kafka.errors import KafkaError

logger = logging.getLogger(__name__)


class KafkaProducer:
    def __init__(self, bootstrap_servers: str):
        self.producer = _KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
            acks="all",
            retries=3,
        )
        logger.info(f"KafkaProducer connected to {bootstrap_servers}")

    def publish(self, topic: str, key: str, value: dict):
        """
        Publish a message to a Kafka topic.

        key   — partition routing: same key → same partition → ordered delivery.
        value — event payload dict, auto-serialized to JSON bytes.
        """
        future = self.producer.send(topic, key=key, value=value)
        record = future.get(timeout=10)  # blocks until broker acknowledges
        logger.info(
            f"Published to topic='{record.topic}' "
            f"partition=[{record.partition}] offset={record.offset}"
        )

    def close(self):
        self.producer.flush()
        self.producer.close()
        logger.info("KafkaProducer closed")

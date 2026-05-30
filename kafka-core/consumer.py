import json
import logging
import signal
from kafka import KafkaConsumer as _KafkaConsumer

logger = logging.getLogger(__name__)


class KafkaConsumer:
    def __init__(self, bootstrap_servers: str, group_id: str, topics: list):
        """
        bootstrap_servers — Kafka broker address
        group_id          — Unique per service. Kafka tracks read offsets per group,
                            so each service independently receives all messages (fan-out).
        topics            — List of topic names to subscribe to
        """
        self.consumer = _KafkaConsumer(
            *topics,
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            auto_offset_reset="earliest",
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            key_deserializer=lambda k: k.decode("utf-8") if k else None,
            consumer_timeout_ms=1000,   # unblock the iterator every 1s to check running flag
        )
        self.running = False

        signal.signal(signal.SIGINT, self._shutdown)
        signal.signal(signal.SIGTERM, self._shutdown)

        logger.info(f"KafkaConsumer ready | group={group_id} | topics={topics}")

    def _shutdown(self, signum, frame):
        logger.info("Shutdown signal received, stopping consumer...")
        self.running = False

    def consume(self, message_handler):
        """
        Infinite poll loop — blocks and waits for messages.
        consumer_timeout_ms causes the for loop to exit every 1s so we can check
        the running flag. On Ctrl+C, running becomes False and we exit cleanly.
        """
        self.running = True
        logger.info("Listening for messages...")

        try:
            while self.running:
                for message in self.consumer:
                    if not self.running:
                        break
                    try:
                        message_handler(message.value)
                    except Exception as e:
                        logger.error(f"Error handling message: {e}", exc_info=True)
        finally:
            self.consumer.close()
            logger.info("Consumer closed")

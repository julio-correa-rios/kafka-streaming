import os
import signal
from typing import Callable, Optional

from confluent_kafka import Consumer, KafkaException, Message
from dotenv import load_dotenv


class EventConsumer:
    _consumer: Consumer = None
    _running: bool = False

    def __init__(
        self,
        group_id: Optional[str] = None,
        offset_reset: str = "earliest",
    ) -> None:
        load_dotenv()

        if offset_reset not in {"earliest", "latest"}:
            raise ValueError("offset_reset must be 'earliest' or 'latest'")

        self._group_id = group_id or os.getenv("KAFKA_GROUP_ID")
        if not self._group_id:
            raise ValueError("A consumer group id is required")

        topic = os.getenv("KAFKA_TOPIC")
        if not topic:
            raise ValueError("KAFKA_TOPIC is not set")
        self._consumer = Consumer(
            {
                "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS"),
                "group.id": self._group_id,
                "auto.offset.reset": offset_reset,
                "enable.auto.offset.store": False,
                "enable.auto.commit": False,
                # "auto.commit.interval.ms": 5000,
                "session.timeout.ms": int(
                    os.getenv("KAFKA_SESSION_TIMEOUT_MS", "6000")
                ),
            }
        )
        self._consumer.subscribe([topic])

    def consume(
        self,
        handler: Callable[[Message], None],
        limit: Optional[int] = None,
        timeout: float = 10.0,
    ) -> int:
        """Consumes messages until `limit` is reached (forever if None)."""
        count = 0
        self._running = True
        previous_handler = signal.signal(signal.SIGINT, self._stop)

        try:
            while self._running and (limit is None or count < limit):
                # poll returns None if no message is received before the timeout
                message = self._consumer.poll(timeout)

                if message is None:
                    if limit is None:
                        continue
                    break

                if message.error():
                    raise KafkaException(message.error())

                # Print the message key to see what messages are being received
                # when changing the number of partitions
                key = message.key().decode() if message.key() else None

                print(
                    f"group={self._group_id} "
                    f"consumer={os.getpid()} "
                    f"partition={message.partition()} "
                    f"offset={message.offset()} "
                    f"key={key}"
                )

                handler(message)
                self.commit(message, asynchronous=False)
                count += 1
        finally:
            signal.signal(signal.SIGINT, previous_handler)

        return count

    def commit(
    self,
    message: Message,
    asynchronous: bool = False,
    ) -> None:
        self._consumer.commit(
            message=message,
            asynchronous=asynchronous,
        )

    def close(self) -> None:
        self._consumer.close()

    def _stop(self, signum: int, frame: object) -> None:
        print("SIGINT received, stopping consumer")
        self._running = False
        signal.signal(signal.SIGINT, signal.default_int_handler)
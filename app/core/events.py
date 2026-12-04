"""Kafka producer: publish "post X changed" events (SIS #4).

The API sends the post id after every counted like / unlike / view.
A separate consumer reads the topic and saves the counters to Postgres.
"""

import asyncio
import logging

from aiokafka import AIOKafkaProducer

from app.config import Settings
from app.core.breaker import CircuitBreaker

log = logging.getLogger("events")

TOPIC = "post-changed"
# The hot path never waits longer than this for Kafka. Normally send() takes microseconds:
# it only puts the message into an in-memory buffer.
SEND_TIMEOUT_SECONDS = 0.05


class EventPublisher:
    def __init__(self) -> None:
        self.producer: AIOKafkaProducer | None = None  # None = Kafka is off
        self.breaker = CircuitBreaker("kafka")

    async def start(self, settings: Settings) -> None:
        if not settings.kafka_bootstrap:
            return
        producer = AIOKafkaProducer(
            bootstrap_servers=settings.kafka_bootstrap,
            linger_ms=10,  # collect messages for up to 10 ms, then send them as one batch
            acks=1,  # the partition leader wrote it to its log = enough for us
            request_timeout_ms=2000,
        )
        try:
            await producer.start()
        except Exception as exc:  # Kafka is down at startup: run without it
            log.warning("Kafka unavailable (%s), events are off", exc)
            await producer.stop()
            return
        self.producer = producer
        log.info("Kafka producer started: %s", settings.kafka_bootstrap)

    async def stop(self) -> None:
        if self.producer is not None:
            await self.producer.stop()  # sends what is still in the buffer
            self.producer = None

    async def post_changed(self, post_ids: list[int]) -> None:
        """Fire and forget: we do NOT wait until Kafka confirms.

        If Kafka is off or the breaker is open, we skip it. Nothing is lost:
        the post is also in dirty_posts, and the sync worker saves it (the fallback path).
        """
        if self.producer is None or not self.breaker.allow():
            return
        try:
            async with asyncio.timeout(SEND_TIMEOUT_SECONDS):
                for post_id in post_ids:
                    key = str(post_id).encode()
                    # Same key -> same partition -> events of one post stay in order.
                    await self.producer.send(TOPIC, key=key, value=key)
        except Exception as exc:
            self.breaker.record_failure()
            log.warning("Kafka send failed: %r", exc)
        else:
            self.breaker.record_success()


# One publisher per process. REST and gRPC start it at startup.
publisher = EventPublisher()

"""Kafka consumer: reads "post X changed" events and saves the counters to Postgres (SIS #4).

At-least-once: the offset is committed only AFTER the write to Postgres succeeded.
If we crash before the commit, the same events are read again after a restart. That is safe:
save_posts() writes the CURRENT value from Redis, so writing it twice changes nothing.
"""

import asyncio
import logging
import signal

from aiokafka import AIOKafkaConsumer

from app.config import get_settings
from app.core.events import TOPIC
from app.core.resources import create_pool, create_redis
from app.worker.sync import save_posts

log = logging.getLogger("consumer")

# All consumers with this group id share the topic's partitions (6 partitions -> up to 6 consumers).
GROUP_ID = "counter-sync"


async def run() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    settings = get_settings()
    pool = await create_pool(
        settings, min_size=1, max_size=2, command_timeout=settings.sync_command_timeout_seconds
    )
    redis = create_redis(settings)
    consumer = AIOKafkaConsumer(
        TOPIC,
        bootstrap_servers=settings.kafka_bootstrap,
        group_id=GROUP_ID,
        enable_auto_commit=False,  # WE decide when an event counts as done (after the DB write)
        auto_offset_reset="earliest",  # a brand-new group starts from the oldest event
    )
    await consumer.start()

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    log.info("started, group=%s topic=%s", GROUP_ID, TOPIC)
    try:
        while not stop.is_set():
            # Up to 1000 events, or whatever arrived within 1 s. {partition: [messages]}
            batches = await consumer.getmany(timeout_ms=1000, max_records=settings.sync_batch_size)
            events = sum(len(msgs) for msgs in batches.values())
            if not events:
                continue
            # 300 events "post 42 changed" -> one write of post 42.
            post_ids = sorted({int(msg.value) for msgs in batches.values() for msg in msgs})
            try:
                saved = await save_posts(pool, redis, post_ids)
            except Exception:
                log.exception("save failed, will read the same events again")
                # Go back to the first event of this batch in every partition (nothing was committed).
                for partition, msgs in batches.items():
                    consumer.seek(partition, msgs[0].offset)
                await asyncio.sleep(1)
                continue
            await consumer.commit()  # move the bookmark: these events are done
            log.info("saved %d posts from %d events", saved, events)
    finally:
        await consumer.stop()
        await redis.aclose()
        await pool.close()
        log.info("stopped")

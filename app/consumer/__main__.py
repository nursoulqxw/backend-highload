"""Run: python -m app.consumer"""

import asyncio

from app.consumer.kafka_sync import run

asyncio.run(run())

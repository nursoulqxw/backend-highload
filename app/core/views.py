import asyncpg
from redis.asyncio import Redis

from app.core import cache
from app.core.events import publisher

SEEN_TTL_SECONDS = 3600


async def record_view(pool: asyncpg.Pool, redis: Redis, user_id: int, post_id: int) -> None:
    # One Lua script: SET seen:{user}:{post} NX EX 3600, then HINCRBY views + SADD dirty_posts.
    # If the same user already viewed this post in the last hour, nothing changes (idempotent).
    result = await cache.view(redis, pool, user_id, post_id, SEEN_TTL_SECONDS)
    if result == cache.DONE:
        await publisher.post_changed([post_id])


async def record_views(pool: asyncpg.Pool, redis: Redis, views: list[tuple[int, int]]) -> int:
    """Many (user_id, post_id) views at once. Returns how many were new (not duplicates)."""
    counted = await cache.view_batch(redis, pool, views, SEEN_TTL_SECONDS)
    if counted:
        # We do not know WHICH posts got a new view, so we send each post of the batch once.
        # An extra event is harmless: the consumer saves the CURRENT value from Redis.
        await publisher.post_changed(sorted({post_id for _, post_id in views}))
    return counted

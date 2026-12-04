"""In-process cache (L1) for post counters: a dict in memory, no network.

Redis is L2. An entry lives `ttl` seconds, so a read can be up to `ttl` old.
With ttl = 1 s we stay inside the 2 s eventual consistency limit.
"""

import time
from collections import OrderedDict

from app.core.metrics import CACHE_LOOKUPS


class LocalCache:
    def __init__(self, ttl_seconds: float = 0.0, max_size: int = 100_000, clock=time.monotonic):
        self.ttl = ttl_seconds  # 0 = off
        self.max_size = max_size
        self.clock = clock
        # post_id -> (expires_at, likes, views). OrderedDict keeps the order of use:
        # the first item is the one not used for the longest time (for LRU eviction).
        self.data: OrderedDict[int, tuple[float, int, int]] = OrderedDict()

    def configure(self, ttl_seconds: float, max_size: int) -> None:
        self.ttl = ttl_seconds
        self.max_size = max_size
        self.data.clear()

    def get(self, post_id: int) -> tuple[int, int] | None:
        if self.ttl <= 0:
            return None
        item = self.data.get(post_id)
        if item is None or self.clock() >= item[0]:  # not there, or too old
            CACHE_LOOKUPS.labels("miss").inc()
            return None
        self.data.move_to_end(post_id)  # used just now -> evicted last
        CACHE_LOOKUPS.labels("hit").inc()
        return item[1], item[2]

    def put(self, post_id: int, likes: int, views: int) -> None:
        if self.ttl <= 0:
            return
        self.data[post_id] = (self.clock() + self.ttl, likes, views)
        self.data.move_to_end(post_id)
        if len(self.data) > self.max_size:
            self.data.popitem(last=False)  # remove the least recently used post (LRU)


# One cache per process. REST and gRPC configure it at startup.
local_cache = LocalCache()

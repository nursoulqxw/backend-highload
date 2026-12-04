from app.core.local_cache import LocalCache


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def test_off_by_default_stores_nothing():
    cache = LocalCache()
    cache.put(1, 10, 100)
    assert cache.get(1) is None


def test_hit_before_ttl_miss_after():
    clock = FakeClock()
    cache = LocalCache(ttl_seconds=1.0, clock=clock)
    cache.put(1, 10, 100)
    clock.now = 0.9
    assert cache.get(1) == (10, 100)
    clock.now = 1.0
    assert cache.get(1) is None  # expired


def test_lru_removes_the_least_recently_used():
    cache = LocalCache(ttl_seconds=10.0, max_size=2, clock=FakeClock())
    cache.put(1, 1, 1)
    cache.put(2, 2, 2)
    cache.get(1)  # 1 is used now -> 2 is the oldest
    cache.put(3, 3, 3)  # too many -> remove 2
    assert cache.get(2) is None
    assert cache.get(1) == (1, 1)
    assert cache.get(3) == (3, 3)

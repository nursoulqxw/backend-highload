from app.core.breaker import CircuitBreaker


class FakeClock:
    """Time that moves only when the test says so."""

    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def make_breaker() -> tuple[CircuitBreaker, FakeClock]:
    clock = FakeClock()
    return CircuitBreaker("test", failure_threshold=3, reset_seconds=5.0, clock=clock), clock


def test_starts_closed():
    breaker, _ = make_breaker()
    assert breaker.state == "closed"
    assert breaker.allow()


def test_opens_after_threshold_failures():
    breaker, _ = make_breaker()
    breaker.record_failure()
    breaker.record_failure()
    assert breaker.allow()  # 2 of 3: still closed
    breaker.record_failure()
    assert breaker.state == "open"
    assert not breaker.allow()


def test_success_resets_the_failure_count():
    breaker, _ = make_breaker()
    breaker.record_failure()
    breaker.record_failure()
    breaker.record_success()
    breaker.record_failure()
    assert breaker.state == "closed"  # only 1 failure in a row now


def test_half_open_after_reset_time_then_closes_on_success():
    breaker, clock = make_breaker()
    for _ in range(3):
        breaker.record_failure()
    clock.now = 4.9
    assert not breaker.allow()  # still open
    clock.now = 5.0
    assert breaker.state == "half_open"
    assert breaker.allow()  # one more try is allowed
    breaker.record_success()
    assert breaker.state == "closed"


def test_failure_in_half_open_opens_again():
    breaker, clock = make_breaker()
    for _ in range(3):
        breaker.record_failure()
    clock.now = 5.0
    breaker.record_failure()  # the try failed
    assert breaker.state == "open"
    clock.now = 9.9
    assert not breaker.allow()  # a new 5 s wait started at 5.0

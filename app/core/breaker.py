"""Circuit breaker: stop calling a service that keeps failing, try again later."""

import logging
import time

log = logging.getLogger("breaker")


class CircuitBreaker:
    """closed: calls go through.
    open: after `failure_threshold` failures in a row, calls are skipped at once.
    half_open: after `reset_seconds`, calls are tried again.
        a success -> closed, a failure -> open again.
    """

    def __init__(
        self,
        name: str,
        failure_threshold: int = 5,
        reset_seconds: float = 5.0,
        clock=time.monotonic,
    ):
        self.name = name
        self.failure_threshold = failure_threshold
        self.reset_seconds = reset_seconds
        self.clock = clock  # tests pass a fake clock, so they do not have to sleep
        self.failures = 0
        self.opened_at: float | None = None  # None = closed

    @property
    def state(self) -> str:
        if self.opened_at is None:
            return "closed"
        if self.clock() - self.opened_at >= self.reset_seconds:
            return "half_open"
        return "open"

    def allow(self) -> bool:
        """Can we call the service now?"""
        return self.state != "open"

    def record_success(self) -> None:
        if self.opened_at is not None:
            log.info("circuit %s CLOSED again", self.name)
        self.failures = 0
        self.opened_at = None

    def record_failure(self) -> None:
        self.failures += 1
        if self.state == "half_open" or self.failures >= self.failure_threshold:
            if self.state != "open":
                log.warning("circuit %s OPEN after %d failures", self.name, self.failures)
            self.opened_at = self.clock()

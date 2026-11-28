from __future__ import annotations

import pytest

from quantforge.providers.base import (
    RateLimitedError,
    RequestThrottle,
    RetryPolicy,
    SymbolNotFoundError,
    TransientProviderError,
    call_with_retry,
)


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def test_throttle_enforces_minimum_interval() -> None:
    clock = FakeClock()
    throttle = RequestThrottle(0.5, clock=clock, sleep=clock.sleep)
    throttle.wait()  # first call never waits
    clock.now += 0.2
    throttle.wait()
    clock.now += 1.0
    throttle.wait()  # enough time has passed
    assert clock.sleeps == [pytest.approx(0.3)]


def test_retry_recovers_from_transient_errors_with_exponential_backoff() -> None:
    sleeps: list[float] = []
    attempts = iter([TransientProviderError("boom"), TransientProviderError("boom"), "ok"])

    def fn() -> str:
        item = next(attempts)
        if isinstance(item, Exception):
            raise item
        return item

    policy = RetryPolicy(max_retries=3, base_delay_s=1.0)
    assert call_with_retry(fn, policy, description="t", sleep=sleeps.append) == "ok"
    assert sleeps == [1.0, 2.0]


def test_retry_gives_up_after_max_retries() -> None:
    sleeps: list[float] = []

    def fn() -> None:
        raise TransientProviderError("down")

    with pytest.raises(TransientProviderError):
        call_with_retry(fn, RetryPolicy(max_retries=2), description="t", sleep=sleeps.append)
    assert len(sleeps) == 2


def test_permanent_errors_are_not_retried() -> None:
    sleeps: list[float] = []

    def fn() -> None:
        raise SymbolNotFoundError("nope")

    with pytest.raises(SymbolNotFoundError):
        call_with_retry(fn, RetryPolicy(max_retries=5), description="t", sleep=sleeps.append)
    assert sleeps == []


def test_rate_limit_retry_after_is_honoured_and_capped() -> None:
    policy = RetryPolicy(max_retries=1, base_delay_s=1.0, max_delay_s=30.0)
    assert policy.delay_for(0, RateLimitedError("x", retry_after_s=7.0)) == 7.0
    assert policy.delay_for(0, RateLimitedError("x", retry_after_s=999.0)) == 30.0
    assert policy.delay_for(3, TransientProviderError("x")) == 8.0

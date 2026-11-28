"""Provider abstraction, error taxonomy, throttling, and retry policy.

A provider adapter has one job: translate a provider's native response into
:class:`LandingBarRecord` objects *without changing any values*. Validation,
deduplication, and correction decisions belong to the silver pipeline, where they are
recorded and auditable.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date
from typing import Protocol, runtime_checkable

from quantforge.data_contracts.bars import LandingBarRecord, Timeframe
from quantforge.log import event

logger = logging.getLogger(__name__)


class ProviderError(Exception):
    """Base class. ``retryable`` tells the retry policy whether to try again."""

    retryable: bool = False


class TransientProviderError(ProviderError):
    """Network failure, timeout, or 5xx response."""

    retryable = True


class RateLimitedError(TransientProviderError):
    def __init__(self, message: str, retry_after_s: float | None = None) -> None:
        super().__init__(message)
        self.retry_after_s = retry_after_s


class SymbolNotFoundError(ProviderError):
    """The provider does not know the symbol. Retrying will not help."""


class ProviderAuthError(ProviderError):
    """Credentials are missing, invalid, or lack the required entitlement."""


class ProviderConfigurationError(ProviderError):
    """The provider cannot be constructed from the current settings."""


@runtime_checkable
class MarketDataProvider(Protocol):
    @property
    def name(self) -> str: ...

    @property
    def supported_timeframes(self) -> frozenset[Timeframe]: ...

    def fetch_bars(
        self,
        symbol: str,
        timeframe: Timeframe,
        start: date,
        end: date,
        run_id: str,
    ) -> list[LandingBarRecord]:
        """Return all bars for ``symbol`` in ``[start, end)``; ``[]`` if there are none."""
        ...


@dataclass
class RequestThrottle:
    """Enforce a minimum interval between consecutive provider requests.

    Providers publish rate limits (e.g. Alpaca: 200 requests/minute on the free plan);
    pacing requests up-front is cheaper and politer than reacting to HTTP 429s.
    """

    min_interval_s: float
    clock: Callable[[], float] = time.monotonic
    sleep: Callable[[float], None] = time.sleep
    _last: float | None = field(default=None, init=False)

    def wait(self) -> None:
        now = self.clock()
        if self._last is not None:
            remaining = self.min_interval_s - (now - self._last)
            if remaining > 0:
                self.sleep(remaining)
                now = self.clock()
        self._last = now


@dataclass(frozen=True)
class RetryPolicy:
    max_retries: int = 4
    base_delay_s: float = 1.0
    max_delay_s: float = 60.0

    def delay_for(self, attempt: int, error: ProviderError) -> float:
        if isinstance(error, RateLimitedError) and error.retry_after_s is not None:
            return float(min(self.max_delay_s, max(0.0, error.retry_after_s)))
        return min(self.max_delay_s, self.base_delay_s * 2.0**attempt)


def call_with_retry[T](
    fn: Callable[[], T],
    policy: RetryPolicy,
    *,
    description: str,
    sleep: Callable[[float], None] = time.sleep,
) -> T:
    """Call ``fn``; retry retryable :class:`ProviderError`s with exponential backoff."""
    attempt = 0
    while True:
        try:
            return fn()
        except ProviderError as exc:
            if not exc.retryable or attempt >= policy.max_retries:
                raise
            delay = policy.delay_for(attempt, exc)
            event(
                logger,
                "provider_retry",
                logging.WARNING,
                call=description,
                attempt=attempt + 1,
                delay_s=round(delay, 3),
                error=type(exc).__name__,
                message=str(exc),
            )
            sleep(delay)
            attempt += 1

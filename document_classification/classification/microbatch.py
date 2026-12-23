"""AIMD Adaptive Concurrency Controller for Bedrock / SageMaker Rate Limiting (ADR-015).

Prevents ThrottlingException storms across 200 concurrent Lambdas by:
  - Additive Increase: +1 concurrency after `increase_every` clean calls (up to `max_limit`)
  - Multiplicative Decrease: halves concurrency immediately on throttling (down to `min_limit`)
"""

from __future__ import annotations

import asyncio


class AdaptiveRateLimiter:
    """Async AIMD concurrency limiter with safe dynamic window resizing."""

    def __init__(
        self,
        *,
        initial_limit: int = 10,
        min_limit: int = 2,
        max_limit: int = 20,
        increase_every: int = 8,
    ) -> None:
        self.min_limit = max(1, min_limit)
        self.max_limit = max(self.min_limit, max_limit)
        self.current_limit = max(self.min_limit, min(self.max_limit, initial_limit))
        self.increase_every = max(1, increase_every)
        self._in_flight = 0
        self._success_streak = 0
        self._throttle_events = 0
        self._cond = asyncio.Condition()

    @property
    def throttle_events(self) -> int:
        return self._throttle_events

    async def acquire(self) -> None:
        async with self._cond:
            while self._in_flight >= self.current_limit:
                await self._cond.wait()
            self._in_flight += 1

    async def release(self, *, throttled: bool = False) -> None:
        async with self._cond:
            self._in_flight = max(0, self._in_flight - 1)
            if throttled:
                self._throttle_events += 1
                self._success_streak = 0
                self.current_limit = max(self.min_limit, self.current_limit // 2)
            else:
                self._success_streak += 1
                if self._success_streak >= self.increase_every:
                    self._success_streak = 0
                    if self.current_limit < self.max_limit:
                        self.current_limit += 1
            self._cond.notify_all()


class _LimiterContext:
    def __init__(self, limiter: AdaptiveRateLimiter) -> None:
        self._limiter = limiter
        self.throttled = False

    async def __aenter__(self) -> _LimiterContext:
        await self._limiter.acquire()
        return self

    async def __aexit__(self, exc_type, exc, _tb) -> None:
        is_throttle = self.throttled or (
            exc is not None and _is_throttling_exception(exc)
        )
        await self._limiter.release(throttled=is_throttle)


def _is_throttling_exception(exc: BaseException) -> bool:
    name = type(exc).__name__.lower()
    msg = str(exc).lower()
    return (
        "throttl" in name
        or "throttl" in msg
        or "toomanyrequests" in msg
        or "429" in msg
        or "rate exceeded" in msg
    )


def limiter_slot(limiter: AdaptiveRateLimiter) -> _LimiterContext:
    """Async context manager that automatically detects throttling exceptions."""
    return _LimiterContext(limiter)

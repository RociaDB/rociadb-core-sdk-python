"""Replaying an operation on a retryable status, with full-jitter exponential backoff."""

from __future__ import annotations

import asyncio
import logging
import random
from typing import Awaitable, Callable, TypeVar

import grpc

from rociadb_sdk.errors import RociaDbError
from rociadb_sdk.types import RetryPolicy

_logger = logging.getLogger("rociadb_sdk")
_R = TypeVar("_R")


def _attempts(policy: RetryPolicy) -> int:
    return max(1, int(policy.max_attempts))


def _delay_ceiling(policy: RetryPolicy, retry: int) -> float:
    """``base_delay * 2**retry``, capped at `max_delay`."""
    return float(min(max(policy.base_delay, 0.0) * 2 ** min(retry, 62), max(policy.max_delay, 0.0)))


def _full_jitter(cap: float) -> float:
    return random.uniform(0.0, cap) if cap > 0 else 0.0


def _should_retry(policy: RetryPolicy, error: BaseException) -> bool:
    if not isinstance(error, RociaDbError):
        return False
    return error.is_aborted() or (
        policy.retry_unavailable and error.code == grpc.StatusCode.UNAVAILABLE
    )


async def _retry(policy: RetryPolicy, operation: Callable[[], Awaitable[_R]]) -> _R:
    attempts = _attempts(policy)
    retry = 0
    while True:
        try:
            return await operation()
        except RociaDbError as error:
            if retry + 1 >= attempts or not _should_retry(policy, error):
                raise
            delay = _full_jitter(_delay_ceiling(policy, retry))
            _logger.debug(
                "retrying a retryable upstream status attempt=%d max_attempts=%d "
                "delay_ms=%d code=%s",
                retry + 1,
                attempts,
                round(delay * 1000),
                error.code,
            )
            await asyncio.sleep(delay)
            retry += 1

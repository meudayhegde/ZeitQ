"""Pluggable cache backends used by the scheduler's queue, leader lock, and
wake/terminate channels.

The Redis backends are imported lazily (via ``CacheService.from_url``) so that
importing :mod:`zeitq.cache` never requires the ``redis`` client to connect.
"""

from .base import BaseCache
from .memory import InMemoryCache
from .service import CacheService

__all__ = [
    "BaseCache",
    "InMemoryCache",
    "CacheService",
]
